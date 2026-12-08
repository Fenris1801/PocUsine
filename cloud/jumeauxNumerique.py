"""Jumeau numérique + ingestion Cloud : point d'entrée unique de contrôle qualité (§5.1, §6.1).

Chaque message reçu d'un Fog traverse ici trois contrôles avant d'être « stocké » :

  1. contrôle de schéma   — un agrégat porte machine/window_start/sensors, un
                            événement porte machine/t/type ; sinon rejet.
  2. dédoublonnage (§5.4) — la liaison Fog -> Cloud est « au moins une fois », donc
                            un même message peut arriver deux fois (rejeu après
                            coupure). On l'élimine par la clé (machine, fenêtre)
                            pour un agrégat, (machine, t, type) pour un événement.
  3. stockage             — en prod : base de séries temporelles (données chaudes),
                            data lake (brut), data warehouse (KPI) (§6.2). Ici, en
                            mode `log`, on écrit simplement une ligne.

Le jumeau numérique garde en mémoire le dernier état connu de chaque machine
(santé, croyance de défaut, conflit, dernières stats capteurs, dernier événement).
C'est ce que la supervision et les tableaux de bord interrogent (§5.1, §6.2).
"""
from __future__ import annotations

import json
import logging
from collections import deque
from dataclasses import dataclass, field

from ingestion import CloudMessage

log = logging.getLogger("cloud.jumeau")


@dataclass(slots=True)
class MachineState:
    """Dernier état connu d'une machine, reconstruit à partir des agrégats reçus."""
    machine: str
    health: int = 100
    belief_fault: float = 0.0
    conflict: float = 0.0
    status: str = "normal"
    sensors: dict[str, dict] = field(default_factory=dict)
    last_window_start: float = 0.0
    last_update: float = 0.0
    aggregates: int = 0
    events: int = 0


class JumeauxNumerique:
    def __init__(self, cfg: dict):
        st = cfg.get("storage", {})
        self.store_mode = st.get("mode", "log")          # log (démo) | timeseries/lake (TODO)
        self.dedup_max = int(st.get("dedup_max", 100000))
        self._seen: set = set()                           # clés déjà vues (dédoublonnage)
        self._seen_order: deque = deque()                 # pour borner la mémoire du dédoublonnage
        self.machines: dict[str, MachineState] = {}

    # --- API appelée par le pipeline de consommation (cloud.py) -------------

    def ingest(self, msg: CloudMessage) -> str:
        """Contrôle, dédoublonne, applique et stocke. Renvoie l'issue :
        "stored" | "duplicate" | "invalid"."""
        if not self._valid(msg):
            log.warning("message rejeté (schéma) : %s/%s %s", msg.kind, msg.machine, msg.payload)
            return "invalid"

        if msg.kind == "evenement":
            return self._ingest_event(msg.payload, msg.machine, msg.received_at)

        key = self._key(msg)
        if key in self._seen:
            log.debug("doublon ignoré : %s", key)
            return "duplicate"
        self._remember(key)
        self._apply_agregat(msg)
        self._store(msg)
        return "stored"

    def _ingest_event(self, event: dict, machine: str, received_at: float) -> str:
        """Dédoublonne et applique un événement, qu'il arrive à part ou inclus dans
        un rapport : le Fog publie les deux, la clé (machine, t, type) les réconcilie."""
        msg = CloudMessage("evenement", machine, event, received_at)
        key = self._key(msg)
        if key in self._seen:
            log.debug("doublon ignoré : %s", key)
            return "duplicate"
        self._remember(key)
        self._apply_evenement(msg)
        self._store(msg)
        return "stored"

    def state(self, machine: str) -> MachineState | None:
        return self.machines.get(machine)

    def snapshot(self) -> dict[str, MachineState]:
        return dict(self.machines)

    # --- contrôle de schéma -------------------------------------------------

    @staticmethod
    def _valid(msg: CloudMessage) -> bool:
        p = msg.payload
        if not isinstance(p, dict) or not msg.machine or msg.machine == "?":
            return False
        if msg.kind == "agregat":
            return "window_start" in p and isinstance(p.get("sensors"), dict)
        if msg.kind == "evenement":
            return "t" in p and "type" in p
        return False

    # --- dédoublonnage (§5.4) ----------------------------------------------

    @staticmethod
    def _key(msg: CloudMessage) -> tuple:
        p = msg.payload
        if msg.kind == "agregat":
            return ("agregat", msg.machine, round(float(p.get("window_start", 0.0)), 3))
        return ("evenement", msg.machine, round(float(p.get("t", 0.0)), 3), p.get("type", ""))

    def _remember(self, key: tuple) -> None:
        self._seen.add(key)
        self._seen_order.append(key)
        while len(self._seen_order) > self.dedup_max:     # on oublie les plus anciennes clés
            self._seen.discard(self._seen_order.popleft())

    # --- mise à jour du jumeau ---------------------------------------------

    def _machine(self, name: str) -> MachineState:
        st = self.machines.get(name)
        if st is None:
            st = self.machines[name] = MachineState(machine=name)
        return st

    def _apply_agregat(self, msg: CloudMessage) -> None:
        p = msg.payload
        st = self._machine(msg.machine)
        st.health = int(p.get("health", st.health))
        st.belief_fault = float(p.get("belief_fault", st.belief_fault))
        st.conflict = float(p.get("conflict", st.conflict))
        st.sensors = p.get("sensors", st.sensors)
        st.last_window_start = float(p.get("window_start", st.last_window_start))
        st.last_update = msg.received_at
        st.aggregates += 1
        # Filet de sécurité : le Fog publie chaque événement AUSSI à part (priorité
        # haute). On reflète le statut depuis la copie embarquée au cas où l'événement
        # autonome se perdrait, mais on ne le stocke ni ne le compte ici : l'événement
        # autonome reste la source faisant autorité (stockée, comptée, dédoublonnée §5.4).
        for event in p.get("events", []):
            self._touch_status(msg.machine, event, msg.received_at)

    def _apply_evenement(self, msg: CloudMessage) -> None:
        self._touch_status(msg.machine, msg.payload, msg.received_at)
        self._machine(msg.machine).events += 1

    def _touch_status(self, machine: str, event: dict, received_at: float) -> None:
        st = self._machine(machine)
        if event.get("type") == "changement_statut":
            st.status = event.get("to", st.status)
        st.last_update = received_at

    # --- stockage -----------------------------------------------------------

    def _store(self, msg: CloudMessage) -> None:
        if self.store_mode == "log":
            log.info("STORE %-9s %s : %s", msg.kind, msg.machine,
                     json.dumps(msg.payload, ensure_ascii=False))
            return
        # TODO(stockage) : router selon la nature de la donnée (§6.2)
        #   - agrégats 1 min / événements -> base de séries temporelles (TimescaleDB)
        #   - extraits bruts / jeux de réentraînement -> data lake (objet S3, Parquet)
        #   - KPI métier -> data warehouse (PostgreSQL, schéma en étoile)
        raise NotImplementedError("stockage réel à écrire (mode storage.mode)")
