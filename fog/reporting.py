"""Construction des rapports pour le Cloud (second pipeline du Fog, §5.3).

Le pipeline flux (analysis) sert la réaction locale et ne doit pas être ralenti.
Ici on prépare, en parallèle, ce qui part vers le Cloud : des agrégats par fenêtre
d'une minute (par capteur : moyenne/min/max/écart-type/nb GOOD ; par machine :
indice de santé, croyance de défaut, conflit) et les événements (début/fin
d'anomalie, défaut capteur, demande de health check).

Ces rapports sont passés au module cloud, qui les publie (MoM) ou les bufferise
si le lien Internet est coupé.
"""
from __future__ import annotations

import logging
import math
import time
from dataclasses import dataclass, field

from analysis import Diagnosis
from ingestion import FeatureMessage

log = logging.getLogger("fog.reporting")


@dataclass(slots=True)
class SensorStats:
    unit: str = ""
    count: int = 0
    good: int = 0
    _sum: float = 0.0
    _sum2: float = 0.0
    vmin: float = math.inf
    vmax: float = -math.inf

    def add(self, value: float, good: bool) -> None:
        self.count += 1
        self.good += int(good)
        self._sum += value
        self._sum2 += value * value
        self.vmin = min(self.vmin, value)
        self.vmax = max(self.vmax, value)

    def summary(self) -> dict:
        if self.count == 0:
            return {}
        mean = self._sum / self.count
        var = max(0.0, self._sum2 / self.count - mean * mean)
        return {"unit": self.unit, "mean": round(mean, 3),
                "min": round(self.vmin, 3), "max": round(self.vmax, 3),
                "std": round(math.sqrt(var), 3), "count": self.count, "good": self.good}


@dataclass(slots=True)
class Report:
    """Un agrégat d'une fenêtre, prêt à partir vers le Cloud."""
    machine: str
    window_start: float
    window_s: float
    sensors: dict[str, dict] = field(default_factory=dict)   # capteur -> stats résumées
    health: int = 100
    belief_fault: float = 0.0
    conflict: float = 0.0
    events: list[dict] = field(default_factory=list)


class _MachineWindow:
    def __init__(self, machine: str, start: float):
        self.machine = machine
        self.start = start
        self.sensors: dict[str, SensorStats] = {}
        self.last_diag: Diagnosis | None = None
        self.events: list[dict] = []

    def add_message(self, msg: FeatureMessage) -> None:
        # on agrège la valeur représentative du capteur (RMS pour une vibration,
        # valeur filtrée pour un signal lent)
        value = msg.features.get("rms", msg.features.get("value"))
        if value is None:
            return
        self.sensors.setdefault(msg.sensor, SensorStats(unit=msg.unit)).add(
            value, msg.quality == "GOOD"
        )


class Reporter:
    """Accumule messages et diagnostics par machine, émet un Report par fenêtre.

    Les événements (changement de statut) sont détectés au fil de l'eau : une
    transition normal -> anomalie / health_check produit un événement priorité
    haute, à publier sans attendre la fin de la fenêtre.
    """

    def __init__(self, cfg: dict):
        self.window_s = float(cfg.get("reporting", {}).get("window_s", 60.0))
        self._windows: dict[str, _MachineWindow] = {}
        self._status: dict[str, str] = {}

    def add(self, msg: FeatureMessage, diag: Diagnosis) -> dict | None:
        """Range le message dans la fenêtre courante. Renvoie un événement si le
        statut de la machine vient de changer (sinon None)."""
        w = self._windows.get(msg.machine)
        if w is None:
            w = self._windows[msg.machine] = _MachineWindow(msg.machine, msg.t0)
        w.add_message(msg)
        w.last_diag = diag

        event = None
        prev = self._status.get(msg.machine, "normal")
        if diag.status != prev:
            event = {"t": diag.t, "machine": msg.machine, "type": "changement_statut",
                     "from": prev, "to": diag.status, "health": diag.health,
                     "reasons": diag.reasons}
            w.events.append(event)
            self._status[msg.machine] = diag.status
            log.info("%s : %s -> %s (santé %d) %s", msg.machine, prev, diag.status,
                     diag.health, "; ".join(diag.reasons))
        return event

    def flush(self, now: float | None = None) -> list[Report]:
        """Clôt les fenêtres arrivées à échéance et renvoie leurs rapports."""
        now = time.time() if now is None else now
        reports: list[Report] = []
        for machine, w in list(self._windows.items()):
            if now - w.start < self.window_s:
                continue
            d = w.last_diag
            reports.append(Report(
                machine=machine, window_start=w.start, window_s=self.window_s,
                sensors={s: st.summary() for s, st in w.sensors.items()},
                health=d.health if d else 100,
                belief_fault=d.belief_fault if d else 0.0,
                conflict=d.conflict if d else 0.0,
                events=w.events,
            ))
            del self._windows[machine]
        return reports
