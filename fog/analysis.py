"""Analyse des erreurs et prédiction de pannes sur le Fog (§4.3, §4.7).

À partir des indicateurs reçus (ceux que l'edge calcule par seconde et par
capteur), on répond à deux questions :
  1. la mesure est-elle fiable ? (qualité GOOD/SUSPECT/BAD posée par l'edge)
  2. la machine est-elle en train de tomber en panne ? (détecteurs fusionnés)

Trois détecteurs indépendants (vibratoire, thermique, électrique) donnent chacun
un score de défaut. L'aspect *prédictif* vient des indicateurs de tendance de
l'edge — surtout `slope_per_min` (pente de température) et le kurtosis — qui
montent avant la panne franche : une pente thermique positive soutenue ou un
kurtosis qui grimpe sont des signes précurseurs, pas encore une avarie.

Les scores sont aussi fusionnés par la règle de Dempster (croyance de défaut,
conflit) : chiffres remontés au Cloud. Un conflit élevé trahit plus souvent un
capteur défectueux qu'une panne, d'où un health check plutôt qu'une alerte (§4.7).

Les seuils de config.yaml sont des valeurs de départ (le « validity frame »,
§2.2), à affiner par apprentissage. En production, la fusion se fait avec `pyds`.
"""
from __future__ import annotations

import logging
from dataclasses import dataclass, field

from ingestion import FeatureMessage

log = logging.getLogger("fog.analysis")

N = frozenset({"N"})            # Normal
F = frozenset({"F"})            # Defaut
NF = frozenset({"N", "F"})     # ignorance : on ne sait pas


@dataclass(slots=True)
class Diagnosis:
    machine: str
    t: float
    health: int                 # indice de santé 0..100
    status: str                 # "normal" | "anomalie" | "health_check"
    belief_fault: float         # masse de croyance sur {Defaut} après fusion
    conflict: float             # conflit de la fusion (0..1)
    reasons: list[str] = field(default_factory=list)


def _ds_combine(m1: dict, m2: dict) -> tuple[dict, float]:
    """Règle de Dempster sur le cadre {N, F}. Renvoie (masse combinée, conflit)."""
    out: dict[frozenset, float] = {}
    conflict = 0.0
    for a, va in m1.items():
        for b, vb in m2.items():
            inter = a & b
            if not inter:                       # {N} ∩ {F} = ∅ -> conflit
                conflict += va * vb
            else:
                out[inter] = out.get(inter, 0.0) + va * vb
    norm = 1.0 - conflict
    if norm <= 1e-9:                            # conflit total : on reste dans l'ignorance
        return {NF: 1.0}, 1.0
    return {k: v / norm for k, v in out.items()}, conflict


def _mass(fault_score: float, reliability: float = 0.9, deadzone: float = 0.2) -> dict:
    """Score de défaut [0..1] -> masse. `reliability` garde une part d'ignorance,
    `deadzone` évite qu'un peu de bruit crée une masse de défaut parasite."""
    s = min(1.0, max(0.0, fault_score))
    if s < deadzone:
        s = 0.0
    return {F: reliability * s, N: reliability * (1.0 - s), NF: 1.0 - reliability}


class Analyzer:
    """Produit un diagnostic par message, en gardant la dernière mesure fiable de
    chaque grandeur pour la machine concernée."""

    def __init__(self, cfg: dict):
        a = cfg.get("analysis", {})
        self.kurtosis_shock = float(a.get("kurtosis_shock", 6.0))
        self.velocity_warn = float(a.get("velocity_warn", 4.5))        # mm/s, zone B ISO 20816
        self.temp_slope_warn = float(a.get("temp_slope_warn", 6.0))    # °C/min soutenu
        self.current_nominal = float(a.get("current_nominal", 0.0))    # A ; 0 = détecteur désactivé
        self.current_dev_warn = float(a.get("current_dev_warn", 0.15))  # écart relatif au nominal
        self.fault_alert = float(a.get("fault_alert", 0.6))            # seuil d'alerte (score de défaut)
        self.conflict_health_check = float(a.get("conflict_health_check", 0.5))
        self._last: dict[str, dict[str, FeatureMessage]] = {}           # machine -> grandeur -> dernier msg

    # --- détecteurs : (score de défaut 0..1, raison|None), ou None si pas de donnée ---

    def _vibration(self, msg: FeatureMessage):
        k = msg.features.get("kurtosis")
        vel = msg.features.get("velocity_rms_mm_s")
        if k is None and vel is None:
            return None
        score, reason = 0.0, None
        if k is not None and k > 3.0:                 # kurtosis > 3 = chocs impulsionnels
            score = max(score, (k - 3.0) / (self.kurtosis_shock - 3.0))
            if k > self.kurtosis_shock:
                reason = f"kurtosis {k:.1f} > {self.kurtosis_shock} (chocs, roulement)"
        if vel is not None and vel > self.velocity_warn:
            score = max(score, min(1.0, (vel - self.velocity_warn) / self.velocity_warn + 0.5))
            reason = reason or f"vitesse {vel:.1f} mm/s > {self.velocity_warn} (zone ISO dépassée)"
        return min(1.0, score), reason

    def _thermal(self, msg: FeatureMessage):
        # L'edge fournit déjà la pente (°C/min) par régression sur 10 min : on la lit.
        slope = msg.features.get("slope_per_min")
        if slope is None:
            return None
        if slope <= 0:
            return 0.0, None
        score = min(1.0, slope / self.temp_slope_warn)
        reason = (f"température +{slope:.1f} °C/min soutenu (frottement, lubrification)"
                  if slope > self.temp_slope_warn else None)
        return score, reason

    def _electrical(self, msg: FeatureMessage):
        v = msg.features.get("value")
        if v is None or self.current_nominal <= 0:
            return None
        dev = abs(v - self.current_nominal) / self.current_nominal
        if dev <= self.current_dev_warn:
            return 0.0, None
        score = min(1.0, (dev - self.current_dev_warn) / self.current_dev_warn + 0.5)
        return score, f"courant {dev * 100:.0f}% au-dessus du nominal (couple, usure)"

    def update(self, msg: FeatureMessage) -> Diagnosis:
        last = self._last.setdefault(msg.machine, {})
        last[msg.kind] = msg
        reasons: list[str] = []

        # 1. fiabilité. Une mesure BAD ne nourrit aucun détecteur : on ne confond
        #    pas un capteur en défaut avec une panne machine.
        bad_sensors = [m.sensor for m in last.values() if m.quality == "BAD"]
        if msg.quality == "BAD":
            reasons.append(f"capteur {msg.sensor} en défaut (qualité BAD)")
        elif msg.quality == "SUSPECT":
            reasons.append(f"mesure {msg.sensor} SUSPECT")

        # 2. détecteurs sur la dernière mesure fiable de chaque grandeur
        scores = []
        for kind, fn in (("vibration", self._vibration),
                         ("temperature", self._thermal),
                         ("current", self._electrical)):
            m = last.get(kind)
            if m is None or m.quality == "BAD":
                continue
            out = fn(m)
            if out is None:
                continue
            score, reason = out
            scores.append(score)
            if reason:
                reasons.append(reason)

        # Fusion Dempster-Shafer -> métriques remontées au Cloud. Nos détecteurs
        # regardent des phénomènes différents : un vrai défaut n'apparaît souvent
        # que sur un canal, ce que Dempster traduit par un conflit élevé plutôt
        # que par une forte croyance combinée. La DÉCISION s'appuie donc sur le
        # pire détecteur (un défaut sur un canal reste un défaut).
        combined = {N: 1.0}
        conflict = 0.0
        for s in scores:
            combined, k = _ds_combine(combined, _mass(s))
            conflict = max(conflict, k)
        belief_fault = combined.get(F, 0.0)

        anomaly_score = max(scores, default=0.0)
        health = round(100 * (1.0 - anomaly_score))

        # 3. décision
        if bad_sensors:
            status = "health_check"                     # on vérifie le capteur, pas la machine
        elif anomaly_score >= self.fault_alert:
            status = "anomalie"
        elif conflict >= self.conflict_health_check:
            status = "health_check"
            reasons.append(f"détecteurs en conflit ({conflict:.0%}) : capteur suspect")
        else:
            status = "normal"

        return Diagnosis(msg.machine, msg.t0, health, status, round(belief_fault, 3),
                         round(conflict, 3), reasons)
