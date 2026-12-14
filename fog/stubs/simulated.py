"""Source simulée : fabrique des résumés edge sans edge réel.  [STUB — à supprimer]

C'est l'équivalent, pour le Fog, de ce que motor-bench est pour l'edge : il permet
de faire tourner toute la chaîne (analyse + reporting) avant que l'edge ne publie
vraiment. Il imite FIDÈLEMENT le format de edge/processing.py (mêmes clés
d'indicateurs : rms, kurtosis, velocity_rms_mm_s, value, slope_per_min...), pour
qu'une source `simulated` et une source `mqtt` produisent exactement le même
FeatureMessage. Les machines sont saines la plupart du temps, avec de temps en
temps un scénario de défaut (roulement, dérive thermique, capteur figé).

⚠️ Ce fichier n'est PAS branchable à l'edge : il invente les données. Il dégage
le jour où l'edge publie pour de vrai (voir stubs/README.md).
"""
from __future__ import annotations

import random
import time

from ingestion import FeatureMessage, Receiver

# Capteurs simulés par machine : on reprend ceux de edge/config.yaml (1 accéléro + température).
_SENSORS = [
    ("accel1", "vibration"),
    ("temperature", "temperature"),
]


class _MachineSim:
    """État sain d'une machine + un éventuel scénario de défaut en cours."""

    def __init__(self, machine: str):
        self.machine = machine
        self.temp = 60.0                 # °C, régime établi
        self.scenario = ""               # "" | "roulement" | "thermique" | "capteur_fige"
        self.scenario_until = 0.0

    def maybe_start_scenario(self, now: float, mean_period: float) -> None:
        if self.scenario or mean_period <= 0:
            return
        if random.random() < 1.0 / mean_period:       # ~1 scénario toutes les mean_period s
            self.scenario = random.choice(["roulement", "thermique", "capteur_fige"])
            self.scenario_until = now + random.uniform(20, 40)

    def _tick(self, now: float) -> None:
        if self.scenario and now >= self.scenario_until:
            self.scenario = ""
        target = 85.0 if self.scenario == "thermique" else 60.0
        self.temp += (target - self.temp) * 0.03 + random.gauss(0, 0.1)

    def feature(self, sensor: str, kind: str, now: float) -> FeatureMessage:
        self._tick(now)
        quality = "GOOD"
        ind: dict[str, float] = {}

        if kind == "vibration":
            bad = self.scenario == "roulement"
            vel = random.gauss(2.0, 0.1) + (4.0 if bad else 0.0)          # mm/s (ISO 20816)
            kurt = random.gauss(3.0, 0.2) + (4.0 if bad else 0.0)         # > ~6 = chocs
            accel_rms = random.gauss(5.0, 0.3) + (10.0 if bad else 0.0)   # m/s² (indicatif)
            ind = {
                "rms": round(accel_rms, 3),
                "peak": round(accel_rms * random.gauss(3.0, 0.2), 3),
                "crest": round(random.gauss(3.0, 0.2) + (1.5 if bad else 0.0), 3),
                "kurtosis": round(kurt, 3),
                "dominant_hz": round(random.gauss(120.0, 5.0), 1),
                "velocity_rms_mm_s": round(vel, 3),
                "bands": [round(random.random(), 3) for _ in range(8)],
            }

        elif kind == "temperature":
            if self.scenario == "capteur_fige":
                quality = "BAD"                                          # hors plage -> BAD, indicateurs vides
            else:
                slope = 10.0 if self.scenario == "thermique" else random.gauss(0.0, 0.3)
                ind = {"value": round(self.temp + random.gauss(0, 0.2), 2),
                       "slope_per_min": round(slope, 2)}

        unit = "m/s^2" if kind == "vibration" else "degC"
        return FeatureMessage(self.machine, sensor, kind, now, quality, ind, unit=unit)


class SimulatedFeed(Receiver):
    def __init__(self, cfg: dict, reconnect_delay: float):
        super().__init__({"name": "SimulatedFeed"}, reconnect_delay)
        sim = cfg.get("ingestion", {}).get("simulated", {})
        n = int(sim.get("machines", 3))
        self.cadence = float(sim.get("cadence", 1.0))
        self.anomaly_every = float(sim.get("anomaly_every", 25.0))
        self.machines = [_MachineSim(f"M{i + 1:02d}") for i in range(n)]
        self._schedule = [(m, s, k) for m in self.machines for s, k in _SENSORS]
        self._i = 0
        self._slot = 1.0 / (self.cadence * max(1, len(self._schedule)))

    async def open(self) -> None:
        import asyncio
        self._sleep = asyncio.sleep

    async def read_message(self) -> FeatureMessage:
        await self._sleep(self._slot)
        now = time.time()
        machine, sensor, kind = self._schedule[self._i % len(self._schedule)]
        self._i += 1
        if sensor == _SENSORS[0][0]:                 # une fois par tour de machine
            machine.maybe_start_scenario(now, self.anomaly_every)
        return machine.feature(sensor, kind, now)

    async def close(self) -> None:
        pass
