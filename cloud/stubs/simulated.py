"""Source simulée : fabrique des rapports de Fog sans Fog réel.  [STUB — à supprimer]

C'est l'équivalent, pour le Cloud, de ce que stubs/simulated.py est pour le Fog :
il permet de faire tourner l'ingestion, le jumeau numérique et la supervision
avant qu'un vrai Fog ne publie. Il imite le format de fog/reporting.py (mêmes clés :
machine, window_start, sensors, health, belief_fault, conflict, events...), pour
qu'une source `simulated` et une source `mqtt` produisent exactement le même
CloudMessage. Chaque machine émet un agrégat par fenêtre, avec de temps en temps
une anomalie (rapport dégradé + événement priorité haute).

⚠️ Ce fichier n'est PAS branché à un Fog : il invente les données. Il dégage le
jour où le Fog publie pour de vrai (voir stubs/README.md).
"""
from __future__ import annotations

import asyncio
import random
import time

from ingestion import CloudMessage, Receiver


class SimulatedCloudFeed(Receiver):
    def __init__(self, cfg: dict, reconnect_delay: float):
        super().__init__("SimulatedCloudFeed", reconnect_delay)
        sim = cfg.get("ingestion", {}).get("simulated", {})
        n = int(sim.get("machines", 3))
        self.cadence = float(sim.get("cadence", 5.0))           # un agrégat / machine / cadence s
        self.window_s = float(sim.get("window_s", 60.0))
        self.anomaly_every = float(sim.get("anomaly_every", 30.0))
        self.machines = [f"M{i + 1:02d}" for i in range(n)]
        self._status = {m: "normal" for m in self.machines}
        self._i = 0
        self._slot = self.cadence / max(1, len(self.machines))
        self._pending: list[CloudMessage] = []                  # événement à livrer après l'agrégat

    async def open(self) -> None:
        pass

    def _make_agregat(self, machine: str, now: float, anomalie: bool) -> dict:
        base = random.gauss(5.0, 0.3)
        return {
            "machine": machine,
            "window_start": now,
            "window_s": self.window_s,
            "sensors": {
                "accel1": {"unit": "m/s^2", "mean": round(base + (8.0 if anomalie else 0.0), 3),
                           "min": round(base - 0.5, 3), "max": round(base + 1.0, 3),
                           "std": 0.3, "count": 60, "good": 60},
                "temperature": {"unit": "degC", "mean": round(random.gauss(60.0, 0.5), 3),
                                "min": 59.0, "max": 61.0, "std": 0.4, "count": 60, "good": 60},
            },
            "health": 55 if anomalie else 100,
            "belief_fault": round(random.uniform(0.6, 0.9), 3) if anomalie else 0.0,
            "conflict": round(random.uniform(0.0, 0.2), 3),
            "events": [],
        }

    async def read_message(self) -> CloudMessage:
        if self._pending:                                       # on livre l'événement en attente
            return self._pending.pop(0)

        await asyncio.sleep(self._slot)
        now = time.time()
        machine = self.machines[self._i % len(self.machines)]
        self._i += 1

        prev = self._status[machine]
        anomalie = prev == "anomalie" or (self.anomaly_every > 0 and
                                          random.random() < self._slot / self.anomaly_every)
        new = "anomalie" if anomalie else "normal"

        agregat = self._make_agregat(machine, now, anomalie)

        if new != prev:                                         # changement de statut -> événement
            event = {"t": now, "machine": machine, "type": "changement_statut",
                     "from": prev, "to": new, "health": agregat["health"],
                     "reasons": ["kurtosis 7.0 > 6.0 (chocs, roulement)"] if anomalie else ["retour normal"]}
            agregat["events"].append(event)
            self._status[machine] = new
            self._pending.append(CloudMessage("evenement", machine, event, now))

        return CloudMessage("agregat", machine, agregat, now)

    async def close(self) -> None:
        pass
