from __future__ import annotations

import logging
import time
from collections import Counter

from ingestion import CloudMessage
from jumeauxNumerique import JumeauxNumerique

log = logging.getLogger("cloud.monitoring")


class Monitoring:
    def __init__(self, cfg: dict):
        self.period = float(cfg.get("monitoring", {}).get("period_s", 10.0))
        self._since = time.monotonic()
        self._by_machine: Counter = Counter()     # agrégats stockés, depuis le dernier report
        self._by_kind: Counter = Counter()        # agregat / evenement stockés
        self._dropped: Counter = Counter()        # duplicate / invalid

    def record(self, msg: CloudMessage, status: str) -> None:
        """Comptabilise une issue d'ingestion (appelé pour chaque message)."""
        if status == "stored":
            self._by_kind[msg.kind] += 1
            if msg.kind == "agregat":
                self._by_machine[msg.machine] += 1
        else:
            self._dropped[status] += 1

    def report(self, twin: JumeauxNumerique, qsize: int, qmax: int) -> None:
        """Affiche le débit ingéré et l'état de santé courant, puis repart à zéro."""
        dt = max(1e-6, time.monotonic() - self._since)
        rates = "  ".join(f"{m}={n / dt:.1f}/s" for m, n in sorted(self._by_machine.items())) \
            or "aucun agrégat"
        health = "  ".join(f"{m}={st.health}({st.status})"
                           for m, st in sorted(twin.snapshot().items())) or "-"
        log.info("ingéré : %s  | agrégats=%d événements=%d doublons=%d invalides=%d (file %d/%d)",
                 rates, self._by_kind["agregat"], self._by_kind["evenement"],
                 self._dropped["duplicate"], self._dropped["invalid"], qsize, qmax)
        log.info("santé  : %s", health)
        self._since = time.monotonic()
        self._by_machine.clear()
        self._by_kind.clear()
        self._dropped.clear()
