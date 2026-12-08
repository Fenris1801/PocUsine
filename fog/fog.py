#!/usr/bin/env python3
"""Fog : reçoit les caractéristiques pré-traitées par les edges d'une ligne,
analyse les erreurs possibles, et prépare les rapports pour le Cloud.

    python fog.py                      # config.yaml, source définie dedans
    python fog.py --source simulated   # tourne sans edge (feed simulé)
    python fog.py --source mqtt        # abonné au broker local (à compléter)

Trois étages, chacun dans son module :
    ingestion/  -> réception des FeatureMessage (simulé ou MQTT)
    analysis    -> fiabilité des mesures + détection/fusion de défauts
    reporting   -> agrégats 1 min + événements
    cloud       -> publication (MoM) avec buffer store-and-forward
"""
from __future__ import annotations

import argparse
import asyncio
import logging
import os
import time
from collections import Counter
from pathlib import Path

import yaml

from analysis import Analyzer
from fog.CloudPublisher import CloudPublisher
from ingestion import FeatureMessage, build_receiver
from reporting import Reporter

log = logging.getLogger("fog")


async def consume(queue: "asyncio.Queue[FeatureMessage]", analyzer: Analyzer,
                  reporter: Reporter, cloud: CloudPublisher, counts: Counter) -> None:
    """Pipeline flux : un message -> diagnostic -> agrégation -> événement éventuel."""
    while True:
        msg = await queue.get()
        counts[msg.machine] += 1
        try:
            diag = analyzer.update(msg)
            event = reporter.add(msg, diag)
            if event is not None:
                await cloud.publish_event(event)
        except Exception:
            log.exception("Erreur d'analyse sur %s/%s", msg.machine, msg.sensor)
        finally:
            queue.task_done()


async def aggregate(reporter: Reporter, cloud: CloudPublisher, period: float) -> None:
    """Pipeline agrégats : clôt les fenêtres arrivées à échéance et les publie."""
    while True:
        await asyncio.sleep(period)
        for report in reporter.flush():
            await cloud.publish(report)


async def monitor(queue: "asyncio.Queue[FeatureMessage]", counts: Counter, period: float = 10.0) -> None:
    """Affiche périodiquement le débit reçu par machine (supervision, §5.1)."""
    while True:
        t0 = time.monotonic()
        counts.clear()
        await asyncio.sleep(period)
        dt = time.monotonic() - t0
        rates = "  ".join(f"{k}={v / dt:.1f}/s" for k, v in sorted(counts.items())) or "aucune donnée"
        log.info("reçu : %s  (file %d/%d)", rates, queue.qsize(), queue.maxsize)


async def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--config", default=os.environ.get("CONFIG", Path(__file__).with_name("config.yaml")))
    ap.add_argument("--source", choices=["simulated", "mqtt"], default=os.environ.get("SOURCE"))
    ap.add_argument("--queue-size", type=int, default=5000)
    args = ap.parse_args()

    logging.basicConfig(level=os.environ.get("LOG_LEVEL", "INFO"),
                        format="%(asctime)s %(levelname)-7s %(name)s: %(message)s")

    cfg = yaml.safe_load(Path(args.config).read_text(encoding="utf-8"))
    if args.source:
        cfg["source"] = args.source

    queue: asyncio.Queue[FeatureMessage] = asyncio.Queue(maxsize=args.queue_size)
    counts: Counter = Counter()

    receiver = build_receiver(cfg)
    analyzer = Analyzer(cfg)
    reporter = Reporter(cfg)
    cloud = CloudPublisher(cfg)
    await cloud.start()

    flush_period = min(10.0, reporter.window_s)      # on vérifie les échéances souvent
    log.info("Fog démarré (source %s, fenêtre %.0fs, cloud=%s)",
             cfg.get("source"), reporter.window_s, cloud.mode)

    # Si une tâche plante, tout s'arrête avec l'erreur (comme l'edge).
    await asyncio.gather(
        receiver.run(queue),
        consume(queue, analyzer, reporter, cloud, counts),
        aggregate(reporter, cloud, flush_period),
        monitor(queue, counts),
    )


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
