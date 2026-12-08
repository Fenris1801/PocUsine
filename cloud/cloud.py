#!/usr/bin/env python
from __future__ import annotations

import argparse
import asyncio
import logging
import os
from pathlib import Path

import yaml

from ingestion import CloudMessage, build_receiver
from jumeauxNumerique import JumeauxNumerique
from monitoring import Monitoring

log = logging.getLogger("cloud")


async def consume(queue: "asyncio.Queue[CloudMessage]", twin: JumeauxNumerique,
                  monitoring: Monitoring) -> None:
    """Pipeline d'ingestion : un message -> contrôle/dédoublonnage/stockage -> compteur."""
    while True:
        msg = await queue.get()
        try:
            status = twin.ingest(msg)
            monitoring.record(msg, status)
        except Exception:
            log.exception("Erreur d'ingestion sur %s/%s", msg.kind, msg.machine)
        finally:
            queue.task_done()


async def monitor(queue: "asyncio.Queue[CloudMessage]", twin: JumeauxNumerique,
                  monitoring: Monitoring) -> None:
    """Affiche périodiquement le débit ingéré et la santé des machines"""
    while True:
        await asyncio.sleep(monitoring.period)
        monitoring.report(twin, queue.qsize(), queue.maxsize)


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

    queue: asyncio.Queue[CloudMessage] = asyncio.Queue(maxsize=args.queue_size)

    receiver = build_receiver(cfg)
    twin = JumeauxNumerique(cfg)
    monitoring = Monitoring(cfg)

    log.info("Cloud démarré (source %s, stockage %s)", cfg.get("source"), twin.store_mode)

    # Si une tâche plante, tout s'arrête avec l'erreur (comme le Fog et l'edge).
    await asyncio.gather(
        receiver.run(queue),
        consume(queue, twin, monitoring),
        monitor(queue, twin, monitoring),
    )


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
