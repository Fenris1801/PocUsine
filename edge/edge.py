#!/usr/bin/env python3
"""Edge : récupère les valeurs des capteurs câblés (IO-Link + IEPE) et les passe au traitement.

    python edge.py                       # config.yaml, source définie dedans
    python edge.py --source simulated --host localhost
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

import processing
from acquisition import SampleBlock, build_acquirer

log = logging.getLogger("edge")


async def consume(queue: asyncio.Queue[SampleBlock], counts: Counter) -> None:
    while True:
        block = await queue.get()
        counts[block.sensor] += len(block.values)
        try:
            await processing.handle(block)
        except Exception:
            log.exception("Erreur de traitement sur %s", block.sensor)
        finally:
            queue.task_done()


async def report(queue: asyncio.Queue[SampleBlock], counts: Counter, period: float = 10.0) -> None:
    """Affiche périodiquement la cadence reçue par capteur, pour vérifier que les fils sont vivants."""
    while True:
        t0 = time.monotonic()
        counts.clear()
        await asyncio.sleep(period)
        dt = time.monotonic() - t0
        rates = "  ".join(f"{k}={v / dt:.0f}Hz" for k, v in sorted(counts.items())) or "aucune donnée"
        log.info("reçu : %s  (file %d/%d)", rates, queue.qsize(), queue.maxsize)


async def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--config", default=os.environ.get("CONFIG", Path(__file__).with_name("config.yaml")))
    ap.add_argument("--source", choices=["simulated", "hardware"], default=os.environ.get("SOURCE"))
    ap.add_argument("--host", default=os.environ.get("BENCH_HOST"), help="hôte du simulateur")
    ap.add_argument("--queue-size", type=int, default=1000)
    args = ap.parse_args()

    logging.basicConfig(level=os.environ.get("LOG_LEVEL", "INFO"),
                        format="%(asctime)s %(levelname)-7s %(name)s: %(message)s")

    cfg = yaml.safe_load(Path(args.config).read_text(encoding="utf-8"))
    if args.source:
        cfg["source"] = args.source
    if args.host:
        cfg.setdefault("simulated", {})["host"] = args.host

    queue: asyncio.Queue[SampleBlock] = asyncio.Queue(maxsize=args.queue_size)
    counts: Counter = Counter()

    acquirers = [build_acquirer(s, cfg) for s in cfg["sensors"]]
    log.info("Source %s, %d capteurs : %s", cfg.get("source"), len(acquirers),
             ", ".join(f"{a.name}({a.interface})" for a in acquirers))

    # Si une tâche plante (ex. driver matériel pas encore écrit), tout s'arrête avec l'erreur.
    await asyncio.gather(*(a.run(queue) for a in acquirers),
                         consume(queue, counts), report(queue, counts))


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
