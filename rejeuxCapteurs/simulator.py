#!/usr/bin/env python3
"""Banc moteur simulé : rejoue le dataset UOEMD-VAFCVS comme des capteurs filaires.

Chaque capteur est exposé sur son propre port TCP (son "fil"). Il émet un flux continu
de lignes texte, une valeur par échantillon, à la cadence du composant réel. Le temps
physique tourne même sans client : un Arduino qui se branche prend le flux en cours,
comme sur un vrai banc. Tous les capteurs partagent la même horloge, donc ils restent
synchronisés entre eux.

Port de contrôle (texte, ex. `nc localhost 5000`) :
    help | list | status | scenario <nom>
"""
import argparse
import asyncio
import logging
import math
import os
from fractions import Fraction
from pathlib import Path

import numpy as np
import pandas as pd
import yaml
from scipy.signal import resample_poly

log = logging.getLogger("motor-bench")
MAX_CLIENT_BUFFER = 1_000_000  # octets en attente avant de considérer un client comme bloqué


class Sensor:
    def __init__(self, cfg: dict, source_rate: float, rng: np.random.Generator):
        self.name = cfg["name"]
        self.model = cfg.get("model", "")
        self.column = cfg["column"]
        self.port = int(cfg["port"])
        self.rate = float(cfg["rate"])
        self.mode = cfg.get("mode", "resample")
        self.resolution = float(cfg["resolution"])
        lo, hi = cfg.get("range", [-math.inf, math.inf])
        self.lo, self.hi = float(lo), float(hi)
        self.noise_std = float(cfg.get("noise_std", 0.0))
        self.fifo = max(1, int(cfg.get("fifo", 1)))
        self.output = cfg.get("output", "physical")
        if self.mode not in ("resample", "average"):
            raise ValueError(f"{self.name}: mode inconnu '{self.mode}'")
        if self.output not in ("physical", "raw"):
            raise ValueError(f"{self.name}: output inconnu '{self.output}'")
        self.source_rate = source_rate
        self.decimals = max(0, -math.floor(math.log10(self.resolution))) + 1
        self.rng = rng
        self.data: np.ndarray | None = None  # signal à la cadence du capteur, non quantifié
        self.clients: set[asyncio.StreamWriter] = set()
        self.sent = 0  # index du prochain échantillon (horloge du capteur)

    # --- préparation du signal -------------------------------------------------
    def prepare(self, x: np.ndarray) -> np.ndarray:
        x = np.asarray(x, dtype=np.float64)
        if self.mode == "average":
            # Capteur lent : chaque valeur = moyenne du signal pendant la fenêtre de conversion.
            n = max(1, round(self.source_rate / self.rate))
            m = len(x) // n
            if m == 0:
                raise ValueError(f"{self.name}: fichier trop court pour {self.rate} Hz")
            return x[: m * n].reshape(m, n).mean(axis=1)
        # Capteur rapide : ré-échantillonnage polyphasé, filtre anti-repliement inclus.
        ratio = Fraction(round(self.rate * 1000), round(self.source_rate * 1000)).limit_denominator(10000)
        return resample_poly(x, ratio.numerator, ratio.denominator)

    # --- génération des échantillons -------------------------------------------
    def render(self, start: int, count: int, timestamp: bool) -> bytes:
        idx = np.arange(start, start + count)
        v = self.data[idx % len(self.data)]
        if self.noise_std:
            v = v + self.rng.normal(0.0, self.noise_std, count)
        v = np.clip(v, self.lo, self.hi)  # saturation
        codes = np.round(v / self.resolution).astype(np.int64)  # quantification (LSB)
        if self.output == "raw":
            vals = [str(c) for c in codes]
        else:
            vals = [f"{c * self.resolution:.{self.decimals}f}" for c in codes]
        if timestamp:
            vals = [f"{i / self.rate:.6f},{s}" for i, s in zip(idx, vals)]
        return ("\n".join(vals) + "\n").encode()

    def broadcast(self, payload: bytes) -> None:
        for w in list(self.clients):
            if w.is_closing() or w.transport.get_write_buffer_size() > MAX_CLIENT_BUFFER:
                log.warning("%s: client %s déconnecté (ne lit plus)", self.name, w.get_extra_info("peername"))
                self.clients.discard(w)
                w.close()
                continue
            w.write(payload)

    async def run(self, sim: "Simulator") -> None:
        loop = asyncio.get_running_loop()
        while True:
            # On réveille le capteur quand une FIFO complète est disponible.
            due = sim.t0 + (self.sent + self.fifo) / self.rate
            await asyncio.sleep(max(0.0, due - loop.time()))
            available = int((loop.time() - sim.t0) * self.rate)
            count = available - self.sent
            if count <= 0:
                continue
            if self.clients:
                self.broadcast(self.render(self.sent, count, sim.timestamp))
            self.sent = available

    async def handle(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        peer = writer.get_extra_info("peername")
        log.info("%s: branché par %s", self.name, peer)
        self.clients.add(writer)
        try:
            while await reader.read(1024):  # on ignore ce qui arrive, on attend la déconnexion
                pass
        except ConnectionError:
            pass
        finally:
            self.clients.discard(writer)
            writer.close()
            log.info("%s: débranché par %s", self.name, peer)


class Simulator:
    def __init__(self, cfg: dict, data_dir: Path):
        self.source_rate = float(cfg.get("source_rate", 42000))
        self.timestamp = bool(cfg.get("timestamp", False))
        self.control_port = int(cfg.get("control_port", 5000))
        self.data_dir = data_dir
        rng = np.random.default_rng(cfg.get("seed"))
        self.sensors = [Sensor(s, self.source_rate, rng) for s in cfg["sensors"]]
        self.cache: dict[str, dict[str, np.ndarray]] = {}
        self.scenario: str | None = None
        self.t0 = 0.0

    def scenarios(self) -> list[str]:
        return sorted(p.stem for p in self.data_dir.glob("*.csv"))

    def _load(self, name: str) -> dict[str, np.ndarray]:
        path = self.data_dir / f"{name}.csv"
        if not path.is_file():
            raise FileNotFoundError(f"scénario inconnu : {name}")
        log.info("Chargement de %s ...", path.name)
        df = pd.read_csv(path)
        df.columns = [str(c).strip() for c in df.columns]
        out = {}
        for s in self.sensors:
            if isinstance(s.column, int):
                col = df.iloc[:, s.column]
            elif s.column in df.columns:
                col = df[s.column]
            else:
                raise KeyError(f"colonne '{s.column}' absente de {path.name} (colonnes : {list(df.columns)})")
            out[s.name] = s.prepare(col.to_numpy())
        duration = len(df) / self.source_rate
        log.info("%s : %d lignes, %.1f s de signal, rejoué en boucle", path.name, len(df), duration)
        return out

    async def set_scenario(self, name: str) -> None:
        if name not in self.cache:
            self.cache[name] = await asyncio.to_thread(self._load, name)
        prepared = self.cache[name]
        for s in self.sensors:  # bascule atomique : pas d'await dans cette boucle
            s.data = prepared[s.name]
        self.scenario = name
        log.info("Scénario actif : %s", name)

    async def handle_control(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        def send(text: str) -> None:
            writer.write((text.rstrip("\n") + "\n").encode())

        send("motor-bench prêt. Commandes : help | list | status | scenario <nom>")
        try:
            while line := await reader.readline():
                parts = line.decode(errors="replace").strip().split()
                if not parts:
                    continue
                cmd, args = parts[0].lower(), parts[1:]
                if cmd == "help":
                    send("list | status | scenario <nom> | quit")
                elif cmd == "list":
                    send("\n".join(self.scenarios()) or "(aucun fichier .csv)")
                elif cmd == "status":
                    loop = asyncio.get_running_loop()
                    rows = [f"scenario={self.scenario} uptime={loop.time() - self.t0:.1f}s"]
                    for s in self.sensors:
                        rows.append(f"{s.name:<12} port={s.port} {s.rate:g} Hz clients={len(s.clients)}  {s.model}")
                    send("\n".join(rows))
                elif cmd == "scenario" and args:
                    try:
                        await self.set_scenario(args[0])
                        send(f"OK {args[0]}")
                    except Exception as e:  # erreur renvoyée au client, le banc continue
                        send(f"ERREUR {e}")
                elif cmd in ("quit", "exit"):
                    break
                else:
                    send("commande inconnue (help)")
                await writer.drain()
        except ConnectionError:
            pass
        finally:
            writer.close()


async def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--config", default=os.environ.get("CONFIG", "config.yaml"))
    ap.add_argument("--data-dir", default=os.environ.get("DATA_DIR", "/data"))
    ap.add_argument("--scenario", default=os.environ.get("SCENARIO"))
    ap.add_argument("--host", default=os.environ.get("HOST", "0.0.0.0"))
    args = ap.parse_args()
    logging.basicConfig(level=os.environ.get("LOG_LEVEL", "INFO"), format="%(asctime)s %(levelname)s %(message)s")

    cfg = yaml.safe_load(Path(args.config).read_text(encoding="utf-8"))
    sim = Simulator(cfg, Path(args.data_dir))
    names = sim.scenarios()
    if not names:
        raise SystemExit(f"Aucun fichier .csv dans {args.data_dir}")
    await sim.set_scenario(args.scenario or cfg.get("default_scenario") or names[0])

    loop = asyncio.get_running_loop()
    sim.t0 = loop.time()
    servers = [await asyncio.start_server(s.handle, args.host, s.port) for s in sim.sensors]
    servers.append(await asyncio.start_server(sim.handle_control, args.host, sim.control_port))
    for s in sim.sensors:
        log.info("Capteur %-12s port %d  %6g Hz  %s", s.name, s.port, s.rate, s.model)
    log.info("Contrôle sur le port %d", sim.control_port)
    await asyncio.gather(*(s.run(sim) for s in sim.sensors))


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
