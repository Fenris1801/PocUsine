#!/usr/bin/env python3
"""Branche-toi sur un ou plusieurs capteurs et mesure la cadence réellement reçue.

    python test_client.py --host localhost --ports 5001 5004 5005 --seconds 5
"""
import argparse
import asyncio
import time


async def probe(host: str, port: int, seconds: float) -> str:
    reader, writer = await asyncio.open_connection(host, port)
    n, last, t0 = 0, "", time.monotonic()
    try:
        while time.monotonic() - t0 < seconds:
            try:
                line = await asyncio.wait_for(reader.readline(), timeout=seconds)
            except asyncio.TimeoutError:
                break
            if not line:
                break
            n += 1
            last = line.decode().strip()
    finally:
        writer.close()
    dt = time.monotonic() - t0
    return f"port {port}: {n} échantillons en {dt:.2f} s -> {n / dt:8.1f} Hz   dernière valeur = {last}"


async def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--host", default="localhost")
    ap.add_argument("--ports", type=int, nargs="+", default=[5001, 5002, 5003, 5004, 5005])
    ap.add_argument("--seconds", type=float, default=5.0)
    a = ap.parse_args()
    for r in await asyncio.gather(*(probe(a.host, p, a.seconds) for p in a.ports)):
        print(r)


if __name__ == "__main__":
    asyncio.run(main())
