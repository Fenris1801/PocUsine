"""Lecture d'un "fil" TCP du service rejeuxCapteurs (motor-bench).

Protocole : une valeur ASCII par ligne, ou "t_secondes,valeur" si timestamp: true.
Ce driver remplace IO-Link et IEPE tant qu'on n'a pas le matériel : il produit
exactement les mêmes SampleBlock.
"""
from __future__ import annotations

import asyncio

from .base import Acquirer


class SimulatedWire(Acquirer):
    def __init__(self, cfg: dict, host: str, timestamp: bool, reconnect_delay: float):
        super().__init__(cfg, reconnect_delay)
        self.host = host
        self.port = int(cfg["sim"]["port"])
        self.timestamp = timestamp
        self._reader: asyncio.StreamReader | None = None
        self._writer: asyncio.StreamWriter | None = None

    async def open(self) -> None:
        self._reader, self._writer = await asyncio.open_connection(self.host, self.port)

    async def read_block(self) -> list[float]:
        assert self._reader is not None
        values: list[float] = []
        while len(values) < self.block_size:
            line = await self._reader.readline()
            if not line:
                raise ConnectionError("fin de flux")
            text = line.decode("ascii", errors="replace").strip()
            if not text:
                continue
            if self.timestamp:
                text = text.rsplit(",", 1)[-1]
            try:
                values.append(float(text))
            except ValueError:
                continue  # ligne corrompue : on l'ignore, comme un octet parasite sur le fil
        return values

    async def close(self) -> None:
        if self._writer is not None:
            self._writer.close()
            try:
                await self._writer.wait_closed()
            except OSError:
                pass
        self._reader = self._writer = None
