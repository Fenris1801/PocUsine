"""Brique commune à tous les capteurs : le bloc de données et la boucle d'acquisition."""
from __future__ import annotations

import asyncio
import logging
import time
from abc import ABC, abstractmethod
from dataclasses import dataclass, field

log = logging.getLogger("edge.acquisition")


@dataclass(slots=True)
class SampleBlock:
    """Un paquet d'échantillons consécutifs d'un même capteur.

    L'horodatage d'un échantillon i vaut t0 + i / rate. On date à l'indice plutôt
    qu'à la réception, car les capteurs rapides arrivent par rafales (FIFO).
    """
    sensor: str
    interface: str          # "iolink" | "iepe"
    unit: str
    rate: float             # Hz
    t0: float               # temps Unix (s) du premier échantillon du bloc
    values: list[float] = field(default_factory=list)

    def timestamps(self) -> list[float]:
        return [self.t0 + i / self.rate for i in range(len(self.values))]


class Acquirer(ABC):
    """Un capteur branché sur l'edge.

    Une sous-classe implémente open / read_block / close. La boucle run()
    gère la reconnexion et pousse les blocs dans la file du traitement.
    """

    def __init__(self, cfg: dict, reconnect_delay: float = 2.0):
        self.name: str = cfg["name"]
        self.interface: str = cfg["interface"]
        self.unit: str = cfg.get("unit", "")
        self.rate = float(cfg["rate"])
        self.block_size = max(1, int(cfg.get("block_size", 1)))
        self.reconnect_delay = reconnect_delay
        # Horloge à l'indice : remise à zéro à chaque (re)connexion.
        self._t_start = 0.0
        self._n = 0

    def _reset_clock(self) -> None:
        self._t_start = time.time()
        self._n = 0

    def _make_block(self, values: list[float]) -> SampleBlock:
        block = SampleBlock(self.name, self.interface, self.unit, self.rate,
                            self._t_start + self._n / self.rate, values)
        self._n += len(values)
        return block

    @abstractmethod
    async def open(self) -> None: ...

    @abstractmethod
    async def read_block(self) -> list[float]:
        """Renvoie block_size valeurs physiques. Lève ConnectionError si le fil est coupé."""

    @abstractmethod
    async def close(self) -> None: ...

    async def run(self, out: asyncio.Queue[SampleBlock]) -> None:
        while True:
            try:
                await self.open()
                self._reset_clock()
                log.info("%s (%s) connecté", self.name, self.interface)
                while True:
                    values = await self.read_block()
                    await out.put(self._make_block(values))
            except asyncio.CancelledError:
                raise
            except (ConnectionError, OSError) as e:
                log.warning("%s : fil perdu (%s), nouvel essai dans %.1f s", self.name, e, self.reconnect_delay)
            finally:
                await self.close()
            await asyncio.sleep(self.reconnect_delay)
