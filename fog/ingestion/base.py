"""Brique commune à la réception : le message de caractéristiques et la boucle d'ingestion.

Le Fog ne voit jamais le signal brut. L'edge a déjà fenêtré, filtré et extrait
les caractéristiques (RMS, kurtosis, raies, moyennes...). Le Fog reçoit donc des
FeatureMessage : un petit paquet qualifié par capteur et par fenêtre.
"""
from __future__ import annotations

import asyncio
import logging
import time
from abc import ABC, abstractmethod
from dataclasses import dataclass, field

log = logging.getLogger("fog.ingestion")


@dataclass(slots=True)
class FeatureMessage:
    """Ce que l'edge publie vers le Fog pour une fenêtre d'un capteur.

    C'est l'équivalent, côté Fog, du SampleBlock côté edge : l'unité d'échange.
    `features` est volontairement un dict libre — chaque type de capteur remplit
    ses propres clés (rms, kurtosis, h1/h2/h3... pour une vibration ; mean/min/max
    pour un signal lent). L'analyse lit ces clés avec .get(), donc un capteur peut
    en fournir plus ou moins sans rien casser.
    """
    machine: str                    # ex. "M03"
    sensor: str                     # ex. "accel1", "temperature"
    kind: str                       # "vibration" | "acoustic" | "temperature" | "pressure" | "speed" | "current"
    t0: float                       # temps Unix (s) du début de la fenêtre (horodatage PTP de l'edge)
    quality: str                    # "GOOD" | "SUSPECT" | "BAD"  (qualification faite sur l'edge, §4.3)
    features: dict[str, float] = field(default_factory=dict)
    state: str = "production"       # état machine au moment de la fenêtre : arret | demarrage | production
    unit: str = ""                  # unité des valeurs représentatives transmises par l'edge


class Receiver(ABC):
    """Une source de FeatureMessage branchée sur le Fog.

    Même forme que l'Acquirer de l'edge : une sous-classe implémente
    open / read_message / close, la boucle run() gère la reconnexion et pousse
    les messages dans la file de traitement.
    """

    def __init__(self, cfg: dict, reconnect_delay: float = 2.0):
        self.name: str = cfg.get("name", self.__class__.__name__)
        self.reconnect_delay = reconnect_delay

    @abstractmethod
    async def open(self) -> None: ...

    @abstractmethod
    async def read_message(self) -> FeatureMessage:
        """Renvoie le prochain message. Lève ConnectionError si le lien est coupé."""

    @abstractmethod
    async def close(self) -> None: ...

    async def run(self, out: "asyncio.Queue[FeatureMessage]") -> None:
        while True:
            try:
                await self.open()
                log.info("%s connecté", self.name)
                while True:
                    msg = await self.read_message()
                    await out.put(msg)
            except asyncio.CancelledError:
                raise
            except (ConnectionError, OSError) as e:
                log.warning("%s : lien perdu (%s), nouvel essai dans %.1f s",
                            self.name, e, self.reconnect_delay)
            finally:
                await self.close()
            await asyncio.sleep(self.reconnect_delay)
