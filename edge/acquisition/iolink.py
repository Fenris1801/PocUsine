"""Capteurs lents IO-Link (thermomètre, pression, présence...).

Rappel matériel : IO-Link est une liaison point à point 3 fils (24 V, 0 V, C/Q)
entre un capteur ("device") et un port d'un maître IO-Link. Le maître échange
cycliquement les données process (PDin) avec le capteur, toutes les quelques ms.
Le format de ces octets (position, taille, échelle) est décrit dans l'IODD du capteur.

Deux montages possibles pour l'edge :
  - Raspberry Pi + maître IO-Link sur Ethernet avec API REST/JSON (ex. ifm AL13xx
    "IoT-Core") : on interroge le maître en HTTP. C'est le plus simple.
  - Arduino / Raspberry Pi + transceiver IO-Link (MAX14819, L6360...) : il faut
    alors une pile maître IO-Link complète, beaucoup plus lourd.
"""
from __future__ import annotations

from .base import Acquirer


class IOLinkDevice(Acquirer):
    def __init__(self, cfg: dict, reconnect_delay: float):
        super().__init__(cfg, reconnect_delay)
        hw = cfg.get("hw", {})
        self.master: str = hw.get("master", "")
        self.port = int(hw.get("port", 1))
        self.scale = float(hw.get("scale", 1.0))
        self.offset = float(hw.get("offset", 0.0))
        self._session = None

    def decode_pdin(self, raw: bytes) -> float:
        """Octets PDin -> valeur physique.

        TODO(matériel) : à adapter à l'IODD du capteur. Exemple courant :
        valeur sur 16 bits signés big-endian dans les 2 premiers octets.
        """
        return int.from_bytes(raw[:2], "big", signed=True) * self.scale + self.offset

    async def open(self) -> None:
        # TODO(matériel) : exemple pour un maître ifm IoT-Core, à vérifier dans sa doc.
        #
        #   import aiohttp
        #   self._session = aiohttp.ClientSession(base_url=self.master)
        raise NotImplementedError(f"{self.name} : driver IO-Link matériel à écrire (voir acquisition/iolink.py)")

    async def read_block(self) -> list[float]:
        # TODO(matériel) : un capteur lent se lit par scrutation, à la cadence "rate".
        #
        #   values = []
        #   for _ in range(self.block_size):
        #       req = {"code": "request", "cid": 1,
        #              "adr": f"/iolinkmaster/port[{self.port}]/iolinkdevice/pdin/getdata"}
        #       async with self._session.post("/", json=req) as r:
        #           hexstr = (await r.json())["data"]["value"]
        #       values.append(self.decode_pdin(bytes.fromhex(hexstr)))
        #       await asyncio.sleep(1 / self.rate)
        #   return values
        raise NotImplementedError

    async def close(self) -> None:
        # TODO(matériel) : if self._session: await self._session.close()
        self._session = None
