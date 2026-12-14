from __future__ import annotations

import asyncio
import json
import logging
import time
from abc import ABC, abstractmethod
from dataclasses import dataclass, field

log = logging.getLogger("cloud.ingestion")

# Segment `kind` du topic ({topic_base}/{kind}/{machine}) -> type interne.
_KIND = {"agregats": "agregat", "evenements": "evenement"}


@dataclass(slots=True)
class CloudMessage:
    """Ce qu'un Fog publie vers le Cloud : un agrégat de fenêtre ou un événement."""
    kind: str                       # "agregat" | "evenement"
    machine: str                    # ex. "M01" (lu dans le topic)
    payload: dict = field(default_factory=dict)
    received_at: float = 0.0        # horodatage de réception côté Cloud


def decode(topic: str, payload: bytes | str) -> CloudMessage:
    body = json.loads(payload)
    parts = topic.split("/")
    kind = _KIND.get(parts[-2] if len(parts) >= 2 else "", "agregat")
    machine = body.get("machine") or (parts[-1] if parts else "?")
    return CloudMessage(kind=kind, machine=machine, payload=body, received_at=time.time())


class Receiver(ABC):

    def __init__(self, name: str, reconnect_delay: float = 2.0):
        self.name = name
        self.reconnect_delay = reconnect_delay

    @abstractmethod
    async def open(self) -> None: ...

    @abstractmethod
    async def read_message(self) -> CloudMessage:
        """Renvoie le prochain message. Lève ConnectionError si le lien est coupé."""

    @abstractmethod
    async def close(self) -> None: ...

    async def run(self, out: "asyncio.Queue[CloudMessage]") -> None:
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


class MqttCloudFeed(Receiver):
    def __init__(self, cfg: dict, reconnect_delay: float):
        super().__init__("MqttCloudFeed", reconnect_delay)
        m = cfg.get("ingestion", {}).get("mqtt", {})
        self.host = m.get("host", "localhost")
        self.port = int(m.get("port", 1883))
        base = m.get("topic_base", "usine/cloud")
        self.topic = m.get("topic", f"{base}/#")        # agregats + evenements, toutes machines
        self._loop: asyncio.AbstractEventLoop | None = None
        self._queue: asyncio.Queue[CloudMessage] | None = None
        self._client = None

    def _on_message(self, client, userdata, message) -> None:
        # Appelé dans le thread réseau de paho : on décode puis on repasse la main
        # à la boucle asyncio de façon sûre.
        try:
            msg = decode(message.topic, message.payload)
        except Exception as e:          # payload corrompu : on l'ignore comme un parasite
            log.warning("message ignoré sur %s (%s)", message.topic, e)
            return
        if self._loop is not None and self._queue is not None:
            self._loop.call_soon_threadsafe(self._queue.put_nowait, msg)

    async def open(self) -> None:
        import paho.mqtt.client as mqtt     # dépendance optionnelle, chargée seulement ici

        self._loop = asyncio.get_running_loop()
        self._queue = asyncio.Queue(maxsize=10000)
        client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)
        client.on_connect = lambda c, u, flags, rc, props: c.subscribe(self.topic, qos=1)
        client.on_message = self._on_message
        # TODO(transport) : TLS 1.3 + certificats par nœud
        #   client.tls_set(ca_certs=..., certfile=..., keyfile=...)
        client.connect(self.host, self.port)   # lève si le broker est injoignable -> run() réessaie
        client.loop_start()
        self._client = client
        log.info("abonné à %s sur %s:%d", self.topic, self.host, self.port)

    async def read_message(self) -> CloudMessage:
        assert self._queue is not None
        return await self._queue.get()

    async def close(self) -> None:
        if self._client is not None:
            self._client.loop_stop()
            self._client.disconnect()
        self._client = None


def build_receiver(cfg: dict) -> Receiver:
    delay = float(cfg.get("ingestion", {}).get("reconnect_delay", 2.0))
    source = cfg.get("source", "simulated")
    if source == "mqtt":
        return MqttCloudFeed(cfg, delay)
    if source == "simulated":
        from stubs.simulated import SimulatedCloudFeed
        return SimulatedCloudFeed(cfg, delay)
    raise ValueError(f"source inconnue : {source!r} (attendu : mqtt | simulated)")


__all__ = ["CloudMessage", "Receiver", "build_receiver", "decode"]
