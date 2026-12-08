"""Publication vers le Cloud (§3.3, §5.2, §5.4).

Le Fog publie ses rapports et ses événements vers le broker du Cloud (MoM, au
moins une fois). La liaison Internet n'est pas garantie : si elle est coupée,
les rapports s'accumulent dans un buffer sur disque (store-and-forward) et sont
rejoués dans l'ordre à la reconnexion. Le Cloud dédoublonne par la clé
(machine, fenêtre).

Deux modes, comme partout dans le projet :
  - mode `log`  : on écrit simplement le rapport dans les logs (démo, sans broker)
  - mode `mqtt` : publication réelle MQTT sur TLS, à compléter (TODO transport)
"""
from __future__ import annotations

import json
import logging
import time
from collections import deque
from dataclasses import asdict

from reporting import Report

log = logging.getLogger("fog.cloud")


class CloudPublisher:
    def __init__(self, cfg: dict):
        c = cfg.get("cloud", {})
        self.mode = c.get("mode", "log")
        self.host = c.get("host", "")
        self.port = int(c.get("port", 8883))
        self.topic_base = c.get("topic_base", "usine/cloud")
        self.buffer_max = int(c.get("buffer_max", 100000))
        self._buffer: deque[dict] = deque(maxlen=self.buffer_max)   # file store-and-forward
        self._connected = self.mode == "log"
        self._client = None

    async def start(self) -> None:
        if self.mode == "mqtt":
            await self._connect()

    def _topic(self, kind: str, machine: str) -> str:
        return f"{self.topic_base}/{kind}/{machine}"

    async def publish(self, report: Report) -> None:
        await self._send(self._topic("agregats", report.machine), asdict(report))
        for event in report.events:                 # événements : priorité haute
            await self.publish_event(event)

    async def publish_event(self, event: dict) -> None:
        await self._send(self._topic("evenements", event.get("machine", "?")), event)

    async def _send(self, topic: str, payload: dict) -> None:
        """Envoie si connecté, sinon bufferise. Rejoue le buffer dès que possible."""
        if self._connected:
            await self._flush_buffer()
            await self._deliver(topic, payload)
        else:
            self._buffer.append({"topic": topic, "payload": payload, "t": time.time()})
            log.debug("hors ligne : %s bufferisé (%d en attente)", topic, len(self._buffer))

    async def _flush_buffer(self) -> None:
        while self._buffer and self._connected:
            item = self._buffer.popleft()
            await self._deliver(item["topic"], item["payload"])
            log.info("rejeu : %s", item["topic"])

    async def _deliver(self, topic: str, payload: dict) -> None:
        if self.mode == "log":
            log.info("CLOUD <- %s : %s", topic, json.dumps(payload, ensure_ascii=False))
            return
        # TODO(transport) : publication MQTT réelle. Exemple paho-mqtt sur TLS :
        #
        #   info = self._client.publish(topic, json.dumps(payload), qos=1)
        #   info.wait_for_publish()
        #
        # En cas d'échec réseau, lève ConnectionError pour repasser en bufferisation.
        raise NotImplementedError("publication MQTT Cloud à écrire (voir cloud.py)")

    async def _connect(self) -> None:
        # TODO(transport) : connexion au broker Cloud, TLS 1.3, session persistante (§7.2).
        #
        #   import paho.mqtt.client as mqtt
        #   self._client = mqtt.Client(client_id=..., clean_session=False)
        #   self._client.tls_set(ca_certs=..., certfile=..., keyfile=...)   # auth mutuelle
        #   self._client.connect(self.host, self.port)
        #   self._client.loop_start()
        #   self._connected = True
        raise NotImplementedError("connexion Cloud à écrire (voir cloud.py)")
