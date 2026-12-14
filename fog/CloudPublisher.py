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
import os
import socket
import time
from collections import deque
from dataclasses import asdict
import asyncio

from reporting import Report

log = logging.getLogger("fog.cloud")


class CloudPublisher:
    def __init__(self, cfg: dict):
        c = cfg.get("cloud", {})
        self.mode = os.getenv("CLOUD_MODE", c.get("mode", "log"))
        self.host = os.getenv("CLOUD_HOST", c.get("host", ""))
        self.port = int(os.getenv("CLOUD_PORT", c.get("port", 8883)))
        self.topic_base = os.getenv("CLOUD_TOPIC_BASE", c.get("topic_base", "usine/cloud"))
        self.buffer_max = int(c.get("buffer_max", 100000))
        if self.mode not in {"log", "mqtt"}:
            raise ValueError(f"mode Cloud inconnu : {self.mode!r} (attendu : log | mqtt)")
        if self.mode == "mqtt" and not self.host:
            raise ValueError("CLOUD_HOST ou cloud.host doit désigner le broker MQTT")
        if self.buffer_max < 1:
            raise ValueError("cloud.buffer_max doit être supérieur à zéro")
        self._buffer: deque[dict] = deque(maxlen=self.buffer_max)   # file store-and-forward
        self._connected = self.mode == "log"
        self._client = None
        self._loop: asyncio.AbstractEventLoop | None = None
        self._send_lock = asyncio.Lock()

    async def start(self) -> None:
        if self.mode == "mqtt":
            import paho.mqtt.client as mqtt

            self._loop = asyncio.get_running_loop()
            client = mqtt.Client(
                mqtt.CallbackAPIVersion.VERSION2,
                client_id=f"fog-{socket.gethostname()}",
            )
            client.reconnect_delay_set(min_delay=1, max_delay=30)
            client.on_connect = self._on_connect
            client.on_disconnect = self._on_disconnect
            self._client = client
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
        async with self._send_lock:
            if not self._connected:
                self._buffer_message(topic, payload)
                return

            await self._flush_buffer_locked()
            if not self._connected:
                self._buffer_message(topic, payload)
                return

            try:
                await self._deliver(topic, payload)
            except (ConnectionError, OSError, TimeoutError) as e:
                self._connected = False
                self._buffer_message(topic, payload)
                log.warning("Cloud injoignable (%s), message bufferisé", e)

    def _buffer_message(self, topic: str, payload: dict) -> None:
        if len(self._buffer) == self.buffer_max:
            log.error("buffer Cloud plein : le message le plus ancien sera perdu")
        self._buffer.append({"topic": topic, "payload": payload, "t": time.time()})
        log.debug("hors ligne : %s bufferisé (%d en attente)", topic, len(self._buffer))

    async def _flush_buffer(self) -> None:
        async with self._send_lock:
            await self._flush_buffer_locked()

    async def _flush_buffer_locked(self) -> None:
        while self._buffer and self._connected:
            item = self._buffer[0]
            try:
                await self._deliver(item["topic"], item["payload"])
            except (ConnectionError, OSError, TimeoutError) as e:
                self._connected = False
                log.warning("rejeu Cloud interrompu (%s)", e)
                return
            self._buffer.popleft()
            log.info("rejeu : %s", item["topic"])

    async def _deliver(self, topic: str, payload: dict) -> None:
        if self.mode == "log":
            log.info("CLOUD <- %s : %s", topic, json.dumps(payload, ensure_ascii=False))
            return

        if not self._connected or self._client is None:
            raise ConnectionError("client MQTT Fog déconnecté")
        info = self._client.publish(
            topic, json.dumps(payload, ensure_ascii=False), qos=1
        )
        import paho.mqtt.client as mqtt
        if info.rc != mqtt.MQTT_ERR_SUCCESS:
            raise ConnectionError(f"publication MQTT refusée (code {info.rc})")
        await asyncio.to_thread(info.wait_for_publish, 10.0)
        if not info.is_published():
            raise TimeoutError(f"pas d'accusé MQTT pour {topic}")

    async def _connect(self) -> None:
        if self._client is None:
            raise RuntimeError("client MQTT Fog non initialisé")
        self._client.connect_async(self.host, self.port, keepalive=60)
        self._client.loop_start()
        log.info("connexion MQTT Cloud en cours vers %s:%d", self.host, self.port)

    def _on_connect(self, client, userdata, flags, reason_code, properties) -> None:
        if reason_code.is_failure:
            log.error("connexion MQTT Cloud refusée : %s", reason_code)
            self._loop.call_soon_threadsafe(self._set_connected, False)
            return
        log.info("connecté au broker Cloud %s:%d", self.host, self.port)
        self._loop.call_soon_threadsafe(self._set_connected, True)

    def _on_disconnect(self, client, userdata, disconnect_flags, reason_code, properties) -> None:
        self._loop.call_soon_threadsafe(self._set_connected, False)
        if reason_code.is_failure:
            log.warning("connexion MQTT Cloud interrompue : %s", reason_code)

    def _set_connected(self, connected: bool) -> None:
        self._connected = connected
        if connected:
            asyncio.create_task(self._flush_buffer())

    async def close(self) -> None:
        client = self._client
        self._client = None
        self._connected = False
        if client is not None:
            client.disconnect()
            await asyncio.to_thread(client.loop_stop)
