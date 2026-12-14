"""Réception réelle : abonné au broker MQTT local où publient les edges (§3.2).

Chaque edge publie, une fois par seconde et par capteur, le résumé qualifié
produit par edge/processing.py. Le Fog s'y abonne, en extrait la machine et le
capteur, et reconstruit un FeatureMessage pour l'analyse.

Contrat avec l'edge (respecté par edge/sink.py) :
  topic   : {topic_base}/{machine}/{capteur}/features   ex. usine/ligne1/M03/accel1/features
  payload : le résumé edge en JSON, tel quel. Exemples :
  vibration -> {"sensor":"accel1","unit":"m/s^2","t":1796..,"quality":"GOOD",
                    "indicators":{"rms":..,"kurtosis":..,"velocity_rms_mm_s":..,"bands":[..]}}
  lent      -> {"sensor":"temperature","unit":"degC","t":1796..,"quality":"GOOD",
                    "indicators":{"value":..,"slope_per_min":..}}

paho-mqtt est importé paresseusement (dans open()) : tant qu'on reste en
`source: simulated`, aucune dépendance MQTT n'est requise.
"""
from __future__ import annotations

import asyncio
import json
import logging

from .base import FeatureMessage, Receiver

log = logging.getLogger("fog.ingestion.mqtt")


def kind_of(sensor: str, indicators: dict) -> str:
    """Devine la grandeur à partir du nom du capteur et des indicateurs présents.

    L'edge ne met pas la grandeur dans le résumé : un signal rapide porte
    `kurtosis`/`velocity_rms_mm_s`, un signal lent porte `value`. Le nom précise
    le type exact (température, pression...) pour router vers le bon détecteur.
    """
    name = sensor.lower()
    if "kurtosis" in indicators or "velocity_rms_mm_s" in indicators:
        return "acoustic" if "micro" in name else "vibration"
    if "temp" in name:
        return "temperature"
    if "press" in name:
        return "pressure"
    if any(k in name for k in ("cour", "curr", "amp")):
        return "current"
    if any(k in name for k in ("vit", "speed", "rpm", "tach")):
        return "speed"
    return "slow"


def decode(topic: str, payload: bytes | str, machine_index: int = -3) -> FeatureMessage:
    """Sujet MQTT + résumé JSON de l'edge -> FeatureMessage. Testable sans broker.

    La machine est lue dans le sujet ({topic_base}/{machine}/{capteur}/features ->
    3e segment en partant de la fin), le reste dans le payload.
    """
    summary = json.loads(payload)
    parts = topic.split("/")
    machine = parts[machine_index] if len(parts) >= abs(machine_index) else "?"
    sensor = summary.get("sensor") or (parts[-2] if len(parts) >= 2 else "?")
    indicators = summary.get("indicators") or {}
    return FeatureMessage(
        machine=machine,
        sensor=sensor,
        kind=kind_of(sensor, indicators),
        t0=float(summary.get("t", 0.0)),
        quality=summary.get("quality", "GOOD"),
        features=indicators,
        state=summary.get("state", "production"),
        unit=str(summary.get("unit", "")),
    )


class MqttFeed(Receiver):
    def __init__(self, cfg: dict, reconnect_delay: float):
        super().__init__({"name": "MqttFeed"}, reconnect_delay)
        m = cfg.get("ingestion", {}).get("mqtt", {})
        self.host = m.get("host", "localhost")
        self.port = int(m.get("port", 1883))
        base = m.get("topic_base", "usine/ligne1")
        self.topic = m.get("topic", f"{base}/+/+/features")   # toutes machines/capteurs (pas le status)
        self._loop: asyncio.AbstractEventLoop | None = None
        self._queue: asyncio.Queue[FeatureMessage] | None = None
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
        client.on_connect = lambda c, u, flags, rc, props: c.subscribe(self.topic)
        client.on_message = self._on_message
        client.connect(self.host, self.port)   # lève si le broker est injoignable -> run() réessaie
        client.loop_start()
        self._client = client
        log.info("abonné à %s sur %s:%d", self.topic, self.host, self.port)

    async def read_message(self) -> FeatureMessage:
        assert self._queue is not None
        return await self._queue.get()

    async def close(self) -> None:
        if self._client is not None:
            self._client.loop_stop()
            self._client.disconnect()
        self._client = None
