"""Envoi des résumés vers le Fog par MQTT (§3.2).

Un nœud edge = une machine. Les résumés qualifiés produits par processing.py sont
publiés sur le broker local du Fog, en JSON, sous le sujet :

    {topic_base}/{machine}/{capteur}/features

paho gère la connexion en arrière-plan et se reconnecte tout seul. Un message
"birth/death" retenu sur {topic_base}/{machine}/status dit au Fog si la machine
est en ligne (health check, équivalent léger du birth/death de Sparkplug B).

Réglages par variables d'environnement (comme VIEW) :
    MACHINE         identifiant de cette machine (défaut : nom d'hôte)
    FOG_HOST        broker du Fog (publication active seulement si défini)
    FOG_PORT        défaut 1883
    FOG_TOPIC_BASE  défaut usine/ligne1
    FOG_QOS         défaut 1 (au moins une fois)

TODO(résilience) : buffer disque 24 h (moins, vu avec rocher à l'oral haha) pour survivre à un redémarrage de l'edge
et rejouer dans l'ordre à la reconnexion (§5.4). paho ne garde sa file qu'en RAM.
"""
from __future__ import annotations

import json
import logging
import os
import socket

log = logging.getLogger("edge.sink")


class FogSink:
    def __init__(self):
        self.machine = os.getenv("MACHINE", socket.gethostname())
        self.host = os.getenv("FOG_HOST", "localhost")
        self.port = int(os.getenv("FOG_PORT", "1883"))
        self.topic_base = os.getenv("FOG_TOPIC_BASE", "usine/ligne1")
        self.qos = int(os.getenv("FOG_QOS", "1"))
        self._status = f"{self.topic_base}/{self.machine}/status"
        self._client = None

    def _connect(self) -> None:
        import paho.mqtt.client as mqtt     # dépendance chargée seulement si on publie

        c = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=f"edge-{self.machine}")
        c.will_set(self._status, "offline", qos=1, retain=True)          # death (publié par le broker)
        c.on_connect = lambda cl, u, flags, rc, props: cl.publish(       # birth
            self._status, "online", qos=1, retain=True)
        c.connect_async(self.host, self.port)   # async : l'ordre de démarrage edge/broker importe peu
        c.loop_start()                          # thread réseau + reconnexion automatique
        self._client = c
        log.info("publication vers le Fog %s:%d (machine %s)", self.host, self.port, self.machine)

    def publish(self, summary: dict) -> None:
        if self._client is None:
            try:
                self._connect()
            except Exception as e:              # broker injoignable : on n'arrête pas l'acquisition
                log.warning("Fog injoignable (%s), résumé non publié", e)
                return
        topic = f"{self.topic_base}/{self.machine}/{summary['sensor']}/features"
        self._client.publish(topic, json.dumps(summary), qos=self.qos)
