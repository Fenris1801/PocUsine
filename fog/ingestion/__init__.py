from .base import FeatureMessage, Receiver


def build_receiver(cfg: dict) -> Receiver:
    """Choisit la source de messages selon `source`.

    - `mqtt`      : vrai abonné au broker où publient les edges (ingestion/mqtt.py).
                    paho-mqtt n'est importé que dans ce cas.
    - `simulated` : faux edge jetable (stubs/), importé paresseusement pour que
                    supprimer stubs/ ne casse pas le paquet ingestion.
    """
    delay = float(cfg.get("ingestion", {}).get("reconnect_delay", 2.0))
    source = cfg.get("source", "simulated")
    if source == "mqtt":
        from .mqtt import MqttFeed
        return MqttFeed(cfg, delay)
    if source == "simulated":
        from stubs.simulated import SimulatedFeed
        return SimulatedFeed(cfg, delay)
    raise ValueError(f"source inconnue : {source!r} (attendu : mqtt | simulated)")


__all__ = ["FeatureMessage", "Receiver", "build_receiver"]
