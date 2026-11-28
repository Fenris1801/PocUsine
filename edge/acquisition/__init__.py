from .base import Acquirer, SampleBlock
from .iepe import IEPEChannel
from .iolink import IOLinkDevice
from .simulated import SimulatedWire


def build_acquirer(sensor: dict, cfg: dict) -> Acquirer:
    """Choisit le driver d'un capteur selon la source (simulated / hardware) et son interface."""
    sim = cfg.get("simulated", {})
    delay = float(sim.get("reconnect_delay", 2.0))
    if cfg.get("source", "simulated") == "simulated":
        return SimulatedWire(sensor, sim.get("host", "localhost"), bool(sim.get("timestamp", False)), delay)
    drivers = {"iepe": IEPEChannel, "iolink": IOLinkDevice}
    try:
        return drivers[sensor["interface"]](sensor, delay)
    except KeyError:
        raise ValueError(f"{sensor['name']} : interface inconnue {sensor.get('interface')!r}") from None


__all__ = ["Acquirer", "SampleBlock", "SimulatedWire", "IEPEChannel", "IOLinkDevice", "build_acquirer"]
