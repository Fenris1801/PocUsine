"""Capteurs piézoélectriques IEPE (accéléromètres, microphones de mesure).

Rappel matériel : IEPE n'est pas un protocole numérique. Le capteur contient un
préampli alimenté par un courant constant (2-20 mA, typiquement 4 mA sous 24 V)
sur le même fil coaxial que le signal. Il faut donc, côté edge :
  1. une source de courant d'excitation,
  2. un couplage AC (le signal oscille autour d'une tension de polarisation ~12 V),
  3. un ADC rapide avec anti-repliement (> 2,5 x la bande utile).

Sur Raspberry Pi, la solution clé en main est une carte DAQ HAT type MCC 172
(2 voies IEPE, 24 bits, jusqu'à 51,2 kéch/s, lib Python "daqhats").
Sur Arduino, il faut un étage de conditionnement maison + un ADC externe
(l'ADC 10 bits interne d'un Uno est trop lent et trop peu résolu pour de la vibration).

Conversion : accel (m/s²) = tension (V) / (sensibilité mV/g / 1000) * 9.80665
"""
from __future__ import annotations

from .base import Acquirer

G = 9.80665


class IEPEChannel(Acquirer):
    def __init__(self, cfg: dict, reconnect_delay: float):
        super().__init__(cfg, reconnect_delay)
        hw = cfg.get("hw", {})
        self.board = int(hw.get("board", 0))
        self.channel = int(hw.get("channel", 0))
        self.sensitivity = hw.get("sensitivity_mv_per_g")  # None => on rend la tension brute
        self._hat = None

    def to_physical(self, volts: float) -> float:
        if self.sensitivity is None:
            return volts
        return volts / (float(self.sensitivity) / 1000.0) * G

    async def open(self) -> None:
        # TODO(matériel) : exemple pour MCC 172, à valider sur la carte réelle.
        #
        #   from daqhats import mcc172, OptionFlags, SourceType
        #   self._hat = mcc172(self.board)
        #   self._hat.iepe_config_write(self.channel, 1)          # active l'excitation 4 mA
        #   self._hat.a_in_clock_config_write(SourceType.LOCAL, self.rate)
        #   self._hat.a_in_scan_start(1 << self.channel, 0, OptionFlags.CONTINUOUS)
        #
        # Attention : les 2 voies d'une MCC 172 partagent la même horloge et le même
        # scan. Deux capteurs sur une même carte doivent avoir la même cadence, et il
        # faudra alors un seul scan par carte, dont on répartit les voies entrelacées.
        # Cadences possibles : 51200 / n (n = 1..256), donc 3200 Hz ok, 8000 Hz non.
        raise NotImplementedError(f"{self.name} : driver IEPE matériel à écrire (voir acquisition/iepe.py)")

    async def read_block(self) -> list[float]:
        # TODO(matériel) : lecture bloquante => à exécuter dans un thread.
        #
        #   res = await asyncio.to_thread(self._hat.a_in_scan_read, self.block_size, 1.0)
        #   if res.hardware_overrun or res.buffer_overrun:
        #       log.warning("%s : échantillons perdus", self.name)
        #   return [self.to_physical(v) for v in res.data]
        raise NotImplementedError

    async def close(self) -> None:
        # TODO(matériel) : self._hat.a_in_scan_stop(); self._hat.a_in_scan_cleanup()
        self._hat = None
