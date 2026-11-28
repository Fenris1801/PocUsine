"""Point d'entrée du traitement : c'est ici que tu branches ta partie.

handle() reçoit chaque SampleBlock produit par l'acquisition, tous capteurs
confondus. block.sensor dit de quel capteur il vient.
Garde handle() rapide : si elle bloque, la file se remplit et l'acquisition attend.
"""
from __future__ import annotations

import logging

from acquisition import SampleBlock

log = logging.getLogger("edge.processing")


async def handle(block: SampleBlock) -> None:
    # TODO(traitement) : fenêtrage, FFT, détection de panne, envoi vers le cloud...
    log.debug("%-12s %3d éch. t0=%.3f premier=%s %s",
              block.sensor, len(block.values), block.t0, block.values[0], block.unit)
