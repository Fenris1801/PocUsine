# edge : acquisition des capteurs câblés

Ce service tourne sur la carte edge. Il récupère les valeurs de chaque capteur câblé et les transmet au traitement sous forme de blocs (`SampleBlock`). Il ne fait aucun traitement lui-même : ce sera le rôle de [processing.py](processing.py).

## Capteurs

| Capteur | Interface | Cadence | Bloc |
|---|---|---|---|
| accel1, accel2, accel3 | IEPE (accéléromètre piézo) | 3200 Hz | 32 éch. |
| microphone | IEPE | 8000 Hz | 64 éch. |
| temperature | IO-Link (capteur lent) | 1 Hz | 1 éch. |

Tout se règle dans [config.yaml](config.yaml).

## Deux sources

- `source: simulated` : l'edge lit les « fils » TCP du service [rejeuxCapteurs](../rejeuxCapteurs/README.md). Ce mode fonctionne déjà.
- `source: hardware` : l'edge lit le vrai matériel. Les drivers sont pour l'instant des brouillons, et chaque partie à écrire porte un `TODO(matériel)` :
  - [acquisition/iepe.py](acquisition/iepe.py) : carte d'acquisition IEPE (exemple donné pour une MCC 172 sur Raspberry Pi) ;
  - [acquisition/iolink.py](acquisition/iolink.py) : maître IO-Link (exemple donné pour une API REST/JSON).

Les deux sources produisent exactement les mêmes `SampleBlock`. Passer du simulateur au matériel ne change donc rien côté traitement.

## Ce que reçoit le traitement

```python
SampleBlock(sensor="accel1", interface="iepe", unit="m/s^2", rate=3200.0,
            t0=1795876773.562, values=[0.421, ...])   # échantillon i daté à t0 + i/rate
```

`handle(block)` dans [processing.py](processing.py) est appelée pour chaque bloc. C'est là que tu branches ton code.

## Lancement

Avec le simulateur, depuis la racine du projet :

```bash
docker compose up --build        # lance motor-bench + edge (CSV du dataset dans rejeuxCapteurs/data/)
```

Hors Docker (le simulateur doit tourner et exposer ses ports) :

```bash
pip install -r requirements.txt
python edge.py --host localhost            # LOG_LEVEL=DEBUG pour voir chaque bloc
python edge.py --source hardware           # sur la vraie carte
```

Variables d'environnement : `CONFIG`, `SOURCE`, `BENCH_HOST`, `LOG_LEVEL`.

Toutes les 10 s, l'edge affiche la cadence reçue pour chaque capteur. C'est le moyen le plus rapide de vérifier qu'aucun fil n'est mort.

## Choix Arduino ou Raspberry Pi

Le code est en Python : il vise un Raspberry Pi. Ce choix vient surtout du matériel :

- **IEPE** n'est pas un protocole numérique. C'est un signal analogique, alimenté en courant constant (environ 4 mA) sur le même fil. Il faut donc une carte de conditionnement avec un ADC rapide. Sur Raspberry Pi, il en existe des toutes prêtes (HAT IEPE). Sur Arduino, il faut fabriquer l'étage analogique soi-même, et l'ADC interne est trop limité pour mesurer des vibrations.
- **IO-Link** demande un maître IO-Link. Sur Raspberry Pi, un maître Ethernet avec API REST s'interroge très simplement. Sur Arduino, il faut un transceiver (MAX14819, L6360…) et une pile maître complète.

Si tu pars quand même sur un Arduino, garde le même découpage : un driver par interface, qui produit des blocs `(capteur, t0, cadence, valeurs)`.
