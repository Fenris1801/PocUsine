# motor-bench : banc moteur simulé (rejeu UOEMD-VAFCVS)

Ce service rejoue le dataset *University of Ottawa Electric Motor Dataset* (Mendeley Data, DOI 10.17632/msxs4vj48g.1, licence CC BY 4.0) comme si cinq capteurs réels étaient câblés sur un Arduino.

## Capteurs simulés

| Port | Capteur | Composant modélisé | Cadence | Résolution |
|---|---|---|---|---|
| 5001-5003 | Accéléromètres 1-3 (m/s²) | ADXL345 ±16 g | 3200 Hz, paquets de 32 (FIFO) | 0,0383 m/s² |
| 5004 | Microphone (V) | Électret + MAX4466 sur l'ADC 10 bits de l'Arduino | 8000 Hz | 4,88 mV |
| 5005 | Température (°C) | DS18B20 | 1 Hz | 0,0625 °C |
| 5000 | Contrôle | | | |

Pour chaque capteur, le signal enregistré à 42 kHz passe par quatre étapes :
1. ré-échantillonnage à la cadence du composant, avec un filtre anti-repliement ;
2. pour le thermomètre, moyenne sur la fenêtre de conversion ;
3. ajout du bruit propre au capteur, puis saturation à sa plage de mesure ;
4. quantification au pas du composant (1 LSB).

Tous les capteurs partagent la même horloge et le temps tourne même sans client. Un Arduino qui se branche reçoit donc le flux en cours, comme sur un vrai banc.

## Protocole du « fil »

Le capteur envoie une connexion TCP par fil, avec une valeur par ligne (`\n`), en texte ASCII. Il pousse les valeurs tout seul, sans requête de ta part. Les capteurs rapides arrivent par rafales, à la manière d'une FIFO matérielle.

```
-1.341
-1.264
...
```

- `timestamp: true` dans `config.yaml` donne des lignes de la forme `t_secondes,valeur`.
- `output: raw` sur un capteur envoie le code entier brut (LSB ou pas d'ADC) au lieu de la valeur physique. C'est l'Arduino qui doit alors faire la conversion.

## Lancement

```bash
mkdir data && cp /chemin/vers/dataset/*.csv data/
docker compose up --build
```

Hors Docker : `pip install -r requirements.txt && python simulator.py --data-dir ./data`

## Changer de scénario à chaud (ex. faire apparaître une panne)

```bash
nc localhost 5000
list
scenario SW-1-0
status
```

Variables d'environnement : `SCENARIO`, `DATA_DIR`, `CONFIG`, `HOST`, `LOG_LEVEL`.

## Vérifier

```bash
python test_client.py --host localhost --ports 5001 5004 5005
```

## Limites

- Chaque fichier ne dure que 10 s et il est rejoué en boucle. Il y a donc une petite discontinuité à chaque raccord.
- Le dataset ne contient pas de gravité sur les axes d'accélération. Un vrai ADXL345 aurait environ 9,81 m/s² sur l'axe vertical.
