# fog : passerelle de ligne

Ce service tourne sur la passerelle **Fog**, une par ligne de production. Il fait le lien entre les edges (un par machine) et le Cloud. Il ne voit jamais le signal brut : l'edge a déjà fenêtré, filtré et extrait les caractéristiques. Le Fog, lui, fait trois choses :

1. **Ingestion** — il récupère les données pré-traitées envoyées par les edges ([`ingestion/`](ingestion/)).
2. **Analyse des erreurs** — il juge la fiabilité des mesures et détecte les défauts possibles de chaque machine ([`analysis.py`](analysis.py)).
3. **Reporting** — il agrège les résultats par fenêtre d'une minute et prépare les rapports pour le Cloud ([`reporting.py`](reporting.py), [`cloud.py`](cloud.py)).

C'est le pendant, un étage plus haut, du service [`edge`](../edge/README.md) : même squelette (asyncio, une file, un vrai driver `mqtt` et un faux edge `simulated` pour tourner sans rien).

## Les trois étages

| Étage | Module | Rôle | Réf. rapport |
|---|---|---|---|
| Ingestion | [`ingestion/`](ingestion/) | reçoit les résumés de l'edge (MQTT) et les reconstruit en `FeatureMessage` | §3.2, §5.1 |
| Analyse | [`analysis.py`](analysis.py) | qualité des mesures, détecteurs vibratoire/thermique/électrique, fusion Dempster-Shafer, indice de santé | §4.3, §4.7 |
| Reporting | [`reporting.py`](reporting.py) | agrégats 1 min par capteur, événements, indice de santé par machine | §5.3 |
| Cloud | [`cloud.py`](cloud.py) | publication (MoM) + buffer store-and-forward et rejeu | §5.2, §5.4 |

Tout se règle dans [`config.yaml`](config.yaml).

## Ce que reçoit le Fog

L'edge publie **un résumé qualifié par seconde et par capteur** (produit par [`edge/processing.py`](../edge/processing.py)). L'ingestion le reconstruit en `FeatureMessage` — l'unité d'échange interne du Fog (à ne pas confondre avec le `SampleBlock` brut de l'edge).

```python
FeatureMessage(machine="M03", sensor="accel1", kind="vibration",
               t0=1796130612.9, quality="GOOD",
               features={"rms": 5.1, "kurtosis": 7.2, "velocity_rms_mm_s": 6.3, "bands": [...]},
               unit="m/s^2")
```

`features`, c'est exactement le dict `indicators` de l'edge. Selon le capteur :

- **vibration / acoustique** : `rms`, `peak`, `crest`, `kurtosis`, `dominant_hz`, `velocity_rms_mm_s` (ISO 20816), `bands` ;
- **signal lent** (température…) : `value` (filtrée) et `slope_per_min` (pente, déjà calculée par l'edge sur 10 min).

L'unité configurée sur l'Edge est transportée avec chaque résumé et ajoutée aux statistiques du rapport Cloud.

L'analyse lit ces clés avec `.get()`, donc un capteur peut en fournir plus ou moins sans rien casser. La `machine` vient du **topic MQTT** (`{topic_base}/{machine}/{capteur}`), car l'edge ne la met pas dans le payload.

## Ce que produit le Fog

- des **événements** (priorité haute), à chaque changement de statut d'une machine : `normal` → `anomalie` / `health_check`, avec les raisons ;
- des **rapports d'agrégats** par fenêtre d'une minute : par capteur `mean/min/max/std/count/good`, par machine `health` (0–100), `belief_fault`, `conflict`.

Exemple de rapport publié vers le Cloud :

```json
{
  "machine": "M01", "window_s": 60,
  "sensors": { "accel1": {"mean": 5.1, "std": 0.3, "count": 60, "good": 60}, "temperature": {"mean": 60.3, "...": "..."} },
  "health": 100, "belief_fault": 0.0, "conflict": 0.0,
  "events": [ {"type": "changement_statut", "from": "normal", "to": "anomalie", "reasons": ["kurtosis 7.0 > 6.0 (chocs, roulement)"]} ]
}
```

## Deux sources

- `source: mqtt` : **le vrai chemin.** Le Fog s'abonne au broker MQTT local où publient les edges, décode le résumé JSON et reconstruit le `FeatureMessage` ([`ingestion/mqtt.py`](ingestion/mqtt.py), basé sur `paho-mqtt`). Le contrat de topic/payload est décrit en tête de ce fichier. **Les deux côtés existent** : l'edge publie via [`edge/sink.py`](../edge/sink.py), le `docker-compose.yml` lance la chaîne complète.
- `source: simulated` : le **faux edge**, qui fabrique les mêmes résumés en interne ([`stubs/simulated.py`](stubs/simulated.py)) avec des scénarios de défaut. **Tourne sans edge ni broker** — pratique pour développer l'analyse. C'est du code jetable, isolé dans [`stubs/`](stubs/) (voir [`stubs/README.md`](stubs/README.md)).

Comme les deux sources produisent le **même** `FeatureMessage`, passer de l'un à l'autre ne change rien au reste du Fog.

Côté sortie Cloud, `cloud.mode: mqtt` publie les rapports et événements en QoS 1 sur `{topic_base}/{agregats|evenements}/{machine}`. Le Compose utilise le broker Mosquitto local en clair pour le PoC ; TLS et certificats restent à configurer pour la production. Le buffer de rejeu est en mémoire, pas sur disque.

## L'analyse en bref

Trois détecteurs indépendants donnent chacun un score de défaut, à partir des indicateurs de l'edge :

- **vibratoire** : `kurtosis` (> ~6 = chocs, roulement abîmé) et `velocity_rms_mm_s` (zone B ISO 20816) ;
- **thermique** : `slope_per_min`, la pente de température calculée par l'edge sur 10 min (une montée soutenue en régime établi = frottement / défaut de lubrification) ;
- **électrique** : écart du courant à son nominal (couple, usure) — désactivé tant qu'aucun capteur courant n'est configuré.

Le volet **prédictif** tient surtout à ces indicateurs de tendance (`slope_per_min`, kurtosis qui grimpe) : ils montent *avant* la panne franche, ce qui laisse le temps de planifier l'intervention.

Ces scores sont fusionnés par la règle de Dempster (`belief_fault`, `conflict`), chiffres remontés au Cloud. La décision, elle, suit des règles simples et lisibles :

- un capteur marqué `BAD` (figé, hors plage) → **health check**, pas d'alerte machine : on ne confond pas un capteur en défaut avec une panne ;
- un détecteur au-dessus du seuil → **anomalie** ;
- des détecteurs qui se contredisent fortement sans franchir le seuil → **health check** (capteur suspect).

Les seuils de [`config.yaml`](config.yaml) sont des valeurs de départ (le *validity frame* du rapport, §2.2), à affiner par apprentissage.

## Lancement

Avec Docker, depuis la racine du projet :

```bash
docker compose up --build fog        # tourne en mode simulé, sans edge
```

Hors Docker :

```bash
pip install -r requirements.txt
python fog.py                        # config.yaml (source: simulated)
python fog.py --source simulated     # force le faux edge
python fog.py --source mqtt          # abonné au broker local (besoin d'un broker + d'edges qui publient)
```

Variables d'environnement : `CONFIG`, `SOURCE`, `LOG_LEVEL` (`DEBUG` pour voir le détail). Toutes les 10 s, le Fog affiche le débit reçu par machine : c'est le moyen le plus rapide de vérifier que les edges remontent bien.

## La chaîne complète

Les deux côtés sont branchés. Depuis la racine du projet :

```bash
docker compose up --build        # motor-bench -> edge -> Mosquitto -> fog -> cloud -> MongoDB
```

- l'edge traite et publie ses résumés via [`edge/sink.py`](../edge/sink.py) sur `usine/ligne1/M01/{capteur}/features` ;
- le Fog (`SOURCE=mqtt`) s'y abonne, analyse et publie les rapports sur `usine/cloud/{agregats|evenements}/M01` ;
- le Cloud (`SOURCE=mqtt`) les reçoit, dédoublonne et enregistre chaque agrégat dans la collection MongoDB `pocusine.aggregates` ; les événements sont conservés dans les logs ;
- le volume Docker `mongodb-data` persiste la base entre redémarrages des conteneurs (`docker compose down -v` le supprime).
- le tableau de bord Cloud est disponible sur [`http://localhost:8080`](http://localhost:8080) et actualise l'état des machines toutes les 5 secondes ; les graphes par capteur sont repliés par défaut et tracent les moyennes des 60 dernières fenêtres.

Pour déboguer le flux brut sur le broker : `mosquitto_sub -h localhost -t 'usine/#' -v`.

Il ne reste qu'une dette de résilience : le buffer disque 24 h côté edge (`TODO(résilience)` dans [`edge/sink.py`](../edge/sink.py)) et le buffer store-and-forward côté Fog existe déjà ([`cloud.py`](cloud.py)). Quand tout tourne en MQTT, le dossier [`stubs/`](stubs/) (faux edge) peut être supprimé.
