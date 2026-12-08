# stubs : code jetable, non branché à l'edge

Ce dossier est **temporaire**. Il ne contient plus que le **faux edge**, à supprimer une fois que l'edge publiera vraiment. On l'isole ici pour repérer d'un coup d'œil ce qui est à nettoyer.

| Fichier | Ce que c'est | Devenir |
|---|---|---|
| [`simulated.py`](simulated.py) | **Faux edge** : invente des résumés au **même format** que `edge/processing.py` (mêmes clés : `rms`, `kurtosis`, `velocity_rms_mm_s`, `value`, `slope_per_min`...), avec des scénarios de défaut, pour faire tourner l'analyse et le reporting sans edge ni broker. | **À supprimer** le jour où l'edge publie. |

> La réception MQTT réelle n'est **plus** ici : elle est devenue un vrai driver, dans [`../ingestion/mqtt.py`](../ingestion/mqtt.py). Seul le faux edge reste jetable.

Le reste du Fog ne dépend **pas** de ce dossier : [`ingestion/build_receiver`](../ingestion/__init__.py) importe `SimulatedFeed` paresseusement, seulement quand `source: simulated`. Supprimer `stubs/` ne casse donc que le mode simulé, pas le paquet `ingestion` (qui garde le contrat réel : `FeatureMessage` + `Receiver` dans [`base.py`](../ingestion/base.py), et le driver MQTT).

## Quand l'edge publiera pour de vrai

1. côté edge, remplir le `TODO(fog)` de `edge/processing.publish()` : publier le résumé en JSON sur le topic `{topic_base}/{machine}/{capteur}` (voir le contrat dans [`../ingestion/mqtt.py`](../ingestion/mqtt.py)) ;
2. côté Fog, passer `source: mqtt` dans [`../config.yaml`](../config.yaml) — le driver est déjà prêt ;
3. **supprimer ce dossier `stubs/`** et le `if source == "simulated"` de [`build_receiver`](../ingestion/__init__.py).
