# stubs : code jetable, non branché à un Fog

Ce dossier est **temporaire**. Il ne contient que le **faux Fog**, à supprimer une fois qu'un Fog publiera vraiment vers le Cloud. On l'isole ici pour repérer d'un coup d'œil ce qui est à nettoyer.

| Fichier | Ce que c'est | Devenir |
|---|---|---|
| [`simulated.py`](simulated.py) | **Faux Fog** : invente des rapports au **même format** que `fog/reporting.py` (mêmes clés : `machine`, `window_start`, `sensors`, `health`, `belief_fault`, `conflict`, `events`...), avec des anomalies, pour faire tourner l'ingestion, le jumeau numérique et la supervision sans Fog ni broker. | **À supprimer** le jour où le Fog publie. |

> La réception MQTT réelle n'est **pas** ici : c'est un vrai driver, dans [`../ingestion.py`](../ingestion.py) (`MqttCloudFeed`). Seul le faux Fog est jetable.

Le reste du Cloud ne dépend **pas** de ce dossier : [`build_receiver`](../ingestion.py) importe `SimulatedCloudFeed` paresseusement, seulement quand `source: simulated`. Supprimer `stubs/` ne casse donc que le mode simulé, pas le module `ingestion` (qui garde le contrat réel : `CloudMessage` + `Receiver` + `decode`, et le driver MQTT).

## Quand le Fog publiera pour de vrai

1. côté Fog, remplir le `TODO(transport)` de `fog/CloudPublisher.py` : publier le `Report`/événement en JSON sur `usine/cloud/{agregats|evenements}/{machine}` ;
2. côté Cloud, passer `source: mqtt` dans [`../config.yaml`](../config.yaml) — le driver `MqttCloudFeed` est déjà prêt ;
3. **supprimer ce dossier `stubs/`** et le `if source == "simulated"` de [`build_receiver`](../ingestion.py).
