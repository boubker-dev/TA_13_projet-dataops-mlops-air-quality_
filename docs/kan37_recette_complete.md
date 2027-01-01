# KAN-37 • Recette complète sur une seule machine, 31 décembre 2026

**Résultat.** Les six contrôles de `scripts.validate_kan37` réussissent sur une même machine et une même révision. Spark reprend après un arrêt brutal, sans perte ni doublon. Les cinq DAG ont été exécutés et les écrans ont été ouverts sur les données de l'essai.

**Environnement.** Machine Linux isolée (4 cœurs, 15 Go), Docker, Python 3.11, Spark 3.5.8 dans l'image `apache/spark:3.5.8-python3`. Code : `main` (`370e0d4`) fusionné avec la branche de la PR 17 (`872891c`), plus les corrections ci-dessous. Un second passage reprend la révision `280e645` de Boubker (voir plus bas). Volumes Kafka, PostgreSQL et Airflow vides au départ. Essai préparé avec l'assistant Claude pour Brahim ASKARNE. Il ne remplace pas la revue de l'équipe.

## Contrôles des services

| Contrôle | Résultat |
|---|---|
| Kafka | Les trois topics sont disponibles |
| ETL | Contenu Kafka comparé à PostgreSQL, sans écart |
| Catalogue | 2 jeux de données, 8 relations, métriques à jour |
| Airflow | Planificateur et métabase actifs, cinq DAG, aucune erreur d'import |
| MLflow | Champion PM2.5 : version 1 |
| API | Même version que le champion, 34,4 µg/m³ sur la requête d'exemple |

Tests automatisés : 54 réussis sur 54, puis 59 sur 59 au second passage. Les quatre tests de Spark demandent `PYSPARK_PYTHON`, comme l'indique [kan37.md](kan37.md).

## Reprise de Spark après un arrêt

Deux lots de 1 000 mesures simulées, cinq capteurs, 10 % de pics, graines 42 puis 37. Pendant le deuxième lot, les deux traitements Spark sont arrêtés par `kill -9`, puis relancés avec les mêmes points de reprise.

| Étape (UTC) | raw_data | processed_data | anomalies | Mesures SQL | Alertes SQL |
|---|---:|---:|---:|---:|---:|
| Fin du premier lot | 1 000 | 1 000 | 90 | 1 000 | 90 |
| 23:00:29, avant l'arrêt | 1 578 | 1 489 | 138 | 1 259 | 126 |
| 23:00:41, production finie, Spark arrêté | 2 000 | 1 489 | 138 | 1 259 | 126 |
| Après la relance | 2 000 | 2 000 | 178 | 2 000 | 178 |

Le retard est rattrapé en 19 secondes environ, démarrage de Spark compris. `scripts.validate_etl` compte 0 doublon dans les deux topics et 0 message invalide. Kafka garantit une livraison au moins une fois : un autre arrêt pourrait produire un doublon dans un topic. La clé `event_id` l'écarte dans PostgreSQL.

## Second passage avec la révision 280e645

Boubker a ensuite publié sa propre correction du service `spark` et un contrôle plus strict de MLflow et de l'API. Cette PR reprend son `docker-compose.yml` sans modification. Les services ont été relancés avec ses fichiers, sur les mêmes volumes :

- 59 tests réussis sur 59 (`tests` et `mlops/flux/test_flux.py`) ;
- maître Spark démarré, puis flux repris depuis les points de reprise existants ;
- 200 nouvelles mesures : 2 200 mesures et 195 alertes au total, dans Kafka comme dans PostgreSQL, sans doublon ;
- 6 contrôles sur 6 avec le nouveau `scripts.validate_kan37`. L'API et MLflow désignent le même entraînement et la même version 1.

Les DAG et les écrans n'ont pas été rejoués pendant ce second passage.

## DAG Airflow

Les exécutions manuelles portent l'identifiant `recette-37`.

| DAG | Résultat | Observation |
|---|---|---|
| `air_quality_daily_pipeline` | Succès | 2 000 mesures lues dans PostgreSQL pour le 31 décembre, complétude 100 %, exécution MLflow `04fddda316d54f5e9131f47fb63db8e7` |
| `air_quality_historical_backfill` | Succès | |
| `catalog_metadata_pipeline` | Succès | |
| `ml_lifecycle` | Succès | Entraînement `1514501e0c1d4593903b55f9f7f69873`, version 3 refusée : MAE 4,8134, égale à celle du champion. La version 1 reste en service |
| `air_quality_alert_failure_test` | Échec attendu | L'échec volontaire est détecté. Aucun message envoyé, car aucune destination n'est configurée |

L'exécution automatique du 30 décembre attendait des données absentes, comme prévu par le capteur. Elle a été arrêtée à la main pour libérer la file. Le score F1 de 1 du DAG quotidien vient de sa règle statistique appliquée au lot qui a servi à la régler. Il ne mesure pas la qualité du modèle.

## Problèmes trouvés et corrigés

| Problème dans `main` | Correction |
|---|---|
| Le service `spark` n'est pas sur le réseau `air-quality-network` : il ne trouve ni Kafka ni PostgreSQL | Réseau ajouté (`280e645`) |
| Le service `spark` utilise `kafka:9092`, réservé au poste hôte | `kafka:29092` (`280e645`) |
| Mot de passe PostgreSQL par défaut dans le service `spark` | Variable obligatoire, comme pour les autres services (`280e645`) |
| Le tableau de la qualité de l'air affiche 1 000 mesures au lieu de 2 000, et un nombre d'alertes sur un autre périmètre | Limite relevée à 20 000 avec un message, alertes comptées sur les mesures affichées |
| Le tableau ML affiche 0 champion dès qu'une version plus récente existe | Lecture de toutes les versions du registre |
| Aucune liste de dépendances pour les tableaux de bord | `requirements-dashboard.txt` |

## Limites

- L'essai a lieu sur une machine Linux de recette, pas sur un portable du groupe.
- Le service `spark` a été lancé avec ses dépendances Python déjà fournies. Son installation par `pip` au démarrage n'a pas été testée.
- MLflow utilisait une base SQLite et le registre d'essai de la campagne KAN-30, qui contient des modèles de test. Le compteur de champions y vaut donc 3.
- Les mesures sont simulées. L'envoi réel d'un courriel reste à vérifier.
- « Meilleur MAE » dans le tableau ML (2,58) vient de la validation. Le résultat sur le jeu de test est 4,81.
