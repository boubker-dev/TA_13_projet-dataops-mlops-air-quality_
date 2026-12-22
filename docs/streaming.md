# ETL Streaming — KAN-10 à KAN-16

Le consommateur PySpark 3.5.8 lit `raw_data` à partir de Kafka et conserve les métadonnées `topic`, `partition` et `offset`. Le contrat JSON correspond à celui du producteur `dataops.iot`. Spark Structured Streaming valide les mesures, calcule les métriques, détecte les anomalies, publie les résultats dans Kafka et les stocke dans PostgreSQL.

## Démarrage

Prérequis : Python 3.11, Java 17, Docker Desktop (Kafka et PostgreSQL), et une connexion réseau pour télécharger le connecteur Kafka Spark au premier démarrage. Suivre d'abord [la recette d'ingestion](ingestion.md) pour configurer `.env`, démarrer Kafka et créer ses trois topics. Démarrer également PostgreSQL avec `docker compose up -d --wait kafka postgres`.

Depuis la racine du dépôt, dans l'environnement virtuel du projet :

```powershell
python -m pip install -r requirements-ingestion.txt -r requirements-streaming.txt
python -m dataops.iot.producer --count 20 --sensors 3 --interval 0 --seed 42
python -m dataops.streaming.consumer --view validation --once
python -m dataops.streaming.consumer --view metrics --once
python -m dataops.streaming.consumer --view publish --once
python -m dataops.streaming.consumer --view storage --once
```

Sans `--once`, la lecture continue avec un déclenchement toutes les 5 secondes. Utiliser un autre terminal pour lancer le producteur en continu. Ctrl+C arrête le consommateur.

### Exécution de Spark dans Docker (Windows)

Si Spark échoue sous Windows en raison des bibliothèques natives Hadoop (`winutils.exe`), utiliser l'image officielle Spark 3.5.8 sur le même réseau Docker que Kafka. Depuis Git Bash, à la racine du dépôt, après avoir démarré Kafka et publié les mesures :

```bash
docker pull apache/spark:3.5.8-java17-python3
MSYS_NO_PATHCONV=1 docker run --rm --user root \
  --network ta13-air-quality_air-quality-network \
  --mount "type=bind,source=$(pwd -W),target=/app" -w /app \
  -e KAFKA_BOOTSTRAP_SERVERS=kafka:29092 -e POSTGRES_HOST=postgres -e POSTGRES_PORT=5432 \
  --entrypoint /bin/bash apache/spark:3.5.8-java17-python3 -lc '
    set -e
    export PYTHONPATH="/opt/spark/python:$(echo /opt/spark/python/lib/py4j-*-src.zip)"
    python3 -m pip install python-dotenv==1.1.1 "psycopg[binary]==3.2.10"
    python3 -m dataops.streaming.consumer --view validation --once --checkpoint-dir preuves/streaming/docker-validation
    python3 -m dataops.streaming.consumer --view metrics --once --checkpoint-dir preuves/streaming/docker-metrics
    python3 -m dataops.streaming.consumer --view publish --once
    python3 -m dataops.streaming.consumer --view storage --once
    python3 -m unittest discover -s tests -p test_streaming.py -v
  '
```

Recette validée avec 20 messages Kafka, 20 mesures valides et trois agrégats par capteur (7, 7 et 6 mesures). Les deux tests automatisés ont réussi. Les checkpoints sont conservés dans `preuves/streaming/` ; choisir de nouveaux chemins pour rejouer tous les événements.

Les options `--bootstrap` et `--topic` permettent de changer le serveur ou le topic. Les valeurs par défaut proviennent de `.env` (`KAFKA_BOOTSTRAP_SERVERS`, `KAFKA_TOPIC_RAW`). Les offsets initiaux sont `earliest` ; chaque vue a un checkpoint distinct sous `preuves/streaming/`. Un redémarrage reprend depuis le checkpoint. Pour une nouvelle lecture de démonstration, utiliser `--checkpoint-dir preuves/streaming/demo-validation` (nouveau chemin pour chaque vue et configuration).

## KAN-10 — Consommation Kafka

`read_kafka` utilise `spark.readStream.format("kafka")`, décode les clés et valeurs UTF-8 et conserve les coordonnées du message Kafka ainsi que son horodatage. Un offset manquant provoque une erreur de lecture afin d'éviter une perte silencieuse.

## KAN-11 — Qualité des données

`validate_events` parse le JSON avec un schéma explicite, aplatit les mesures, supprime les espaces autour des chaînes et normalise le statut en minuscules. Les événements sont annotés avec `is_valid` et `validation_errors`.

| Champ | Contrôle |
|---|---|
| JSON | Objet exploitable selon le schéma |
| Identifiant | Format `CAP_001` (trois chiffres ou plus), égal à la clé Kafka |
| Horodatage | Date réelle ISO 8601 UTC terminée par `Z` |
| Coordonnées | Latitude de -90 à 90, longitude de -180 à 180 |
| Polluants | Valeurs finies, positives ou nulles, PM10 ≥ PM2,5 |
| Température | Valeur finie, au moins -273,15 °C |
| Humidité | Valeur finie entre 0 et 100 % |
| Statut | `active` |

`clean_events` filtre les lignes invalides. Les mesures de pollution très élevées restent valides afin de permettre leur classification dans KAN-13. La vue `validation` affiche les motifs de rejet et les métadonnées Kafka pour le diagnostic.

## KAN-12 — Métriques

`air_quality_metrics` calcule pour chaque capteur et chaque fenêtre d'une minute basée sur `event_time` le nombre de mesures valides, leur moyenne et leur maximum (PM2,5, PM10, NO2, O3, température et humidité). Les fenêtres peuvent recevoir des mesures tardives dans la limite du watermark de deux minutes. La vue `metrics` affiche les agrégats mis à jour à chaque micro-lot. Les paramètres `--window` et `--lateness` acceptent des durées Spark, par exemple `"5 minutes"`.

La vue `metrics` affiche les résultats dans le terminal à des fins de développement.

## KAN-13 — Détection des anomalies

`detect_anomalies` applique les règles métier aux mesures qui ont passé les contrôles de qualité. Les seuils pédagogiques suivants sont adaptés aux pics du simulateur.

| Polluant | Seuil (µg/m³) |
|---|---:|
| PM2,5 | 50 |
| PM10 | 75 |
| NO2 | 80 |
| O3 | 120 |

Une mesure est classée comme anomalie dès qu'au moins une concentration atteint ou dépasse son seuil. `is_anomaly` indique la classification et `anomaly_reasons` contient les noms de tous les polluants concernés. Une mesure normale contient une liste vide. Ces seuils servent à la démonstration sur des données simulées.

Les paramètres `--pm2-5-threshold`, `--pm10-threshold`, `--no2-threshold` et `--o3-threshold` permettent d'ajuster les seuils pour une nouvelle campagne. Choisir un nouveau checkpoint si l'on souhaite reclassifier les événements historiques.

## KAN-14 — Publication Kafka

La vue `publish` utilise le sink Kafka de Spark Structured Streaming. La colonne `topic` détermine la destination de chaque message.

- `processed_data` reçoit toutes les mesures valides, avec les informations d'anomalie.
- `anomalies` reçoit une copie de chaque mesure classée comme anomalie.

Les messages utilisent `sensor_id` comme clé Kafka et un objet JSON aplati comme valeur. Il contient les six mesures, les coordonnées, le statut, l'horodatage UTC `timestamp`, `is_anomaly`, `anomaly_reasons` et la provenance Kafka (`source_topic`, `source_partition`, `source_offset`, `kafka_timestamp`). L'identifiant `event_id`, par exemple `raw_data:0:20`, permet de reconnaître un même événement en cas de réémission.

La publication exploite `KAFKA_TOPIC_PROCESSED` et `KAFKA_TOPIC_ANOMALIES` dans `.env` ; les options `--processed-topic` et `--anomalies-topic` permettent de les remplacer. Les trois topics doivent être distincts. Le checkpoint `preuves/streaming/publish` conserve la progression de cette requête. Le sink Kafka offre une livraison au moins une fois : un consommateur peut dédupliquer les messages à partir de `event_id` ([documentation Spark](https://spark.apache.org/docs/3.5.8/structured-streaming-kafka-integration.html#writing-data-to-kafka)).

Après la publication, vérifier les offsets et lire un exemple dans chaque topic depuis le terminal hôte :

```bash
docker exec ta13-air-quality-kafka-1 /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server kafka:29092 --topic 'processed_data|anomalies'
docker exec ta13-air-quality-kafka-1 /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:29092 --topic processed_data --from-beginning --max-messages 1 --timeout-ms 10000
docker exec ta13-air-quality-kafka-1 /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:29092 --topic anomalies --from-beginning --max-messages 1 --timeout-ms 10000
```

Pour générer des pics à coup sûr, lancer le producteur avec `--count 3 --anomaly-rate 1 --interval 0`, puis relancer la vue `publish`.

Recette KAN-13/14 : les 20 événements de `raw_data` ont produit 20 messages dans `processed_data` et une anomalie dans `anomalies`. L'événement `raw_data:0:1` dépasse simultanément les seuils PM2,5, PM10 et NO2. La relecture des topics a confirmé les valeurs, clés et identifiants d'origine. Une deuxième exécution avec le même checkpoint a conservé les compteurs à 20 et 1. Les quatre tests automatisés ont réussi.

## KAN-15 — Stockage PostgreSQL

La vue `storage` relit `processed_data` en continu. Elle utilise les champs `is_anomaly` et `anomaly_reasons` déjà présents dans chaque événement. Le fichier `infrastructure/postgres/init/01_etl.sql` crée les tables au démarrage de la vue, y compris sur un volume PostgreSQL existant.

| Table | Contenu |
|---|---|
| `public.air_quality_measurements` | Toutes les mesures valides, horodatage UTC, coordonnées, six mesures, classification et provenance Kafka |
| `public.air_quality_anomalies` | Les anomalies avec leur identifiant, capteur, horodatage, concentrations et motifs |

Le schéma `air_quality_measurements` utilise les colonnes `sensor_id`, `timestamp`, `pm2_5`, `pm10`, `no2`, `o3`, `temperature`, `humidity` et `is_anomaly` attendues par le DAG Airflow et utilisables pour l'entraînement supervisé. Les index sur l'horodatage et le capteur facilitent les requêtes historiques.

La fonction `store_batch` écrit chaque micro-lot dans une transaction PostgreSQL. Les deux tables utilisent l'identifiant `event_id` comme clé primaire et les insertions utilisent `ON CONFLICT DO UPDATE`. En cas de réexécution, une mesure conserve un seul enregistrement par événement source et la table des anomalies est synchronisée avec sa classification. En cas d'échec SQL, la transaction est annulée et Spark ne confirme pas le micro-lot. Le checkpoint `preuves/streaming/storage` suit la progression du consommateur de stockage.

La connexion utilise `POSTGRES_DB`, `POSTGRES_USER`, `POSTGRES_PASSWORD`, `POSTGRES_HOST` (par défaut `localhost`) et `POSTGRES_PORT` dans `.env`. Si le port Windows 5432 est occupé, définir `POSTGRES_PORT=5433` dans le fichier local et recréer le service via `docker compose up -d --wait postgres`. Depuis le réseau Compose, utiliser `POSTGRES_HOST=postgres` et `POSTGRES_PORT=5432`.

Requêtes de contrôle :

```sql
SELECT COUNT(*) AS mesures FROM air_quality_measurements;
SELECT COUNT(*) AS anomalies FROM air_quality_anomalies;
SELECT sensor_id, timestamp, pm2_5, pm10, no2, o3, temperature, humidity, is_anomaly
FROM air_quality_measurements ORDER BY timestamp DESC LIMIT 10;
```

## KAN-16 — Validation de bout en bout

Pour enrichir la base avec des mesures reproductibles, publier un lot après avoir préparé les topics :

```bash
python -m dataops.iot.producer --count 1000 --sensors 5 --interval 0 --seed 42 --anomaly-rate 0.1 --verify
```

Pour contrôler également le rejet d'une mesure invalide, envoyer sur la pile locale de recette un événement incomplet avec une concentration négative :

```bash
printf 'CAP_999:{"sensor_id":"CAP_999","measurements":{"pm2_5":-1}}\n' | docker exec -i ta13-air-quality-kafka-1 /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server kafka:29092 --topic raw_data --property parse.key=true --property key.separator=:
```

Exécuter les vues `publish` et `storage` avec `--once` (ou la recette Docker ci-dessus), puis lancer le contrôle depuis l'environnement Python 3.11 hôte :

```bash
python -m scripts.validate_etl
```

Le contrôle compare les messages valides du simulateur, leurs classifications selon les seuils par défaut, leurs clés et valeurs dans les deux topics de sortie et les lignes des deux tables PostgreSQL. Il affiche les compteurs, le nombre de doublons Kafka et le temps de vérification. Effectuer la vérification sur une pile locale de recette sans producteurs ou traitements concurrents, avec l'historique des topics conservé et un jeu de seuils constant.

La réexécution de la vue `storage` avec un nouveau `--checkpoint-dir preuves/streaming/storage-replay` relit tous les messages traités. Relancer `python -m scripts.validate_etl` pour vérifier que le nombre de lignes PostgreSQL reste identique. Les fichiers locaux de preuves et checkpoints sont ignorés par Git.

### Résultats techniques mesurés le 19 décembre 2026

La recette locale comprenait les 20 mesures du premier test, un lot de 1 000 mesures simulées (graine 42, cinq capteurs) et un événement volontairement invalide.

| Indicateur | Résultat |
|---|---:|
| Messages Kafka bruts | 1 021 |
| Messages rejetés à la validation | 1 |
| Messages dans `processed_data` | 1 020 |
| Messages dans `anomalies` | 91 |
| Mesures normales | 929 |
| Lignes `air_quality_measurements` | 1 020 |
| Lignes `air_quality_anomalies` | 91 |
| Doublons Kafka constatés | 0 |
| Lignes supplémentaires après relecture SQL complète | 0 |
| Agrégats de la nouvelle fenêtre | 5 capteurs × 200 mesures |
| Tests automatisés | 4/4 réussis |

| Mesure de performance | Résultat |
|---|---:|
| Publication du lot de 1 000 messages | 4,350 s (229,89 messages/s) |
| Latence moyenne d'accusé Kafka | 4,140 ms |
| Latence d'accusé au 95e percentile | 4,984 ms |
| Micro-lot de stockage PostgreSQL de 1 020 mesures | 3,918 s (260,34 mesures/s) |
| Relecture et réécriture idempotente du même micro-lot | 3,701 s |
| Vérification des trois topics et des deux tables | 13,560 s |

La première exécution de la publication Spark a pris 76,712 s, comprenant le téléchargement des dépendances Maven et le démarrage de la JVM. La durée du micro-lot SQL est mesurée séparément, jusqu'à la validation de sa transaction. Les vérifications ont confirmé les identifiants, les valeurs des capteurs et les motifs d'anomalie entre Kafka et PostgreSQL. Le jeu de données reste local et peut être régénéré avec la commande du simulateur sur chaque poste de l'équipe.

## Tests des transformations

```powershell
python -m unittest discover -s tests -p test_streaming.py -v
```

Les tests contrôlent notamment le rejet des données invalides, la conservation des pics, la séparation par capteur et par fenêtre, le calcul exact des moyennes et maxima, les seuils d'anomalie et la distribution des messages vers les deux topics Kafka.
