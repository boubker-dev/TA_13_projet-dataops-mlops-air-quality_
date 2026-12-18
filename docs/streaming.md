# ETL Streaming — KAN-10, KAN-11 et KAN-12

Le consommateur PySpark 3.5.8 lit `raw_data` à partir de Kafka et conserve les métadonnées `topic`, `partition` et `offset`. Le contrat JSON correspond à celui du producteur `dataops.iot`. Les mesures sont ensuite validées et agrégées à l'aide de Spark Structured Streaming.

## Démarrage

Prérequis : Python 3.11, Java 17, Docker Desktop (Kafka et PostgreSQL), et une connexion réseau pour télécharger le connecteur Kafka Spark au premier démarrage. Suivre d'abord [la recette d'ingestion](ingestion.md) pour démarrer Kafka et créer ses trois topics.

Depuis la racine du dépôt, dans l'environnement virtuel du projet :

```powershell
python -m pip install -r requirements-ingestion.txt -r requirements-streaming.txt
python -m dataops.iot.producer --count 20 --sensors 3 --interval 0 --seed 42
python -m dataops.streaming.consumer --view validation --once
python -m dataops.streaming.consumer --view metrics --once
```

Sans `--once`, la lecture continue avec un déclenchement toutes les 5 secondes. Utiliser un autre terminal pour lancer le producteur en continu. Ctrl+C arrête le consommateur.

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

Les résultats sont affichés dans le terminal à des fins de développement. Les sorties Kafka et PostgreSQL seront intégrées lors des tickets suivants.

## Tests des transformations

```powershell
python -m unittest discover -s tests -p test_streaming.py -v
```

Les tests contrôlent notamment le rejet des données invalides, la conservation des pics, la séparation par capteur et par fenêtre, et le calcul exact des moyennes et maxima.
