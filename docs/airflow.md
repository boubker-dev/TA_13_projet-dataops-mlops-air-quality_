# Orchestration Apache Airflow — Projet TA13 (Phase 2)

## 1. Objectif

Déployer Apache Airflow avec Docker Compose (KAN-17) et orchestrer le pipeline quotidien de contrôle qualité, d'entraînement, d'évaluation et de promotion conditionnelle du modèle de détection d'anomalies sur la qualité de l'air (KAN-18).

- **Responsable :** REBHI Abdennasser (`ABDENNASSER1996`)
- **Groupe :** TA13 — Master Intelligence Artificielle Embarquée (MIAE)
- **Encadrante :** Pr. Yasmine LAMARI
- **Branche :** `feature/abdennasser-airflow`

## 2. Services déployés (KAN-17)

Les services Airflow ont été intégrés dans `docker-compose.yml` sur le réseau partagé `air-quality-network` afin de communiquer directement avec le service `postgres` (base métier `air_quality`) :

| Service | Rôle | Port / Accès |
|---|---|---|
| `airflow-postgres` | Base de métadonnées Apache Airflow (`postgres:17-bookworm`) | Interne `airflow-postgres:5432` |
| `airflow-init` | Migration de la base (`airflow db migrate`) et création du compte Admin | Exécution unique |
| `airflow-webserver` | Interface Web Airflow (`apache/airflow:2.10.4-python3.11`) | `127.0.0.1:8080` |
| `airflow-scheduler` | Planification et exécution des DAGs (`LocalExecutor`) | Port interne `8974` (`/health`) |

La connexion vers la base métier PostgreSQL est injectée automatiquement via la variable d'environnement `AIRFLOW_CONN_AIR_QUALITY_POSTGRES`.

## 3. Commandes de déploiement et de vérification

```bash
docker compose config --quiet
docker compose up -d postgres airflow-postgres airflow-init airflow-webserver airflow-scheduler
docker compose ps -a
docker compose exec airflow-scheduler airflow jobs check --job-type SchedulerJob
docker compose exec airflow-scheduler airflow dags list
```

## 4. DAG quotidien : `air_quality_daily_pipeline` (KAN-18)

Fichier : `airflow/dags/air_quality_daily_dag.py` (`schedule="@daily"`, `catchup=False`, `max_active_runs=1`).

Séquence des tâches :
1. `check_postgres_connection` : valide la connexion à `postgres:5432/air_quality` et crée la table de suivi `airflow_pipeline_runs`.
2. `extract_daily_data` : extrait les mesures du jour depuis `air_quality_measurements` (avec jeu de validation de repli si la table ETL n'est pas encore alimentée).
3. `validate_data_quality` : vérifie l'absence de valeurs nulles et le respect des bornes physiques (`pm2_5`, `pm10`, `no2`, `o3`, `temperature`, `humidity`, seuil de complétude >= 95 %).
4. `train_anomaly_model` : entraîne le modèle de détection d'anomalies (prêt pour le raccordement MLflow prévu dans KAN-22).
5. `evaluate_model` : calcule `precision`, `recall` et `f1_score`.
6. `compare_with_production` : branchement conditionnel (`BranchPythonOperator`) comparant le F1 candidat au seuil de production.
7. `promote_model` ou `skip_promotion` : applique la décision de promotion.
8. `pipeline_summary` : persiste le bilan d'exécution dans PostgreSQL de manière idempotente (`ON CONFLICT (run_date) DO UPDATE`).

## 5. Capteurs (Sensors) Airflow et contrôle des dépendances (KAN-19)

Fichier : `airflow/plugins/air_quality_sensors.py` — intégré au début du DAG `air_quality_daily_pipeline`.

| Sensor (`task_id`) | Rôle | Paramètres de contrôle |
|---|---|---|
| `AirQualityDataAvailabilitySensor` (`wait_for_new_data`) | Vérifie l'arrivée de nouvelles mesures pour `{{ ds }}` dans `air_quality_measurements` | `poke_interval=30s`, `timeout=600s`, `mode="reschedule"` |
| `StreamingCompletionSensor` (`wait_for_streaming_completion`) | Attend la fin du traitement streaming/ETL (`COMPLETED` / `SUCCESS` / `DONE` dans `etl_streaming_status`) | `poke_interval=30s`, `timeout=600s`, `mode="reschedule"` |

- Le mode `reschedule` libère le slot d'exécution entre deux vérifications (`poke_interval=30s`).
- Le temps d'attente maximal est borné à **10 minutes (`timeout=600s`)** pour éviter tout blocage indéfini.
- La variable `AIRFLOW_STRICT_SENSORS=true` active le mode strict dès que les tables ETL de la Phase 1 sont alimentées en continu.
