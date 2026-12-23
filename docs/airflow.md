# Orchestration Apache Airflow — Projet TA13 (Phase 2)

## 1. Objectif

Déployer Apache Airflow avec Docker Compose (KAN-17) et orchestrer le pipeline quotidien de contrôle qualité, d'entraînement, d'évaluation, de suivi MLflow et de promotion conditionnelle du modèle de détection d'anomalies sur la qualité de l'air (KAN-18 à KAN-23).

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
2. `wait_for_new_data` & `wait_for_streaming_completion` : capteurs Airflow (KAN-19).
3. `extract_daily_data` : extrait les mesures du jour depuis la table officielle `public.air_quality_measurements` (schéma ETL Phase 1 `01_etl.sql` / KAN-15).
4. `validate_data_quality` : vérifie l'absence de valeurs nulles et le respect des bornes physiques (`pm2_5`, `pm10`, `no2`, `o3`, `temperature`, `humidity`, seuil de complétude >= 95 %).
5. `train_anomaly_model` : entraîne le modèle de détection d'anomalies (seuils adaptatifs Z-score).
6. `evaluate_model` : calcule `precision`, `recall` et `f1_score`.
7. `log_to_mlflow_registry` : journalise les paramètres/métriques et gère le Model Registry via `MLflowRegistryOperator` (KAN-22).
8. `compare_with_production` : branchement conditionnel (`BranchPythonOperator`) comparant le F1 candidat au seuil de production.
9. `promote_model` ou `skip_promotion` : applique la décision de promotion.
10. `pipeline_summary` : persiste le bilan d'exécution dans PostgreSQL de manière idempotente (`ON CONFLICT (run_date) DO UPDATE`).

- **Exécutions validées dans `airflow_pipeline_runs` :**
  - `2026-12-18` : `40` mesures, qualité `PASSED`, `F1=1.0`, `promoted=true`.
  - `2026-12-19` : `40` mesures, qualité `PASSED`, `F1=1.0`, `promoted=true`.
  - `2026-12-20` : `25` mesures réelles (`public.air_quality_measurements`), qualité `PASSED`, `F1=1.0`, `promoted=true`.
  - `2026-12-22` : `25` mesures réelles (`public.air_quality_measurements`), qualité `PASSED`, `F1=1.0`, `promoted=true`.

## 5. Capteurs (Sensors) Airflow et contrôle des dépendances (KAN-19)

Fichier : `airflow/plugins/air_quality_sensors.py` — intégré au début du DAG `air_quality_daily_pipeline`.

| Sensor (`task_id`) | Rôle | Paramètres de contrôle |
|---|---|---|
| `AirQualityDataAvailabilitySensor` (`wait_for_new_data`) | Vérifie l'arrivée de nouvelles mesures pour `{{ ds }}` dans `public.air_quality_measurements` | `poke_interval=30s`, `timeout=600s`, `mode="reschedule"` |
| `StreamingCompletionSensor` (`wait_for_streaming_completion`) | Attend la fin du traitement streaming/ETL (`COMPLETED` / `SUCCESS` / `DONE` dans `etl_streaming_status`) | `poke_interval=30s`, `timeout=600s`, `mode="reschedule"` |

- Le mode `reschedule` libère le slot d'exécution entre deux vérifications (`poke_interval=30s`).
- Le temps d'attente maximal est borné à **10 minutes (`timeout=600s`)** pour éviter tout blocage indéfini.
- La variable `AIRFLOW_STRICT_SENSORS=true` active le mode strict dès que les tables de statut ETL de la Phase 1 sont alimentées en continu.

## 6. Backfill historique idempotent (KAN-20)

Fichier : `airflow/dags/air_quality_backfill_dag.py` (`dag_id="air_quality_historical_backfill"`).

- Crée la table `air_quality_daily_summary` avec clé primaire composite `(period_date, sensor_id)`.
- Utilise `INSERT ... ON CONFLICT (period_date, sensor_id) DO UPDATE` pour garantir l'idempotence totale.
- **Tests de validation (18 et 20 déc. 2026) :** Rejeu exécuté **deux fois** consécutives via `airflow dags test` :
  - `2026-12-10` : `5` lignes, `5` capteurs distincts (`0` doublon).
  - `2026-12-11` : `5` lignes, `5` capteurs distincts (`0` doublon).
  - `2026-12-20` (sur mesures réelles `public.air_quality_measurements`) : `5` lignes, `5` capteurs distincts (`0` doublon).

## 7. Alertes en cas d'échec — Slack et E-mail (KAN-21)

Fichiers : `airflow/plugins/air_quality_alerts.py` et `airflow/dags/air_quality_alert_test_dag.py`.

- Callback `notify_task_failure` attaché à `on_failure_callback` sur tous les DAGs du projet.
- Envoie une notification Slack réelle vers `#alertes-airflow` via un Incoming Webhook (`SLACK_WEBHOOK_URL`, stocké uniquement dans `.env` ignoré par Git) et un e-mail SMTP (`ALERT_EMAIL_TO`).
- Journalise chaque alerte dans PostgreSQL (`airflow_alert_logs`) pour audit et traçabilité.
- **Validation en conditions réelles (21 déc. 2026) :**
  - Application Slack `TA13 Airflow Alerts` connectée par Incoming Webhook au canal `#alertes-airflow`.
  - Exécution de `airflow dags test air_quality_alert_failure_test 2026-12-21` : échec volontaire déclenché, alerte Slack délivrée en temps réel (`HTTP 200`, statut `SENT` dans `airflow_alert_logs`) et trace e-mail enregistrée.
  - Preuve visuelle archivée dans `preuves/airflow/kan21_slack_alert_20261221.png`.

## 8. Opérateur personnalisé MLflow (KAN-22)

Fichier : `airflow/plugins/mlflow_operator.py` (`MLflowRegistryOperator`), intégré dans `air_quality_daily_pipeline` (`task_id="log_to_mlflow_registry"`).

- Configurable via `MLFLOW_TRACKING_URI` (par défaut `http://mlflow:5000`), `experiment_name` et `model_name`.
- Interagit avec l'API REST MLflow pour créer/récupérer l'expérience, journaliser les paramètres/métriques (`runs/log-batch`) et enregistrer/promouvoir le modèle dans le Model Registry (`air_quality_anomaly_detector`, `Staging -> Production`).
- Gère proprement l'indisponibilité temporaire du serveur MLflow (mode pré-intégration/dégradé tracé dans les logs en attendant le déploiement du service MLflow par Brahim).
- **Validation bout-en-bout (22 déc. 2026) :** `airflow dags test air_quality_daily_pipeline 2026-12-22` exécuté en `SUCCESS` sur `25` mesures réelles (`public.air_quality_measurements`, qualité `PASSED`, `F1=1.0`, persistance dans `airflow_pipeline_runs`). Coordination ouverte avec `@Brahim` sur `#mlops`.

## 9. Validation globale et bilan Phase 2 (KAN-23)

| Ticket | Livrable / Fichier | Statut de validation (18–23 déc. 2026) |
|---|---|---|
| KAN-17 | `docker-compose.yml`, `.env.example`, `docs/airflow.md` | **Terminé** — Airflow 2.10.4 + PostgreSQL `healthy`, `SchedulerJob` actif |
| KAN-18 | `airflow/dags/air_quality_daily_dag.py`, `tests/test_airflow_dag.py` | **Terminé** — exécutions `SUCCESS` (18, 19, 20, 22 déc.) persistées dans `airflow_pipeline_runs` |
| KAN-19 | `airflow/plugins/air_quality_sensors.py`, `tests/test_airflow_sensors.py` | **Terminé** — 2 sensors `reschedule` (`timeout=600s`) validés sur `public.air_quality_measurements` |
| KAN-20 | `airflow/dags/air_quality_backfill_dag.py` | **Terminé** — double rejeu idempotent (`10/12`, `11/12`, `20/12`), `0` doublon |
| KAN-21 | `airflow/plugins/air_quality_alerts.py`, `airflow/dags/air_quality_alert_test_dag.py` | **Terminé** — alerte réelle envoyée sur `#alertes-airflow` (`HTTP 200` / `SENT`) + log PostgreSQL |
| KAN-22 | `airflow/plugins/mlflow_operator.py` | **Terminé** — `MLflowRegistryOperator` intégré et validé le 22/12 (`F1=1.0`, mode pré-intégration) |
| KAN-23 | `docs/airflow.md`, `tests/test_airflow_phase2_complete.py` | **Terminé** — suite complète de tests unitaires validée et documentation Phase 2 finalisée |
