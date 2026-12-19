# MLflow Tracking (KAN-24)

## Architecture
- mlflow-db : PostgreSQL 16, base "mlflow" dediee aux metadonnees MLflow (separee des donnees metier).
- mlflow : serveur MLflow (port 5000, accessible uniquement en local), artefacts dans le volume mlflow_artifacts.
- Reseau Docker : air-quality-network. Healthchecks sur les deux services.
- Depuis le reseau Docker (Airflow, API) : MLFLOW_TRACKING_URI=http://mlflow:5000

## Demarrage
    cd mlops
    copy .env.example .env
    docker compose up -d --build
    docker compose ps

Interface web : http://localhost:5000

## Validation
    pip install mlflow
    python test_mlflow.py

Le script cree l'experience test-kan24 avec un parametre, une metrique et un artefact.
Persistance verifiee : les runs restent apres docker compose down puis up.
