"""Contrôles d'intégration locaux. Aucun déclenchement de DAG ni changement de modèle."""

import argparse
import base64
from datetime import datetime, timedelta
import json
import math
import os
from pathlib import Path
import sys
from urllib.error import HTTPError, URLError
from urllib.request import HTTPRedirectHandler, ProxyHandler, Request, build_opener

from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parents[1]
DAGS = {"air_quality_daily_pipeline", "air_quality_historical_backfill",
        "air_quality_alert_failure_test", "catalog_metadata_pipeline", "ml_lifecycle"}


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):
        return None


def fetch(port, path, *, auth=None, payload=None):
    url = f"http://127.0.0.1:{int(port)}{path}"
    req = Request(url, data=payload, headers={"Content-Type": "application/json"})
    if auth:
        token = base64.b64encode(":".join(auth).encode()).decode()
        req.add_header("Authorization", "Basic " + token)
    with build_opener(ProxyHandler({}), NoRedirect()).open(req, timeout=8) as resp:
        return resp.read()


class CheckError(Exception):
    """Diagnostic sans données de connexion."""


def require(ok, message):
    if not ok:
        raise CheckError(message)


def check_catalog():
    from dataops.catalog.lineage_builder import LINEAGE_PIPELINE_EDGES
    from dataops.catalog.metadata_collector import build_engine, list_tables, compute_quality_metrics
    from sqlalchemy import text

    engine = build_engine()
    try:
        tables = list_tables(engine)
        with engine.connect() as db:
            links = db.execute(text("SELECT source_dataset, target_dataset, transformation "
                                    "FROM catalog.lineage")).all()
            require(set(LINEAGE_PIPELINE_EDGES).issubset(set(links)), "traçabilité incomplète")
            for schema, table in tables:
                live = compute_quality_metrics(engine, schema, table)
                row = db.execute(text("""
                    SELECT total_rows, missing_values, duplicate_rows, completeness, freshness
                    FROM catalog.quality_metrics q JOIN catalog.datasets d ON d.id=q.dataset_id
                    WHERE d.dataset_name=:name ORDER BY q.measured_at DESC, q.id DESC LIMIT 1
                """), {"name": table}).mappings().first()
                require(row and dict(row) == live, f"métriques absentes ou périmées pour {table}")
        return f"{len(tables)} jeux de données et {len(LINEAGE_PIPELINE_EDGES)} relations"
    finally:
        engine.dispose()


def check_airflow():
    port = os.getenv("AIRFLOW_WEB_PORT", "8080")
    health = json.loads(fetch(port, "/health"))
    require(all(health[k]["status"] == "healthy" for k in ("metadatabase", "scheduler")),
            "métabase ou scheduler indisponible")
    auth = (os.getenv("AIRFLOW_ADMIN_USER", "admin"), os.environ["AIRFLOW_ADMIN_PASSWORD"])
    dags = json.loads(fetch(port, "/api/v1/dags?limit=100", auth=auth))
    active = {d["dag_id"] for d in dags["dags"] if d.get("is_active")}
    require(DAGS <= active, "DAG absents " + ", ".join(sorted(DAGS - active)))
    errors = json.loads(fetch(port, "/api/v1/importErrors", auth=auth))
    require(errors["total_entries"] == 0, "erreurs d'import dans Airflow")
    return "scheduler, métabase et cinq DAG importés"


def champion():
    port = os.getenv("MLFLOW_PORT", "5000")
    require(fetch(port, "/health").strip().lower() == b"ok", "réponse MLflow inattendue")
    result = json.loads(fetch(port, "/api/2.0/mlflow/registered-models/alias?"
                              "name=air_quality_pm25_forecaster&alias=champion"))
    v = result["model_version"]
    tags = {t["key"]: t["value"] for t in v.get("tags", [])}
    version = v.get("version")
    valid = (type(version) is int and version > 0) or (
        isinstance(version, str) and version.isascii() and version.isdecimal() and int(version) > 0
    )
    require(v.get("name") == "air_quality_pm25_forecaster" and v.get("status") == "READY"
            and isinstance(v.get("run_id"), str) and v["run_id"].strip() and valid, "version MLflow non prête ou incomplète")
    require(tags.get("statut") == "champion", "alias sans validation KAN-28")
    return v, tags


def check_mlflow():
    v, tags = champion()
    scope = {
        "ml/test_train.py / simulation": "essai synthétique hors OpenAQ",
        "OpenAQ / préparation locale KAN-25": "source déclarée OpenAQ, KAN-25",
    }.get(tags.get("source_kan37"), "provenance des données à contrôler séparément")
    return f"champion PM2.5 version {v['version']} ({scope})"


def check_api():
    port = os.getenv("API_PORT", "8000")
    require(json.loads(fetch(port, "/health"))["statut"] == "ok", "API indisponible")
    require(json.loads(fetch(port, "/ready?tache=regression"))["pret"] is True, "régression indisponible")
    request = (ROOT / "mlops/api/exemples/requete.json").read_bytes()
    result = json.loads(fetch(port, "/predict/pm25", payload=request))
    value = result["pm25_prevu"]
    require(type(value) in (float, int) and math.isfinite(value), "prédiction non finie ou invalide")
    require(result["model_name"] == "air_quality_pm25_forecaster", "nom du modèle PM2.5 inattendu")
    example = json.loads(request)
    end = max(datetime.fromisoformat(x["datetime"]) for x in example["mesures"])
    require(result["station"] == example["station"]
            and datetime.fromisoformat(result["derniere_mesure"]) == end
            and datetime.fromisoformat(result["heure_prevue"]) == end + timedelta(hours=1),
            "station ou horizon H+1 incohérent")
    loaded = json.loads(fetch(port, "/model"))["regression"]
    v, _ = champion()
    require(loaded.get("disponible") is True and not loaded.get("erreur")
            and loaded["model_name"] == v["name"]
            and type(loaded.get("model_version")) is int and type(result.get("model_version")) is int
            and loaded["model_version"] == result["model_version"] == int(v["version"])
            and loaded.get("run_id") == v["run_id"], "l'API ne sert pas le même champion MLflow")
    return (f"PM2.5 version {result['model_version']}, même entraînement, "
            f"prévision H+1 de l'exemple {value:.2f} µg/m³")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--env-file", type=Path, help="Configuration du poste, hors Git")
    args = parser.parse_args()
    if args.env_file and not args.env_file.is_file():
        parser.error("Fichier de configuration introuvable.")
    load_dotenv(args.env_file or ROOT / ".env")
    load_dotenv(ROOT / "mlops/.env")
    from dataops.iot.topics import ensure_topics

    def etl():
        from scripts.validate_etl import main as verify
        verify()
        return "contenu Kafka comparé à PostgreSQL"

    def kafka():
        status = ensure_topics(check_only=True)
        require(status["ok"], "topics indisponibles")
        return ", ".join(status["topics"])

    checks = [
        ("Kafka", kafka),
        ("ETL", etl), ("Catalogue", check_catalog), ("Airflow", check_airflow),
        ("MLflow", check_mlflow), ("API", check_api),
    ]
    failed = 0
    for name, check in checks:
        try:
            result = check()
            require(result, "résultat négatif")
            print(f"[OK] {name} — {result}", flush=True)
        except Exception as exc:
            # Aucun message brut de pilote, URL de connexion ou secret dans le bilan.
            reason = type(exc).__name__
            if isinstance(exc, CheckError):
                reason = str(exc)
            elif isinstance(exc, HTTPError):
                reason = f"HTTP {exc.code}"
            elif isinstance(exc, (ConnectionError, URLError)):
                reason = "service local inaccessible"
            print(f"[À vérifier] {name} — {reason}", flush=True)
            failed += 1
    print(f"{len(checks) - failed}/{len(checks)} contrôles réussis. "
          "L'exécution des DAG et les écrans se vérifient séparément.")
    return int(bool(failed))


if __name__ == "__main__":
    sys.exit(main())
