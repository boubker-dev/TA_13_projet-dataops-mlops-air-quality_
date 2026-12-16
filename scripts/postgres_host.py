"""KAN-6 depuis l'hôte, avec psycopg 3 et python-dotenv.

python scripts/postgres_host.py --env-file .env --record preuve.json
Après redémarrage de PostgreSQL, remplacer --record par --verify.
Le premier passage génère un seul refus d'authentification volontaire.
"""

import argparse
import json
from datetime import datetime, timezone
from pathlib import Path
from uuid import UUID, uuid4

import psycopg
from dotenv import dotenv_values


def utc(value=None):
    return (value or datetime.now(timezone.utc)).astimezone(timezone.utc).isoformat()


def require(ok, message):
    if not ok:
        raise RuntimeError(message)


def connect_options(path):
    env = dotenv_values(path, encoding="utf-8-sig", interpolate=False)
    require(all(env.get(k) for k in ("POSTGRES_DB", "POSTGRES_USER", "POSTGRES_PASSWORD")),
            "Base, utilisateur ou mot de passe manquant dans le fichier local.")
    port = int(env.get("POSTGRES_PORT", "5432"))
    require(1 <= port <= 65535, "Port incorrect.")
    return dict(host="127.0.0.1", hostaddr="127.0.0.1", port=port,
                dbname=env["POSTGRES_DB"], user=env["POSTGRES_USER"],
                password=env["POSTGRES_PASSWORD"], connect_timeout=5,
                sslmode="disable", options="-c statement_timeout=10000")


def reject_invalid(options):
    try:
        with psycopg.connect(**{**options, "password": str(uuid4())}):
            raise RuntimeError("Le mot de passe incorrect a été accepté.")
    except psycopg.OperationalError as exc:
        reason = str(exc).lower()
        require(exc.sqlstate == "28P01" or "password authentication failed" in reason
                or ("mot de passe" in reason and "échoué" in reason),
                "Motif du refus d'authentification non confirmé.")


def probe(options, path, verify):
    if verify:
        proof = json.loads(path.read_text(encoding="utf-8"))
        require(isinstance(proof, dict) and proof.get("ticket") == "KAN-6"
                and proof.get("port") == options["port"]
                and proof.get("invalid_password_rejected") is True
                and proof.get("insert_select") is True, "Preuve initiale invalide.")
        marker = UUID(proof["marker"])
        previous = datetime.fromisoformat(proof["started_at"])
    else:
        require(not path.exists(), "Choisir un nouveau fichier pour --record.")
        path.parent.mkdir(parents=True, exist_ok=True)
        marker = uuid4()

    with psycopg.connect(**options) as conn:
        db, role, version, started, tcp, allowed = conn.execute("""
            SELECT current_database(), current_user, current_setting('server_version'),
                   pg_postmaster_start_time(), inet_server_addr() IS NOT NULL,
                   has_database_privilege(current_database(), 'CONNECT')
        """).fetchone()
        require(db == options["dbname"] and role == options["user"] and tcp and allowed,
                "Identité du serveur ou droits non conformes.")
        if verify:
            require(started > previous, "Redémarrage PostgreSQL non confirmé.")
        else:
            reject_invalid(options)
            conn.execute("CREATE SCHEMA IF NOT EXISTS ta13_diagnostics")
            conn.execute("""
                CREATE TABLE IF NOT EXISTS ta13_diagnostics.kan6_persistence (
                    probe_id uuid PRIMARY KEY,
                    inserted_at timestamptz NOT NULL DEFAULT clock_timestamp()
                )
            """)
            conn.execute("INSERT INTO ta13_diagnostics.kan6_persistence (probe_id) VALUES (%s)",
                         (marker,))
            conn.commit()
        row = conn.execute(
            "SELECT inserted_at FROM ta13_diagnostics.kan6_persistence WHERE probe_id = %s",
            (marker,),
        ).fetchone()
        require(row is not None, "Marqueur absent.")
        if verify:
            require(utc(row[0]) == proof["inserted_at"], "Marqueur modifié.")
            proof.update(restarted_at=utc(started), verified_at=utc(),
                         persistence_verified=True)
        else:
            proof = dict(ticket="KAN-6", host="127.0.0.1", port=options["port"],
                         server_version=version, started_at=utc(started), recorded_at=utc(),
                         marker=str(marker), inserted_at=utc(row[0]), tcp_auth=True,
                         invalid_password_rejected=True, insert_select=True,
                         persistence_verified=None)
    path.write_text(json.dumps(proof, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--env-file", type=Path, default=Path(".env"))
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--record", type=Path)
    mode.add_argument("--verify", type=Path)
    args = parser.parse_args()
    try:
        probe(connect_options(args.env_file), args.record or args.verify, bool(args.verify))
    except RuntimeError as exc:
        print("KAN-6 —", exc)
        return 1
    except (psycopg.Error, OSError, KeyError, TypeError, ValueError):
        print("KAN-6 — échec de configuration, connexion, requête ou lecture de preuve.")
        return 1
    print("KAN-6 —", "Redémarrage et persistance confirmés." if args.verify else
          "Authentification, rejet, INSERT et SELECT validés. Persistance à vérifier.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
