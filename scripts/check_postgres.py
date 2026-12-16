"""KAN-6 — vérifier PostgreSQL depuis le service Compose, sans client à installer.

Depuis la racine du dépôt, exécuter « python scripts/check_postgres.py ».
Ajouter --restart pour interrompre brièvement PostgreSQL et contrôler la
persistance. Chaque essai conserve une ligne UUID dans une table de diagnostic
distincte des mesures. Aucun secret ni journal brut ne figure dans le résultat.

Le client psql embarqué vise postgres:5432, sur l'adresse réseau du service.
Cela évite les règles locales « trust » qui peuvent autoriser le loopback.
Le contrôle négatif produit un échec d'authentification attendu dans les logs.
"""

import argparse
import json
import subprocess
import time
from datetime import datetime, timezone
from ipaddress import ip_address
from uuid import uuid4


COMPOSE = ["docker", "compose"]
PSQL = """export LC_ALL=C PGCONNECT_TIMEOUT=4
export PGPASSWORD="${POSTGRES_PASSWORD:?}"
exec psql -X -qAtw -v ON_ERROR_STOP=1 -h postgres -p 5432 \
    -U "${POSTGRES_USER:?}" -d "${POSTGRES_DB:?}"
"""
TABLE = "ta13_diagnostics.kan6_persistence"
IDENTITY = """
SELECT json_build_object(
    'database', current_database(),
    'role', current_user,
    'address', host(inet_server_addr()),
    'port', inet_server_port(),
    'started_at', pg_postmaster_start_time(),
    'connect', has_database_privilege(current_database(), 'CONNECT')
);
"""


class CheckError(Exception):
    """Erreur de validation dont le message peut être affiché."""


def run(args, sql="", timeout=15):
    """Garder stderr privé, notamment les avertissements liés au fichier .env."""
    try:
        return subprocess.run(
            COMPOSE + args, input=sql, text=True, capture_output=True,
            encoding="utf-8", errors="replace", timeout=timeout, check=False,
        )
    except FileNotFoundError:
        raise CheckError("Commande docker introuvable.") from None
    except subprocess.TimeoutExpired:
        raise CheckError("Délai de réponse Docker dépassé.") from None
    except OSError:
        raise CheckError("Impossible de lancer Docker Compose.") from None


def query(sql, *, negative=False):
    command = PSQL
    if negative:
        # Aucune valeur de .env ne transite par la ligne de commande hôte.
        command = command.replace('${POSTGRES_PASSWORD:?}', 'kan6-invalid-$$')
    result = run(["exec", "-T", "postgres", "sh", "-ec", command], sql)
    if negative:
        if result.returncode == 0:
            raise CheckError("Connexion acceptée malgré un mot de passe incorrect.")
        if "password authentication failed" not in result.stderr.lower():
            raise CheckError("Refus du mot de passe incorrect non démontré.")
        return None
    if result.returncode:
        raise CheckError("Échec de la connexion TCP ou de la requête SQL. Vérifier Compose et PostgreSQL.")
    return result.stdout.strip()


def identity():
    try:
        info = json.loads(query(IDENTITY))
    except ValueError:
        raise CheckError("Réponse PostgreSQL illisible.") from None
    if not isinstance(info, dict) or info.get("connect") is not True or not all(
        info.get(k) for k in ("database", "role", "started_at")
    ):
        raise CheckError("Base, rôle ou droit CONNECT non confirmé.")
    try:
        address = ip_address(str(info.get("address")))
    except ValueError:
        raise CheckError("Adresse TCP de PostgreSQL absente ou invalide.") from None
    # Rejeter aussi les adresses IPv4 représentées en IPv6 (::ffff:127.0.0.1).
    address = getattr(address, "ipv4_mapped", None) or address
    if address.is_loopback or address.is_unspecified or info.get("port") != 5432:
        raise CheckError("Connexion TCP vers postgres:5432 hors loopback non confirmée.")
    return info


def restart_and_wait(before):
    if run(["restart", "postgres"], timeout=60).returncode:
        raise CheckError("Redémarrage du service postgres impossible.")
    deadline = time.monotonic() + 60
    while time.monotonic() < deadline:
        time.sleep(2)
        try:
            after = identity()
        except CheckError:
            continue
        if any(before[k] != after[k] for k in ("database", "role")):
            raise CheckError("Base ou rôle différent après redémarrage.")
        if before["started_at"] != after["started_at"]:
            return after["started_at"]
    raise CheckError("Nouvelle instance PostgreSQL non confirmée dans le délai prévu.")


def check(*, restart=False):
    token = str(uuid4())
    read = f"SELECT probe_id FROM {TABLE} WHERE probe_id = '{token}'::uuid;"
    result = {
        "ticket": "KAN-6", "ok": False, "restart_requested": restart,
        "timestamp_utc": datetime.now(timezone.utc).isoformat(),
        "persistence_verified": None, "table": TABLE, "marker": token,
        "steps": [],
    }
    steps = result["steps"]
    step = "tcp_auth"
    try:
        before = identity()
        result["server"] = before
        steps.append(step)
        step = "invalid_password_rejected"
        query("SELECT 1;", negative=True)
        steps.append(step)
        step = "insert"
        inserted = query(f"""
            BEGIN;
            CREATE SCHEMA IF NOT EXISTS ta13_diagnostics;
            CREATE TABLE IF NOT EXISTS {TABLE} (
                probe_id uuid PRIMARY KEY,
                inserted_at timestamptz NOT NULL DEFAULT clock_timestamp()
            );
            INSERT INTO {TABLE} (probe_id) VALUES ('{token}'::uuid) RETURNING probe_id;
            COMMIT;
        """)
        if inserted != token:
            raise CheckError("L'insertion ne renvoie pas le marqueur prévu.")
        steps.append(step)
        step = "select"
        if query(read) != token:
            raise CheckError("Marqueur SQL absent avant redémarrage.")
        steps.append(step)
        if restart:
            step = "restart_postgres"
            result["restarted_at"] = restart_and_wait(before)
            steps.append(step)
            step = "select_after_restart"
            result["persistence_verified"] = query(read) == token
            if not result["persistence_verified"]:
                raise CheckError("Marqueur absent après redémarrage.")
            steps.append(step)
        result["ok"] = True
    except CheckError as exc:
        result.update(failed_step=step, error=str(exc))
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--restart", action="store_true",
                        help="Redémarrer uniquement PostgreSQL et relire le marqueur.")
    result = check(restart=parser.parse_args().restart)
    print(json.dumps(result, ensure_ascii=True, indent=2))
    return 0 if result["ok"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
