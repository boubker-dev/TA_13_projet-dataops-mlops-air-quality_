# Phase 1 · Installation et recette TA13

Depuis la racine du dépôt, utiliser la branche `feature/boubker-infrastructure` ou une révision qui la contient. Le [tableau de suivi](../README.md#contribution-de-boubker) relie chaque ticket Jira à son code et indique les canaux Slack. Utiliser Python 3.11, Git et Docker Compose v2 ou ultérieur. Les exemples utilisent PowerShell. Le client se connecte en IPv4, car le port hôte est lié à 127.0.0.1.

## 1. Démarrer les services · KAN-2 et KAN-4

```powershell
git status --short --branch
git rev-parse HEAD
docker version
docker compose version
docker run --rm hello-world
if (-not (Test-Path -LiteralPath .env)) { Copy-Item -LiteralPath .env.example -Destination .env }
git check-ignore -v .env
```

Renseigner localement `POSTGRES_PASSWORD` dans le fichier ignoré avant la première initialisation. Conserver les paramètres associés aux volumes existants. Modifier ce fichier ne change pas le mot de passe d'une base déjà créée. Ne jamais partager ce fichier. Sur un poste déjà équipé, réutiliser le projet Compose correspondant au répertoire d'origine. Éviter deux piles sur les mêmes ports.

```powershell
docker compose config --quiet
docker compose up -d --wait
docker compose ps
docker compose logs --tail=20 kafka postgres
python -m venv .venv
$py = ".\.venv\Scripts\python.exe"
& $py -m pip install -r requirements-ingestion.txt
& $py -m pip check
& $py -m unittest discover -s tests -v
```

La validation de la configuration ne prouve pas la disponibilité des deux services. Attendre l'état sain puis tester les interfaces ci-dessous. Le réseau bridge sépare les noms internes des points d'accès du poste.

| Service | Hôte Windows | Même réseau Compose | Usage |
|---|---|---|---|
| Kafka KRaft | 127.0.0.1:9092 | kafka:29092 | Messages UTF-8, clé sensor_id |
| PostgreSQL | 127.0.0.1:5432 | postgres:5432 | Base air_quality par défaut |

Les secrets restent propres à chaque poste. Pour une application ETL, prévoir un rôle dédié avec uniquement les droits sur son schéma, distinct du compte d'initialisation. Les ports publiés sont locaux et ne désignent pas le portable depuis un autre PC.

## 2. Créer et contrôler les topics · KAN-5

```powershell
& $py -m dataops.iot.topics
& $py -m dataops.iot.topics --check-only
```

Le premier appel crée uniquement les topics manquants. Chaque topic créé a une partition et une réplique pour le courtier local. Le contrôle attend un leader et une réplique synchronisée. Il ne détruit et ne réinitialise rien. L'application ne publie que dans `raw_data`. Les sorties `processed_data` et `anomalies` sont réservées au traitement Spark. Un courtier unique ne permet pas la haute disponibilité.

## 3. Vérifier SQL · KAN-6

Depuis Windows, le test emploie un UUID neuf dans la table de diagnostic `ta13_diagnostics.kan6_persistence`. Il vérifie la base et le rôle attendus, le refus d'un mot de passe incorrect, puis l'insertion et la lecture. Une ligne de refus est donc attendue dans le journal. Aucun secret n'est inscrit dans le fichier de preuve.

```powershell
$run = "preuves/" + (Get-Date -Format "yyyyMMdd-HHmmss")
New-Item -ItemType Directory -Force $run | Out-Null
& $py scripts/postgres_host.py --record "$run/postgres.json"
```

Pour viser une configuration existante ailleurs, ajouter `--env-file "chemin/vers/.env"` à chaque appel du script. L'option complémentaire `python scripts/check_postgres.py --restart` teste le chemin réseau interne via le client psql de Compose. Elle redémarre seulement PostgreSQL et nécessite l'accès au moteur Docker.

## 4. Générer puis transmettre les données · KAN-7 et KAN-8

```powershell
& $py -m dataops.iot.simulator --count 3 --sensors 3 --interval 0 --seed 42
& $py -m dataops.iot.producer --count 1000 --sensors 3 --interval 0 --seed 42 --anomaly-rate 0.1 --verify --proof "$run/kafka.json"
```

Pour le flux continu, utiliser `python -m dataops.iot.producer --interval 1` dans l'environnement virtuel et interrompre par Ctrl+C. L'intervalle est une pause après chaque accusé. La graine reproduit les mesures, pas les horodatages. Le paramètre `--bootstrap` ou la variable d'environnement exportée `KAFKA_BOOTSTRAP_SERVERS` permet de changer le point de connexion.

Le producteur attend chaque accusé avec `acks=all` et active l'idempotence de la session. Il s'arrête avec un code d'erreur à la première livraison non confirmée. Un délai dépassé n'établit pas la perte du message. Le consommateur de contrôle n'enregistre aucun offset dans les groupes de l'ETL. Il vérifie les couples partition/offset, les clés, les empreintes SHA-256 et les champs du JSON.

## 5. Relecture après redémarrage · KAN-9

Sur la pile locale de test uniquement, attendre la fin du lot et l'absence de travaux concurrents. Redémarrer les deux services dans Docker Desktop ou exécuter les deux premières commandes ci-dessous. Conserver tous les volumes. Si les services ont déjà été redémarrés, passer directement aux contrôles.

```powershell
docker compose restart kafka postgres
docker compose up -d --wait
& $py -m dataops.iot.topics --check-only
& $py scripts/postgres_host.py --verify "$run/postgres.json"
& $py -m dataops.iot.producer --replay-check "$run/kafka.json"
```

La relecture SQL compare aussi l'heure de démarrage du serveur et l'heure d'insertion. Le contrôle Kafka ne republie rien. Pour tester un service indisponible sans interrompre le courtier, utiliser un port de boucle locale connu comme inoccupé. Par exemple, `python -m dataops.iot.producer --count 1 --bootstrap 127.0.0.1:1 --timeout 2` doit renvoyer le code 1 et une erreur de publication.

## 6. Contrat avec le consommateur Spark

Le sujet de la Pr. Yasmine Lamari (pages 1 à 3) sert de référence. Exemple synthétique valide, une ligne Kafka par objet JSON.

```json
{"sensor_id":"CAP_001","timestamp":"2026-12-16T16:34:46.582Z","location":{"lat":30.4,"lon":-9.6},"measurements":{"pm2_5":8.4,"pm10":28.47,"no2":12.25,"o3":86.94,"temperature":25.1,"humidity":48},"status":"active"}
```

Les polluants sont exprimés en µg/m³, la température en °C et l'humidité en %. Horodatage ISO 8601 UTC avec suffixe Z. Les pics synthétiques sont valides et ne portent aucune étiquette de vérité imposée. Abdelaaziz définit les règles métier en aval et contrôle les sorties Spark et PostgreSQL. Utiliser les métadonnées Kafka pour distinguer deux mesures de même capteur à la même milliseconde.

## 7. Reproduction et soutenance

Boubker réalise toute la recette sur son PC portable. Après publication, lancer `git fetch origin`, puis comparer `git rev-parse HEAD` avec `git rev-parse '@{upstream}'`. Vérifier que `git status --short --branch` ne signale aucun changement en attente. Depuis la même révision, répéter les tests et conserver les preuves de chaque lot séparément. Les volumes et le fichier `.env` restent locaux.

Pour une démonstration courte, présenter les services sains et les trois topics, générer trois événements, publier un lot, comparer les compteurs puis montrer la relecture. Les fichiers de preuves sont privés par défaut. Les métriques de la campagne et le rapport LaTeX figurent dans `docs/rapport/`. Ne pas inclure de mot de passe ni de contenu du fichier .env dans une capture.
