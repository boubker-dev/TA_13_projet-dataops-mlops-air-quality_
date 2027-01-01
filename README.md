# Projet intégrateur DataOps & MLOps — Qualité de l’air

## 1. Présentation

**Sujet :** Plateforme de détection d’anomalies en temps réel pour la qualité de l’air

- **Master :** Intelligence Artificielle Embarquée (MIAE)
- **Module :** DataOps & MLOps
- **Groupe :** TA_13
- **Encadrante :** Pr. Yasmine LAMARI ([@ylamari-tech](https://github.com/ylamari-tech))
- **État :** phases 1 à 4 réalisées, validation globale en cours de revue (KAN-37)
- **Planning de référence :** [Jira TA13](https://ta13-dataops-mlops.atlassian.net/jira/software/projects/KAN/list) · objectif interne le 27 décembre 2026 · remise le 28 décembre à 23 h 59

Le projet vise à développer une plateforme de surveillance de la qualité de l’air capable de collecter des données de capteurs IoT en streaming, de les nettoyer et de les stocker, de détecter des anomalies, d’entraîner et de déployer des modèles d’intelligence artificielle, puis de visualiser les résultats.

## 2. Équipe et responsabilités

| Étudiant | GitHub | Responsabilité principale |
|---|---|---|
| Boubker | [boubker-dev](https://github.com/boubker-dev) | Infrastructure Docker, GitHub, simulation IoT, ingestion Kafka, intégration et préparation de la soutenance |
| Abdelaaziz | [azzi-abdelaaziz](https://github.com/azzi-abdelaaziz) | ETL Streaming, qualité des données, anomalies et PostgreSQL |
| Abdennasser | [ABDENNASSER1996](https://github.com/ABDENNASSER1996) | Orchestration Airflow, DAGs, sensors, backfill et alertes |
| Brahim | [brahimaskarne](https://github.com/brahimaskarne) | Machine Learning, MLflow et API FastAPI |
| Hamid | [hamid-gouaazri](https://github.com/hamid-gouaazri) | Data Catalog, tableaux de bord et coordination du rapport |

Tous les membres participent aux tests d’intégration, à la documentation de leurs contributions et à la démonstration finale.

### Contribution de Boubker

La branche `feature/boubker-infrastructure` regroupe les huit tickets ci-dessous. La [demande de fusion nº 1](https://github.com/boubker-dev/TA_13_projet-dataops-mlops-air-quality_/pull/1) permet de relire l’ensemble avant intégration. Les tickets Jira décrivent les critères de validation. Sur Slack, utilisez `#infrastructure` pour l’environnement local et `#dataops-etl` pour la lecture du flux par Spark.

| Ticket Jira | Travail de Boubker | Élément à contrôler |
|---|---|---|
| [KAN-1](https://ta13-dataops-mlops.atlassian.net/browse/KAN-1) | Dépôt partagé et accès des collaborateurs | [Équipe](#2-équipe-et-responsabilités) et historique Git |
| [KAN-2](https://ta13-dataops-mlops.atlassian.net/browse/KAN-2) | Environnement du PC portable et synchronisation avec GitHub | [Installation](#7-installation-et-démarrage) et [exclusions Git](.gitignore) |
| [KAN-4](https://ta13-dataops-mlops.atlassian.net/browse/KAN-4) | Kafka et PostgreSQL avec Docker Compose | [Configuration](docker-compose.yml) et [guide Docker](docs/infrastructure.md) |
| [KAN-5](https://ta13-dataops-mlops.atlassian.net/browse/KAN-5) | Création et contrôle des trois topics Kafka | [Gestion des topics](dataops/iot/topics.py) |
| [KAN-6](https://ta13-dataops-mlops.atlassian.net/browse/KAN-6) | Authentification et persistance de la ligne témoin SQL | [Test PostgreSQL](scripts/postgres_host.py) |
| [KAN-7](https://ta13-dataops-mlops.atlassian.net/browse/KAN-7) | Simulation de trois capteurs et de pics de pollution | [Simulateur JSON](dataops/iot/simulator.py) |
| [KAN-8](https://ta13-dataops-mlops.atlassian.net/browse/KAN-8) | Publication dans `raw_data` et relecture des événements | [Producteur et vérification](dataops/iot/producer.py) |
| [KAN-9](https://ta13-dataops-mlops.atlassian.net/browse/KAN-9) | Validation et rapport technique individuel | [Protocole](docs/ingestion.md), [tests](tests/) et [résultats](docs/rapport/resultats.tex) |

Pour la suite, [KAN-10](https://ta13-dataops-mlops.atlassian.net/browse/KAN-10) confie à Abdelaaziz la lecture de `raw_data` avec Spark. Le [contrat JSON](docs/ingestion.md#6-contrat-avec-le-consommateur-spark) précise les champs et les unités. Les sorties `processed_data` et `anomalies` relèvent du traitement en aval.

## 3. Architecture

```mermaid
flowchart TD
    A["Capteurs IoT simules"] --> B["Kafka : raw_data"]
    B --> C["ETL Streaming : Python / Spark"]
    C --> D["Kafka : processed_data"]
    C --> E["Kafka : anomalies"]
    C --> F["PostgreSQL"]
    F --> G["Entrainement et evaluation ML"]
    G --> H["MLflow Tracking et Registry"]
    H --> I["FastAPI"]
    F --> J["Tableaux de bord"]
    H -.-> J
    K["Apache Airflow"] -.-> G
    K -.-> F
    K -.-> J
    F -.-> L["Data Catalog"]
```

### Flux de données et cycle de vie ML

```text
Capteurs IoT simulés (Python)
            |
            v
Kafka : raw_data
            |
            v
ETL Streaming (Python / Spark)
   |        |                  |
   |        |                  +--> Kafka : anomalies
   |        +---------------------> Kafka : processed_data
   v
PostgreSQL : mesures, anomalies, historique
   |                           |
   v                           v
Entraînement et évaluation     Tableaux de bord
   |                           (qualité de l'air)
   v
MLflow Tracking et Registry
   |
   v
FastAPI : modèle en production
```

**Orchestration :** Apache Airflow pilote les traitements batch, les contrôles de qualité et le cycle de vie des modèles, sans remplacer le traitement streaming continu.

**Supervision :** les tableaux de bord présentent également les métriques ML (MLflow) et DataOps (Airflow et ETL).

**Catalogue de données :** documentation des sources, de la lignée et des indicateurs de qualité.

Kafka, PostgreSQL, Spark et Airflow sont définis dans `docker-compose.yml`. MLflow et l'API sont dans `mlops/docker-compose.yml`.

## 4. Phases de réalisation et calendrier de décembre 2026

Les cinq étudiants avancent en parallèle. Les échéances par ticket sont suivies dans Jira et les échanges techniques dans Slack.

### Travaux prévus par phase

| Phase du sujet | Travaux prévus |
|---|---|
| 1 — Ingestion et ETL Streaming | Simuler les capteurs ; créer les topics `raw_data`, `processed_data`, `anomalies` ; nettoyer et valider les mesures ; calculer les métriques et détecter les anomalies ; stocker les données dans PostgreSQL (streaming et batch quotidien). |
| 2 — Orchestration Airflow | DAG quotidien, sensors de disponibilité et de fin de traitement attendu, backfill, alertes e-mail ou Slack et déploiement conditionnel du modèle. |
| 3 — Cycle de vie ML | Expérimenter plusieurs modèles, suivre paramètres/métriques/artefacts avec MLflow Tracking, gérer les versions et les promotions du modèle avec MLflow Registry (Staging → Production, selon le sujet), intégrer MLflow à Airflow via un opérateur personnalisé, exposer le modèle de production avec FastAPI. |
| 4 — Data Catalog et visualisation | Tableaux de bord de qualité de l’air, performance/dérive ML et métriques DataOps. Catalogue optionnel : sources, lignée, complétude et fraîcheur des données. |

### Jalons Jira

| Lot | Tickets | Décembre 2026 |
|---|---|---|
| Infrastructure et ingestion | KAN-4 à 9 | 16 au 18 |
| Traitements Spark | KAN-10 à 16 | 16 au 21 |
| Airflow | KAN-17 à 23 | 15 au 25 |
| MLflow et API | KAN-24 à 30 | 16 au 25 |
| Catalogue et visualisation | KAN-31 à 36 | 16 au 26 |
| Intégration et livrables | KAN-37 à 40 | 16 au 27 |

Le DAG quotidien suivra la séquence : extraction des données → validation de leur qualité → entraînement → évaluation → comparaison avec le modèle en production → déploiement uniquement si le nouveau modèle est meilleur.

L'équipe a retenu Spark Structured Streaming pour l'ETL et prévu un catalogue simplifié dans KAN-31 et KAN-32. Chaque membre documente sa contribution et participe à la soutenance de 20 minutes.

## 5. Données et modélisation

Le flux temps réel est généré par des capteurs IoT simulés, selon le schéma proposé dans le sujet : `sensor_id`, `timestamp`, `location` (`lat`, `lon`), `measurements` (`pm2_5`, `pm10`, `no2`, `o3`, `temperature`, `humidity`) et `status`.

Les modèles sont entraînés sur des mesures réelles d'OpenAQ (Marrakech, Benguérir, Melilla). La prévision des PM2.5 à une heure est en service. La détection d'une anomalie à une heure a été évaluée, puis refusée, car son gain est insuffisant.

## 6. Technologies

- **DataOps :** Python, Apache Kafka, Spark Structured Streaming avec Python pour l’ETL, PostgreSQL, Apache Airflow.
- **MLOps :** Scikit-learn, MLflow, FastAPI ; XGBoost selon les expérimentations.
- **Infrastructure :** Docker, Docker Compose, Git, GitHub.
- **Visualisation :** Streamlit et Plotly.
- **Documentation :** Markdown, LaTeX (Overleaf), Jira, Slack et GitHub Pull Requests.

## 7. Installation et démarrage

### Prérequis de développement

Git, Python 3.11, Docker avec Docker Compose ; sous Windows, WSL2 et Docker Desktop. VS Code est recommandé.

### Cloner le dépôt

```bash
git clone https://github.com/boubker-dev/TA_13_projet-dataops-mlops-air-quality_.git
cd TA_13_projet-dataops-mlops-air-quality_
```

### Installation rapide de la phase 1

Si le projet fonctionne déjà sur cette machine, ne pas recréer le fichier .env ni lancer une deuxième pile.

~~~powershell
if (-not (Test-Path .env)) { Copy-Item .env.example .env }
~~~

Renseigner `POSTGRES_PASSWORD`, `AIRFLOW_DB_PASSWORD` et `AIRFLOW_ADMIN_PASSWORD` en privé dans `.env` avant le premier démarrage. Une fois le fichier prêt, exécuter les commandes suivantes.

~~~powershell
docker compose config --quiet
docker compose up -d --wait kafka postgres
docker compose ps
python -m venv .venv
$py = ".\.venv\Scripts\python.exe"
& $py -m pip install -r requirements-ingestion.txt
& $py -m unittest discover -s tests -v
& $py -m dataops.iot.topics
& $py -m dataops.iot.producer --count 30 --interval 0 --seed 42 --verify
~~~

Le [guide de reproduction](docs/ingestion.md) détaille la connexion, la simulation continue, les tests de persistance et les paramètres Spark. Lire aussi la [configuration Docker](docs/infrastructure.md) et le [rapport LaTeX individuel](docs/rapport/main.tex).

### Plateforme complète

1. MLflow et l'API : copier `mlops/.env.example` vers `mlops/.env`, le remplir, puis `docker compose -f mlops/docker-compose.yml up -d --build`. Le modèle s'entraîne avec les scripts de `ml/` ([guide](mlops/validation/README_KAN30.md)).
2. Airflow avec les bibliothèques ML : `docker compose -f docker-compose.yml -f mlops/airflow/docker-compose.airflow-ml.yml up -d --build`.
3. Spark : suivre [docs/streaming.md](docs/streaming.md).
4. Tableaux de bord, dans un environnement séparé : `python -m pip install -r requirements-dashboard.txt`, puis `streamlit run dashboard/air_quality_app.py`. Les autres écrans sont `dashboard/ml_performance_app.py`, `dashboard/dataops_app.py` et `dashboard/catalog/app.py`.

| Service | Adresse locale |
|---|---|
| Airflow | http://127.0.0.1:8080 |
| MLflow | http://127.0.0.1:5000 |
| API (documentation) | http://127.0.0.1:8000/docs |
| Streamlit | http://127.0.0.1:8501 |

## 8. État d’avancement au 31 décembre 2026

Une recette complète a réussi les six contrôles sur une seule machine Linux : flux Kafka, Spark et PostgreSQL avec reprise après arrêt, catalogue, cinq DAG Airflow, modèle MLflow et API. Détails et limites : [recette complète](docs/kan37_recette_complete.md) et [recette du portable](docs/kan37.md).

Restent à faire : la revue par les cinq membres et la vérification d'un courriel d'alerte réel.

## 9. Livrables attendus

- **Code et infrastructure :** repository GitHub, DAGs Airflow complets, scripts Spark/MLflow, Docker Compose, documentation d’installation et suivi de la communication.
- **Rapport technique LaTeX :** page de garde, table des matières, liste des figures, texte justifié, architecture détaillée, justification des choix, métriques réelles de performance (latence, précision, etc.) et pistes d’amélioration. Les captures d’écran utiles seront conservées séparément pour le rapport technique.
- **Présentation :** soutenance de 20 minutes et démonstration en direct ou vidéo, accompagnées du rapport détaillé.

## 10. Références

- Sujet de la Pr. Yasmine LAMARI : Projet Intégrateur Master DataOps/MLOps.
- [OpenAQ](https://openaq.org/) — [exemple de station mentionné dans le sujet](https://explore.openaq.org/locations/3847229).
- [Apache Airflow avec Docker](https://airflow.apache.org/docs/apache-airflow/stable/howto/docker-compose/index.html).
- [MLflow — tutoriels](https://mlflow.org/docs/latest/tutorials-and-examples/index.html).
- [Apache Spark Structured Streaming](https://spark.apache.org/docs/latest/structured-streaming-programming-guide.html).
