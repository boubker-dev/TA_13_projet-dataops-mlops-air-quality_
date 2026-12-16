# Projet intégrateur DataOps & MLOps — Qualité de l’air

## 1. Présentation

**Sujet :** Plateforme de détection d’anomalies en temps réel pour la qualité de l’air

- **Master :** Intelligence Artificielle Embarquée (MIAE)
- **Module :** DataOps & MLOps
- **Groupe :** TA_13
- **Encadrante :** Pr. Yasmine LAMARI ([@ylamari-tech](https://github.com/ylamari-tech))
- **État :** en cours de développement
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

## 3. Architecture cible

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
    F -.-> L["Data Catalog optionnel"]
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

**Supervision :** les tableaux de bord présenteront également les métriques ML (MLflow) et DataOps (Airflow et ETL).

**Catalogue de données (optionnel) :** documentation des sources, de la lignée et des indicateurs de qualité.

Kafka et PostgreSQL sont définis dans Docker Compose.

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

Les données initiales seront générées par des capteurs IoT simulés, selon le schéma proposé dans le sujet : `sensor_id`, `timestamp`, `location` (`lat`, `lon`), `measurements` (`pm2_5`, `pm10`, `no2`, `o3`, `temperature`, `humidity`) et `status`.

Le premier objectif ML retenu est la classification binaire Normal/Anomalie. La prédiction du niveau de pollution à H+1 et le clustering des capteurs sont d’autres pistes proposées dans le sujet. Les données réelles OpenAQ et les données européennes sont optionnelles.

## 6. Technologies prévues

- **DataOps :** Python, Apache Kafka, Spark Structured Streaming avec Python pour l’ETL, PostgreSQL, Apache Airflow.
- **MLOps :** Scikit-learn, MLflow, FastAPI ; XGBoost selon les expérimentations.
- **Infrastructure :** Docker, Docker Compose, Git, GitHub.
- **Visualisation :** Metabase (choix proposé par l’équipe).
- **Documentation :** Markdown, LaTeX (Overleaf), Jira, Slack et GitHub Pull Requests.

## 7. Installation et démarrage

### Prérequis de développement

Git, Python 3.11, Docker avec Docker Compose ; sous Windows, WSL2 et Docker Desktop. VS Code est recommandé.

### Cloner le dépôt

```bash
git clone https://github.com/boubker-dev/TA_13_projet-dataops-mlops-air-quality_.git
cd TA_13_projet-dataops-mlops-air-quality_
```

### Déployer Kafka et PostgreSQL sur le portable

Utiliser la branche de KAN-4 avant intégration. Sur une installation existante, conserver le fichier `.env` et les volumes du projet.

```powershell
git switch feature/kan-4-docker-compose
if (-not (Test-Path -LiteralPath .env)) { Copy-Item -LiteralPath .env.example -Destination .env }
git check-ignore -v .env
```

Sur une première installation, renseigner en privé `POSTGRES_PASSWORD` dans `.env` avant de continuer.

```powershell
docker compose config --quiet
docker compose up -d --wait
docker compose ps
Test-NetConnection 127.0.0.1 -Port 9092
Test-NetConnection 127.0.0.1 -Port 5432
```

Les deux conteneurs doivent être sains et les deux ports accessibles. Le [guide Docker](docs/infrastructure.md) précise les adresses, les volumes et les limites des vérifications réseau. La [contribution d’ingestion](https://github.com/boubker-dev/TA_13_projet-dataops-mlops-air-quality_/pull/3) couvre les tests fonctionnels.

## 8. Travail sur le PC portable de Boubker

Boubker développe, teste et publie ses changements depuis son PC portable Windows. GitHub centralise le code de l'équipe. Chaque membre conserve ses propres secrets et volumes Docker.

Après publication, exécuter les commandes suivantes depuis la branche de travail.

```powershell
git fetch origin
git status --short --branch
git rev-parse HEAD
git rev-parse '@{upstream}'
```

Les deux identifiants doivent être identiques. Vérifier également que les fichiers attendus sont bien suivis et que le fichier local `.env` reste ignoré. Les demandes de fusion sont relues avant intégration dans `main`.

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
