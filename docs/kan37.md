# KAN-37 • Recette d’intégration du 31 décembre 2026

**Conclusion provisoire.** La chaîne de données fonctionne par lot sur le portable. Cinq des six contrôles de services et de cohérence ont réussi. La prévision OpenAQ est reproduite avec MLflow et FastAPI. Airflow reste indisponible, la reprise du flux et les écrans restent à démontrer. Le rapport distingue les essais sur services actifs des tests avec doublures.

Branche `feature/boubker-infrastructure`, initialement sur `5e87b6f`, synchronisée avec `main` à `370e0d4`. Environnement Windows, Python 3.11.9, Java 17, PySpark 3.5.8, PostgreSQL 17.12, Kafka local à un broker.

## Premier passage sur 872891c

La commande `python -m pytest -q tests mlops/flux/test_flux.py` a terminé avec **54 tests réussis** en 20,39 secondes et un code de sortie 0. Sous Windows, un message d’authentification est apparu en fin de processus Spark après le bilan. Sa cause reste à isoler. Les tests d’entraînement, du registre et de l’API MLflow sont hors de ce décompte.

| Contrôle | Résultat vérifié | Limite |
| --- | --- | --- |
| Kafka | Les trois topics sont disponibles. Les 30 publications simulées de trois capteurs ont été acquittées et relues. | Lot de test, hors OpenAQ. |
| ETL | Spark a lu 30 messages, produit 30 mesures et 5 anomalies. Les 5 anomalies font partie des 30 mesures. Aucun rejet ni doublon. | Lecture et écriture Kafka natives par lot. Le checkpoint Structured Streaming n’a pas démarré sous Windows. |
| PostgreSQL | Deux écritures des mêmes identifiants laissent 30 mesures et 5 anomalies. Le rapprochement vérifie les identifiants et le contenu des lignes. | Les tables OpenAQ ont été créées sans chargement. |
| Catalogue | 2 jeux de données, 27 colonnes, 8 relations. Aucune valeur manquante sur ce lot. La deuxième insertion des relations n’en ajoute aucune. | Collecteur appelé directement, hors ordonnanceur. |
| Tableau de bord | Les requêtes réelles affichent 30 mesures, 100 % de complétude sur les quatre polluants et 0 doublon. | Calcul vérifié avec interface simulée. Aucune recette visuelle Streamlit. |
| Airflow | Compose interprète la base et sa surcharge ML. Les tests vérifient les montages et les alertes avec transports simulés. | Service indisponible sur le port 8080. Aucun message envoyé. |
| MLflow et API | La configuration Compose MLOps est interprétable. Les tests du contrôle de version utilisent des réponses simulées. | Ports 5000 et 8000 indisponibles. Aucun champion réel ni prédiction validés. |

Les trois contrôles positifs de `scripts.validate_kan37` concernent Kafka, le rapprochement ETL et le catalogue. Le détail ci-dessus développe aussi les sous-étapes. Ce score ne mesure pas le pourcentage d’achèvement du projet.

## Second passage du 31 décembre sur le portable

Le contrôle global a rendu **5/6** avec le code de sortie 1. Le même lot Kafka, le rapprochement ETL et le catalogue ont été revérifiés. Les deux vérifications supplémentaires portent sur le registre et la prévision. Le port 8080 ne répondait pas. Aucune exécution Airflow sur le portable n’est attestée.

### OpenAQ, registre et API

- Les trois stations de [KAN-25](../ml/download_openaq.py) totalisent 42 981 heures-stations pour le téléchargement du jour. La sélection jusqu’au 16 décembre à 23 h UTC ramène ce total à 42 317. Les quatre CSV obtenus après [préparation](../ml/prepare_data.py) sont identiques octet par octet à ceux de la pièce jointe Jira de KAN-25. Les 42 242 lignes préparées se répartissent en 29 570, 6 335 et 6 337.
- Les étapes KAN-26 à KAN-28 ont été rejouées pour la régression avec les seuils du dépôt dans un registre local isolé. La forêt aléatoire a obtenu les dix contrôles de promotion. Sur le test, la MAE est de 4,8134 µg/m³ contre 5,0252 pour la persistance. Le R² vaut 0,6508. Les données d’essai synthétiques du premier diagnostic restent dans un autre registre.
- Sur les 25 heures de [l’exemple de Marrakech](../mlops/api/exemples/requete.json), le modèle chargé directement et l’API ont donné 34,40 µg/m³ pour le 16 décembre à 23 h UTC. La valeur observée est de 26,60 µg/m³. L’API et MLflow désignent le même entraînement et la même version 1. Le contrôle vérifie aussi le statut du modèle, la station et l’horizon.
- Après un appel d’échauffement, les 20 requêtes séquentielles ont renvoyé HTTP 200. Médiane de 32,60 ms et p95 de 37,12 ms au rang 19. Une fenêtre de 24 heures est refusée avec HTTP 422. Le classifieur sans champion renvoie HTTP 503. Aucun chargement des séries OpenAQ dans PostgreSQL n’a été effectué.
- Paramétrage de ce second passage sous Windows, services natifs en boucle locale sur les ports 5001 et 8001. Leurs bases et artefacts sont privés. Le client et le serveur d’inférence doivent cibler le même registre. Dans un environnement équivalent déjà démarré, utiliser les paramètres suivants.

```powershell
$env:MLFLOW_PORT = '5001'
$env:API_PORT = '8001'
python -m scripts.validate_kan37
```

### Spark et tests de non-régression

Le maître Spark ajouté dans `370e0d4` rejoint le réseau de PostgreSQL et de Kafka et utilise l’adresse interne annoncée par le courtier, par défaut `kafka:29092`. La configuration exige le même secret PostgreSQL que le serveur. Le processus Spark s’exécute au premier plan pour que sa sortie arrête le conteneur. La configuration Compose a été testée. Le démarrage du conteneur reste à confirmer. Le consommateur Python conserve son mode `local[2]` et nécessite un lancement distinct.

La suite `tests` et `mlops/flux/test_flux.py` compte désormais 59 succès en 24,03 s avec Java 17 configuré dans la session. Un avertissement d’authentification Windows persiste après le bilan, code de sortie 0. Deux suites distinctes ont validé les neuf contrôles de `ml/test_data.py` et les 56 tests de `ml/test_registry.py` et `mlops/api/test_api.py` avec dix avertissements. Ces décomptes ne mesurent pas la disponibilité de la pile.

## Refaire les vérifications

Depuis la racine du dépôt, employer un environnement Python 3.11 dédié avec Java 17 et Docker Compose. Configurer les valeurs locales de `.env.example` dans un fichier privé. Pour une base déjà utilisée, conserver les identifiants existants. Ne jamais versionner le fichier. Laisser les destinations d’alerte vides pendant la recette.

```powershell
python -m pip install -r requirements-kan37.txt
$env:PYSPARK_PYTHON = (Get-Command python).Source
$env:SPARK_LOCAL_IP = "127.0.0.1"
python -m pytest -q tests mlops/flux/test_flux.py
python -m dataops.iot.topics --check-only
python -m scripts.validate_kan37
```

Le contrôleur accepte `--env-file chemin`. Il lit les données et vérifie la prédiction PM2.5 sur l’exemple fourni si le service est prêt. Il ne promeut aucun modèle et ne déclenche aucun DAG. Un seul échec entraîne un code de sortie non nul. La comparaison ETL attend le même périmètre dans Kafka et PostgreSQL. Utiliser un lot de recette isolé, sans producteur actif ni historique expiré en base.

### Recalculer le lot avec Spark

```powershell
python -m scripts.kan37_batch
```

Par défaut, ce calcul ne publie rien. Si le résolveur Maven est inaccessible, préciser `--jars chemin` avec les quatre fichiers contrôlés de Maven Central dans ce répertoire. Les versions sont celles du connecteur Spark 3.5.8 pour Scala 2.12.

- `org.apache.spark` fournit `spark-sql-kafka-0-10_2.12` et `spark-token-provider-kafka-0-10_2.12` en version 3.5.8.
- `org.apache.kafka` fournit `kafka-clients` 3.4.1.
- `org.apache.commons` fournit `commons-pool2` 2.11.1.

Sous Windows, un chemin temporaire contenant un point d’exclamation peut interrompre le lanceur Spark. Affecter à `TEMP` et `TMP` un dossier temporaire local sans ce caractère pour la session. Pour les checkpoints, suivre la procédure Linux de [la documentation streaming](streaming.md).

Pour **un nouveau lot uniquement**, employer une base et des topics de recette vides. Les nouveaux volumes initialisent les schémas ETL, OpenAQ et catalogue sans jeu factice. Sur un volume existant, vérifier les schémas puis appliquer les scripts SQL idempotents manquants, sans réinitialiser le volume. Les sources sont [01_etl.sql](../infrastructure/postgres/init/01_etl.sql), [tables.sql](../mlops/flux/tables.sql) et [03_catalog.sql](../infrastructure/postgres/init/03_catalog.sql).

```powershell
python -m dataops.iot.producer --count 30 --interval 0.05 --seed 37 --anomaly-rate 0.25 --verify
python -m scripts.kan37_batch --publish
python -m dataops.catalog.metadata_collector
python -c "from dataops.catalog.metadata_collector import build_engine; from dataops.catalog.lineage_builder import upsert_lineage; print(upsert_lineage(build_engine()))"
python -m scripts.validate_kan37
```

L’option `--publish` exige des sorties vides, écrit le lot et rejoue le stockage PostgreSQL. Ne pas la lancer en concurrence avec le flux continu. Si une publication s’interrompt, inspecter les offsets avant toute reprise.

## Conditions de clôture

1. Exécuter le flux Structured Streaming avec checkpoint, puis le redémarrer et vérifier les offsets et les doublons.
2. Vérifier la disponibilité du réseau MLOps avant de charger [la surcharge Airflow](../mlops/airflow/docker-compose.airflow-ml.yml). Contrôler la métabase, le scheduler, les cinq DAG et les erreurs d’import. Conserver les identifiants des exécutions du catalogue et du traitement quotidien.
3. Rattacher la prévision OpenAQ reproduite sur le portable à une exécution Airflow de la pile commune. Conserver les identifiants de l’exécution, de l’entraînement et de la version servie. Distinguer la régression de la classification, qui peut légitimement rester sans champion.
4. Vérifier les écrans avec les services réels, conserver les résultats horodatés, obtenir la revue de l’équipe et actualiser Jira. Ne pas clôturer KAN-37 sur les seuls tests locaux.
