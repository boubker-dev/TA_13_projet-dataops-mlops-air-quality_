
# Infrastructure Docker — Projet TA13

## 1. Objectif

Mettre en place une infrastructure locale conteneurisée,
reproductible et partagée pour le projet intégrateur
DataOps & MLOps — Détection d'anomalies en temps réel
pour la qualité de l'air.

## 2. Responsable

- Responsable : BOUASKIOUNE Mly Boubker
- Groupe : TA13
- Encadrante : Pr. Yasmine LAMARI
- [KAN-4 dans Jira](https://ta13-dataops-mlops.atlassian.net/browse/KAN-4) · [Suivi des huit tickets de Boubker](../README.md#contribution-de-boubker)
- Branche `feature/boubker-infrastructure` · Canal Slack `#infrastructure`

## 3. Technologies utilisées

| Technologie | Version ou configuration |
|---|---|
| Docker Engine | 29.10.1 |
| Docker Compose | 5.8.1 |
| WSL | WSL2 |
| Apache Kafka | 4.1.2 |
| PostgreSQL | 17 - Bookworm |
| Mode Kafka | KRaft |
| Réseau Docker | Bridge |

Les versions de Docker correspondent à l'environnement
de développement utilisé pour la validation.

## 4. Architecture réseau

| Service | Accès depuis Windows | Accès interne Docker |
|---|---|---|
| Kafka | localhost:9092 | kafka:29092 |
| PostgreSQL | localhost:5432 | postgres:5432 |

Les deux services utilisent le réseau air-quality-network.

Boubker effectue les tests sur son PC portable Windows. Les clients de ce poste peuvent utiliser `127.0.0.1` en IPv4. Dans le réseau Docker, les autres conteneurs utilisent les noms de service et les ports internes du tableau.

Si le port hôte Kafka change, adapter ensemble `KAFKA_PORT` et le port de `KAFKA_BOOTSTRAP_SERVERS` dans `.env`. Par exemple, avec `KAFKA_PORT=19092`, annoncer `KAFKA_BOOTSTRAP_SERVERS=localhost:19092` et indiquer cette même adresse au client Windows. Le port interne reste 29092. Adapter les tests TCP aux ports hôtes choisis.

Les ports sont exposés uniquement sur l'interface locale
127.0.0.1.

## 5. Stockage persistant

| Volume | Point de montage |
|---|---|
| kafka_data | /var/lib/kafka/data |
| postgres_data | /var/lib/postgresql/data |

Les volumes nommés permettent de conserver les données
indépendamment du cycle de vie des conteneurs.

## 6. Configuration des variables d'environnement

Le fichier .env.example constitue le modèle partagé.

Créer une copie locale sous le nom .env, puis définir
un mot de passe PostgreSQL aléatoire et unique.

Le fichier .env est exclu du versionnement Git.

Aucun mot de passe réel ne doit être publié sur GitHub.

## 7. Déploiement de l'infrastructure

Depuis la racine du dépôt Git :

```powershell
docker compose config --quiet
docker compose pull
docker compose up -d --wait
docker compose ps -a
```

Les deux services doivent atteindre l'état healthy.

## 8. Vérification de la connectivité

Depuis Windows :

```powershell
Test-NetConnection -ComputerName 127.0.0.1 -Port 9092
Test-NetConnection -ComputerName 127.0.0.1 -Port 5432
```

La propriété `TcpTestSucceeded` doit valoir `True` pour les deux ports. Ces tests valident la connexion depuis Windows. Pour vérifier les opérations applicatives, contrôler séparément la livraison des messages et la lecture des données SQL.

## 9. Tests réalisés le 12 décembre 2026

- [x] Validation de la configuration Docker Compose.
- [x] Téléchargement des images Kafka et PostgreSQL.
- [x] Création du réseau Docker.
- [x] Création des volumes persistants.
- [x] Démarrage des deux conteneurs.
- [x] Validation des contrôles de santé.
- [x] Vérification du rattachement au réseau.
- [x] Vérification des points de montage.
- [x] Validation de la connectivité TCP depuis Windows.

## 10. Campagne complémentaire du 16 décembre 2026

- KAN-5 : création et validation des trois topics Kafka.
- KAN-6 : authentification, tests SQL et persistance PostgreSQL.
- KAN-7 : simulation des capteurs IoT.
- KAN-8 : ingestion des données avec le producer Kafka.
- KAN-9 : validation globale et documentation des résultats.

La relecture des messages Kafka et du marqueur PostgreSQL après redémarrage a été vérifiée sur le portable. Voir le [protocole](ingestion.md) et le [rapport](rapport/resultats.tex).

## 11. Arrêt des services

Pour arrêter temporairement les services :

```powershell
docker compose stop
```

Pour les redémarrer :

```powershell
docker compose start
```

Ne pas utiliser docker compose down -v sans intention
explicite de supprimer les volumes et leurs données.

## 12. Sécurité et limites

- Aucun secret dans le dépôt GitHub.
- Configuration confidentielle dans le fichier .env.
- Ports accessibles uniquement en local.
- Kafka utilise un broker unique en mode KRaft.
- Kafka utilise PLAINTEXT dans cet environnement local.
- Infrastructure destinée au développement académique.
- Absence de haute disponibilité en production.
