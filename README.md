# Pedali.ma — Plateforme Big Data

## 1. Présentation du projet

Pedali.ma est une plateforme Big Data destinée à l'analyse
des trajets d'un service fictif de vélos et trottinettes
en libre-service, présent dans quatre villes marocaines :
Casablanca, Rabat, Marrakech et Tanger.

Le projet vise à collecter, traiter et analyser les événements
générés par les utilisateurs afin de produire des indicateurs
d'exploitation, sans surcharger le système transactionnel.

Ce projet est réalisé dans le cadre du module Écosystème Big Data 2,
en 5ème année du cycle ingénieur à l'EMSI.

## 2. Objectifs

- Déployer un environnement Big Data distribué avec Docker Compose.
- Traiter les données historiques avec SparkCore et les RDD.
- Exploiter Spark SQL et les DataFrames.
- Comparer les performances des différentes approches.
- Traiter les événements en temps réel avec Structured Streaming.
- Mettre en place une architecture Bronze, Silver et Gold.
- Analyser le réseau de stations avec GraphX et GraphFrames.

## 3. Technologies utilisées

| Technologie | Version / Configuration |
|---|---|
| Apache Spark | 3.5.3 |
| Apache Kafka | 3.7.0 — Mode KRaft |
| MinIO | RELEASE.2025-04-22T22-12-26Z |
| Python | 3.8 dans le conteneur Jupyter |
| Jupyter Server | 2.14.2 |
| PySpark | 3.5.3 |
| Hadoop AWS | 3.3.4 |
| AWS Java SDK Bundle | 1.12.262 |
| Docker | Docker Desktop |
| Docker Compose | Orchestration des services |
| Apache Parquet | Compression Snappy |

## 4. Architecture

### Architecture cible

```mermaid
flowchart LR
    A[Producer Python] --> B[Apache Kafka]
    B --> C[Apache Spark]
    C --> D[MinIO Bronze]
    D --> E[MinIO Silver]
    E --> F[MinIO Gold]
    F --> G[Tableau de bord]
    E --> H[GraphX / GraphFrames]
```

### Architecture du cluster

```mermaid
flowchart TD
    A[Jupyter - Driver] --> B[Spark Master]
    B --> C[Spark Worker 1]
    B --> D[Spark Worker 2]
    C --> E[MinIO]
    D --> E
    F[Apache Kafka] --> C
    F --> D
```

L'environnement repose sur six services Docker :

- Kafka
- Spark Master
- Spark Worker 1
- Spark Worker 2
- MinIO
- Jupyter

## 5. Prérequis

- Docker Desktop avec Docker Compose.
- Python pour l'exécution du générateur de données.
- Visual Studio Code avec les extensions Python et Jupyter
  (facultatif).
- Une connexion Internet pour télécharger les images Docker
  et les dépendances Maven lors de la première installation.

## 6. Installation et démarrage

### 6.1. Construction de l'image Jupyter

Une image Jupyter personnalisée est construite à partir
de l'image Apache Spark 3.5.3 afin de garantir la compatibilité
avec les Workers.

```bash
docker compose build jupyter
```

### 6.2. Démarrage des services

```bash
docker compose up -d
```

### 6.3. Vérification des conteneurs

```bash
docker compose ps
```

### 6.4. Interfaces disponibles

| Service | Adresse |
|---|---|
| Spark Master UI | http://localhost:8080 |
| Spark Application UI | http://localhost:4040 |
| JupyterLab | http://localhost:8888 |
| MinIO Console | http://localhost:9001 |
| MinIO API | http://localhost:9000 |
| Kafka | localhost:9092 |

L'interface Spark Application UI est disponible lorsqu'une
application Spark est en cours d'exécution.

Pour récupérer le lien d'accès à Jupyter :

```bash
docker compose exec jupyter jupyter server list
```

Remplacer le nom du conteneur par localhost dans le lien
retourné si nécessaire.

## 7. Configuration initiale

### 7.1. Création du topic Kafka

```bash
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --create --if-not-exists --topic trips --partitions 3 --replication-factor 1 --bootstrap-server kafka:9092
```

Vérification :

```bash
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --describe --topic trips --bootstrap-server kafka:9092
```

### 7.2. Configuration MinIO

Accéder à http://localhost:9001 et créer un bucket nommé `lake`.

Identifiants de développement :

- Username : minioadmin
- Password : minioadmin

Ces identifiants sont réservés à l'environnement local.

### 7.3. Génération des données historiques

```bash
python producer.py --mode file --n 50000
```

Déposer les fichiers dans MinIO :

- trips_history.jsonl : lake/bronze/history/
- stations.json : lake/bronze/stations/

## 8. Organisation des données

### Organisation actuelle — Jalon 1

```text
lake/
├── bronze/
│   ├── history/
│   │   └── trips_history.jsonl
│   └── stations/
│       └── stations.json
└── silver/
    └── trips_history/
        ├── city=Casablanca/
        ├── city=Marrakech/
        ├── city=Rabat/
        ├── city=Tanger/
        └── _SUCCESS
```

La couche Bronze contient les données brutes au format JSON.

La couche Silver contient les données traitées au format
Parquet, compressées avec Snappy et partitionnées par ville.

La couche Gold et les checkpoints seront ajoutés lors
du deuxième jalon.

## 9. Configuration de Spark

La SparkSession est connectée au cluster standalone :

```python
.master("spark://spark-master:7077")
```

L'accès à MinIO repose sur le connecteur Hadoop S3A :

```python
.config("spark.jars.packages",
        "org.apache.hadoop:hadoop-aws:3.3.4,"
        "com.amazonaws:aws-java-sdk-bundle:1.12.262")
.config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
.config("spark.hadoop.fs.s3a.access.key", "minioadmin")
.config("spark.hadoop.fs.s3a.secret.key", "minioadmin")
.config("spark.hadoop.fs.s3a.path.style.access", "true")
.config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
.config("spark.driver.host", "jupyter")
.config("spark.driver.bindAddress", "0.0.0.0")
```

Les notebooks doivent être exécutés dans l'environnement
Jupyter Docker afin de pouvoir accéder aux services
du réseau Docker Compose.

## 10. État d'avancement

### Jalon 1 — Traitement batch

- [x] Partie 1 : Mise en place du cluster et positionnement
- [x] Partie 2 : Traitement batch avec SparkCore (RDD)
- [x] Partie 3 : Spark SQL et DataFrames

### Jalon 2 — Streaming et analyse de graphes

- [ ] Partie 4 : Structured Streaming
- [ ] Partie 5 : Intégration Spark–Kafka et production
- [ ] Partie 6 : Analyse de graphes avec GraphX et GraphFrames

## 11. Résultats expérimentaux

### 11.1. Métriques générales

| Indicateur | Résultat |
|---|---:|
| Workers actifs | 2 |
| Executors observés | 2 |
| Cœurs déclarés au cluster | 16 |
| Parallélisme par défaut | 16 |
| Partitions Kafka | 3 |
| Événements historiques | 50 000 |
| Événements ENDED | 15 634 |
| Stations | 400 |
| Villes | 4 |

### 11.2. Chiffre d'affaires par ville

| Ville | CA (MAD) |
|---|---:|
| Casablanca | 178 263,33 |
| Rabat | 80 315,62 |
| Marrakech | 62 926,28 |
| Tanger | 38 854,26 |
| **Total** | **360 359,49** |

Les approches RDD, DataFrame et Spark SQL produisent
les mêmes résultats, à l'arrondi numérique près.

Les résultats portent sur les événements ENDED avant
déduplication.

### 11.3. Comparaison des performances

| Traitement | Temps mesuré |
|---|---:|
| CA avec RDD | 0,639 s |
| CA avec DataFrame | 0,666 s |
| Classification avec UDF Python | 4,101 s |
| Classification avec WHEN/OTHERWISE | 2,585 s |

L'utilisation des fonctions natives WHEN/OTHERWISE
a permis une réduction du temps d'exécution d'environ
37 % lors de la mesure réalisée.

Les performances RDD et DataFrame restent proches
sur le volume de données étudié.

Ces mesures sont indicatives et ne constituent pas
un benchmark statistique.

### 11.4. Optimisations Spark observées

L'analyse du plan d'exécution avec explain(True)
a permis d'identifier :

- BroadcastHashJoin pour la jointure avec les stations.
- Predicate Pushdown.
- Optimisation du plan logique par Catalyst.
- Adaptive Query Execution (AQE).

## 12. Vérification du stockage MinIO

Si MinIO Client est disponible dans le conteneur :

```bash
docker compose exec minio mc alias set local http://localhost:9000 minioadmin minioadmin
```

```bash
docker compose exec minio mc ls --recursive local/lake/
```

Cette commande permet de vérifier les fichiers présents
dans les différentes couches du Data Lake.

## 13. Arrêt et redémarrage

Arrêter les services sans supprimer les conteneurs :

```bash
docker compose stop
```

Redémarrer les services existants :

```bash
docker compose start
```

Supprimer les conteneurs et le réseau du projet :

```bash
docker compose down
```

Éviter l'option -v si les volumes doivent être conservés.

## 14. Documentation

Le rapport académique présente :

- L'architecture et les choix techniques.
- Les traitements RDD et DataFrame.
- Les résultats expérimentaux.
- Les comparaisons de performances.
- Les DAG et stages Spark.
- L'analyse des plans d'exécution.
- Les preuves de stockage dans MinIO.

## 15. Références

- Cahier des charges du projet Pedali — EMSI.
- [Apache Spark](https://spark.apache.org/)
- [Apache Kafka](https://kafka.apache.org/)
- [Apache Hadoop](https://hadoop.apache.org/)
- [MinIO](https://min.io/)
- [Docker](https://docs.docker.com/)
- [Apache Parquet](https://parquet.apache.org/)

## 16. Auteur

**BOUSLIM Soukayna**

- Établissement : EMSI Rabat
- Filière : Ingénierie Informatique et Réseaux - DDSI
- Niveau : 5ème année
- Module : Écosystème Big Data 2
- Année universitaire : 2026–2027
