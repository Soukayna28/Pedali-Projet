# Pedali.ma - Plateforme Big Data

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
| Scala | 2.12.18 |
| GraphFrames | 0.8.4 — Spark 3.5 / Scala 2.12 |
| GraphX | Intégré à Spark 3.5.3 |
| Delta Lake | Tables transactionnelles Gold |
| NetworkX / Matplotlib | Visualisation des graphes |

## 4. Architecture

### Architecture finale

```mermaid
flowchart LR
    P[Producer Python] --> K[Kafka - trips]
    P --> H[Bronze - historique JSON]
    K --> S[Spark Structured Streaming]
    S --> B[Bronze - événements bruts]
    S --> T[Déduplication et enrichissement]
    H --> R[Spark RDD / SQL]
    R --> SH[Silver - historique Parquet]
    T --> SC[Silver - trajets nettoyés]
    SC --> D[Gold - KPI Delta Lake]
    SC --> G[GraphFrames / GraphX]
    G --> SG[Silver - sommets et arêtes]
    G --> GA[Gold - analyses Parquet]
    GA --> V[Visualisations]
```

Les checkpoints permettent la reprise des traitements streaming.
Les couches du Data Lake sont hébergées dans MinIO.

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
| Kafka (réseau Docker) | kafka:9092 |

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
cd data
python producer.py --mode file --n 50000
cd ..
```

Déposer les fichiers dans MinIO :

- trips_history.jsonl : lake/bronze/history/
- stations.json : lake/bronze/stations/

## 8. Organisation des données

### Organisation finale du Data Lake

```text
lake/
├── bronze/
│   ├── history/trips_history.jsonl
│   ├── stations/stations.json
│   └── trips_raw/                  # JSON streaming
├── silver/
│   ├── trips_history/              # Parquet par ville
│   ├── trips_clean/                # Parquet par ville et date
│   └── graph/
│       ├── vertices/
│       └── edges/
├── gold/
│   ├── kpi_city_10min/             # Delta Lake et _delta_log
│   └── graph_analysis/             # Parquet par type de résultat
└── checkpoints/                   # État et offsets streaming
```

Cette structure décrit les sorties des six parties. Les données historiques doivent être chargées et les notebooks exécutés pour reconstruire les sorties manquantes. Les données locales de MinIO ne font pas partie des fichiers source à versionner.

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

### 9.1. Structure du repository

```text
Pedali-Projet/
├── data/
│   ├── producer.py
│   ├── stations.json
│   └── trips_history.jsonl
├── notebooks/
│   ├── partie1.ipynb
│   ├── partie4_streaming.ipynb
│   ├── partie5_pipeline.ipynb
│   └── partie6_graphframes.ipynb
├── visualisations/
│   ├── P6_38_Casablanca_Mobility_Graph.png
│   ├── P6_39_Marrakech_Tourist_Cycle.png
│   └── P6_40_Station_Imbalances.png
├── graphx_analysis.scala
├── graphx_algorithms.scala
├── Dockerfile.jupyter
├── docker-compose.yml
├── .gitattributes
├── .gitignore
└── README.md
```

### 9.2. Ordre d'exécution

| Étape | Fichier |
|---|---|
| Parties 1 à 3 | `notebooks/partie1.ipynb` |
| Partie 4 | `notebooks/partie4_streaming.ipynb` |
| Partie 5 | `notebooks/partie5_pipeline.ipynb` |
| Partie 6 — construction et motifs | `notebooks/partie6_graphframes.ipynb` |
| Partie 6 — GraphX | `graphx_analysis.scala`, puis `graphx_algorithms.scala` |
| Partie 6 — comparaison, export et visualisation | Reprendre `notebooks/partie6_graphframes.ipynb` |

Pour le streaming, lancer le producteur dans un environnement Python disposant de ses dépendances et connecté au réseau Docker (broker `kafka:9092`) :

```bash
python data/producer.py --mode kafka --rate 20
```

Les notebooks contiennent les configurations Spark nécessaires aux traitements Kafka, Delta Lake et GraphFrames. Pour GraphFrames, NumPy doit également être disponible dans le kernel Python. Pour GraphX, utiliser `spark-shell` dans le conteneur Jupyter, avec le master standalone et les paramètres S3A de la section 9. Une fois le graphe exporté en Silver, charger les scripts dans la même session Scala :

```scala
:load /home/jovyan/work/graphx_analysis.scala
:load /home/jovyan/work/graphx_algorithms.scala
```

Les résultats GraphX servent ensuite aux comparaisons dans le notebook de la partie 6.

## 10. État d'avancement

### Jalon 1 — Traitement batch

- [x] Partie 1 : Mise en place du cluster et positionnement
- [x] Partie 2 : Traitement batch avec SparkCore (RDD)
- [x] Partie 3 : Spark SQL et DataFrames

### Jalon 2 — Streaming et analyse de graphes

- [x] Partie 4 : Structured Streaming
- [x] Partie 5 : Intégration Spark–Kafka et production
- [x] Partie 6 : Analyse de graphes avec GraphX et GraphFrames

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

### 11.5. Structured Streaming et Delta Lake

- Lecture Kafka avec schéma explicite et désérialisation JSON.
- Écriture des événements bruts en Bronze et agrégation par ville et statut.
- Watermark de 10 minutes : rejet observé d'un événement tardif lors du test.
- Déduplication par `trip_id` et `status`, enrichissement par jointure stream-static avec les stations.
- Fenêtres fixes de 10 minutes pour le CA, le nombre de trajets terminés et la durée moyenne.
- Fenêtres glissantes de 10 minutes avec un pas de 5 minutes pour les taux d'annulation et de panne (calculés sur les événements).
- Fenêtres de session de 5 minutes par utilisateur.
- Écriture des KPI dans Delta Lake et consultation de l'historique transactionnel avec `DESCRIBE HISTORY`.

| Validation | Résultat observé |
|---|---:|
| Lignes Gold lors du test de reprise | 5 520 |
| Groupes dupliqués (ville, début et fin de fenêtre) | 0 |
| Identifiants des trois requêtes conservés après reprise | 3/3 |
| Identifiants d'exécution renouvelés | 3/3 |

Les offsets et les numéros de micro-batch progressent après redémarrage depuis les mêmes checkpoints. Ces observations valident la reprise et l'absence de doublons sur le résultat contrôlé, sans constituer une preuve exhaustive d'absence de pertes. Spark conserve ses offsets dans les checkpoints ; le groupe Kafka `pedali-verification` est un groupe de test distinct.

### 11.6. Construction et analyse du graphe

Les stations constituent les sommets et les trajets terminés constituent les relations orientées, agrégées par couple de stations et période (matin, journée, soir). Les arêtes portent notamment le nombre de trajets, la durée moyenne et la distance moyenne.

| Indicateur | Résultat |
|---|---:|
| Événements Silver analysés | 245 610 |
| Trajets terminés | 76 687 |
| Trajets orphelins | 0 |
| Boucles exclues | 2 434 |
| Trajets représentés | 74 253 |
| Sommets | 400 |
| Arêtes agrégées | 45 205 |
| Motifs aller-retour | 8 872 |
| Cycles de trois stations | 253 260 |
| Corridors d'au moins 100 trajets | 54 |
| Composantes connexes | 4 |

| Ville | Sommets | Arêtes | Trajets représentés |
|---|---:|---:|---:|
| Casablanca | 160 | 20 212 | 31 548 |
| Marrakech | 80 | 8 340 | 14 840 |
| Rabat | 100 | 11 036 | 17 412 |
| Tanger | 60 | 5 617 | 10 453 |

### 11.7. Comparaison GraphFrames / GraphX

| Algorithme | GraphFrames | GraphX | Validation |
|---|---:|---:|---|
| Degrés | 7,623 s | — | 400 stations, 0 différence |
| PageRank | 48,527 s | 14,152 s | 400 stations, 0 différence significative |
| Connected Components | 59,059 s | 6,590 s | 400 stations, même appartenance |
| Shortest Paths | 10,351 s | 16,263 s | 260 distances, 0 différence |

GraphFrames exploite une représentation DataFrame et propose la recherche de motifs. GraphX utilise des RDD spécialisés et des algorithmes de graphes en Scala. Les temps observés dépendent notamment du cache, des ressources et des implémentations ; ils ne démontrent pas une supériorité générale. La comparaison des distances utilise les mêmes identifiants de référence et la même orientation des relations. Les distances sont exprimées en nombre d'arêtes, et non en kilomètres.

### 11.8. Analyse métier et rééquilibrage

Le solde net est calculé par station et période : **arrivées − départs**. Un solde négatif caractérise une station source, un solde positif une station puits. L'indice de déséquilibre rapporte la valeur absolue du solde à la capacité de la station.

- Station S-CAS-042 : 3 127 départs, 2 arrivées et un solde cumulé de −3 125.
- Boucle touristique S-MAR-002 → S-MAR-003 → S-MAR-004 → S-MAR-002 : 507 trajets sur les trois segments le soir.
- Flux pendulaires : 3 424 trajets résidentiel → centre d'affaires le matin et 8 001 dans le sens inverse le soir.
- 27 propositions indicatives de transfert entre stations.

Les soldes sont cumulés sur les données analysées : ils ne représentent pas le stock instantané. Les propositions de transfert constituent une aide à la décision, et non un planning optimisé tenant compte des stocks réels et des contraintes des camions.

### 11.9. Résultats Gold de l'analyse de graphes

| Type de résultat | Lignes |
|---|---:|
| centralite | 400 |
| composantes_connexes | 400 |
| soldes_nets | 1 200 |
| aller_retour | 8 872 |
| cycles_trois_stations | 253 260 |
| corridors | 54 |
| reequilibrage | 1 200 |
| transferts | 27 |
| boucle_touristique | 9 |
| flux_pendulaires | 16 |

### 11.10. Visualisations

#### Réseau de mobilité de Casablanca

![Top 30 des corridors du soir](visualisations/P6_38_Casablanca_Mobility_Graph.png)

La taille des sommets représente le PageRank et l'épaisseur des arêtes le nombre de trajets.

#### Boucle touristique de Marrakech

![Boucle touristique](visualisations/P6_39_Marrakech_Tourist_Cycle.png)

#### Stations déséquilibrées

![Top 10 des stations déséquilibrées](visualisations/P6_40_Station_Imbalances.png)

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

Avant l’arrêt, interrompre le producteur, arrêter les requêtes streaming actives avec `query.stop()` et sauvegarder les notebooks. Privilégier `docker compose stop` pour conserver les conteneurs et éviter la perte de données non persistées. Ne pas supprimer les volumes, le dossier `minio-data` ni les checkpoints.

## 14. Documentation

Le rapport académique présente :

- L'architecture et les choix techniques.
- Les traitements RDD et DataFrame.
- Les résultats expérimentaux.
- Les comparaisons de performances.
- Les DAG et stages Spark.
- L'analyse des plans d'exécution.
- Les preuves de stockage dans MinIO.
- Le streaming, les fenêtres temporelles et la reprise sur checkpoint.
- Les algorithmes de graphes, leur comparaison et les recommandations métier.

## 15. Références

- Cahier des charges du projet Pedali — EMSI.
- [Apache Spark](https://spark.apache.org/)
- [Apache Kafka](https://kafka.apache.org/)
- [Apache Hadoop](https://hadoop.apache.org/)
- [MinIO](https://min.io/)
- [Docker](https://docs.docker.com/)
- [Apache Parquet](https://parquet.apache.org/)
- [Delta Lake](https://delta.io/)
- [GraphFrames](https://graphframes.io/)
- [GraphX](https://spark.apache.org/graphx/)

## 16. Auteur

**BOUSLIM Soukayna**

- Établissement : EMSI Rabat
- Filière : Ingénierie Informatique et Réseaux - DDSI
- Niveau : 5ème année
- Module : Écosystème Big Data 2
- Année universitaire : 2026–2027
