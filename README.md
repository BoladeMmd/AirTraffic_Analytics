# ✈️ AirTraffic Analytics

**Plateforme d'ingénierie et d'analyse de données du trafic aérien**

## 1. Présentation du projet

AirTraffic Analytics est un projet de Data Engineering conçu pour collecter, traiter, transformer et analyser des données de vols aériens à grande échelle.

L'objectif est de mettre en place une architecture de données distribuée permettant de construire des indicateurs fiables sur les performances des vols, les retards, les annulations, le trafic des aéroports et les routes aériennes.

Le projet s'appuie sur une architecture de type **Bronze – Silver – Gold**, orchestrée par Apache Airflow et reposant sur Apache Spark et Hadoop HDFS.

Le jeu de données actuellement exploité contient environ **11,7 millions d'enregistrements**, couvrant la période du 1er janvier 2025 au 31 août 2026. Il concerne des vols américains.

## 2. Objectifs

- Construire un pipeline ETL automatisé et orchestré.
- Gérer des volumes importants de données aériennes.
- Mettre en œuvre un traitement distribué avec Apache Spark.
- Améliorer la qualité et la fiabilité des données.
- Structurer les données selon une architecture Medallion.
- Alimenter une base PostgreSQL pour l'analyse.
- Préparer les données pour la visualisation et le reporting avec Power BI.

## 3. Architecture technique

Le projet repose sur les technologies suivantes :

| Technologie | Rôle |
|---|---|
| Apache Airflow | Orchestration des workflows |
| Hadoop HDFS | Stockage distribué |
| Apache Spark | Traitement distribué des données |
| Python / PySpark | Développement des traitements ETL |
| PostgreSQL | Stockage des données analytiques |
| Docker / Docker Compose | Conteneurisation des services |
| Power BI | Visualisation et reporting |

### Architecture Medallion

**Bronze – Données brutes**

- Ingestion des fichiers de vols dans HDFS.
- Conservation des données sources au format Parquet.

**Silver – Données nettoyées**

- Nettoyage et transformation avec PySpark.
- Contrôle des valeurs manquantes et incohérentes.
- Identification des retards extrêmes et des données à vérifier.
- Production de données nettoyées au format Parquet.

**Gold – Données analytiques**

- Agrégation des données.
- Calcul des indicateurs métier.
- Construction de tables analytiques.
- Export des résultats vers PostgreSQL.


##  Architecture du projet

```mermaid
flowchart TD
    A["Données sources<br/>Parquet - 11,7 millions de vols"]
    B["Apache Airflow<br/>Orchestration ETL"]
    C["Bronze<br/>HDFS - Données brutes"]
    D["Silver<br/>Spark - Nettoyage"]
    E["Gold<br/>Spark - Agrégations"]
    F["PostgreSQL<br/>Tables analytiques"]
    G["Power BI<br/>Tableaux de bord"]

    A --> B
    B --> C
    C --> D
    D --> E
    E --> F
    F --> G
```

## 4. Pipeline de données

Le pipeline principal est orchestré par Apache Airflow.

Il comprend les étapes suivantes :

1. `ingest_bronze` : ingestion des données brutes dans HDFS.
2. `clean_silver` : nettoyage et contrôle de la qualité des données avec Spark.
3. `build_gold` : construction des tables analytiques.
4. `validate_gold` : validation des données produites.

Le projet dispose également d'un workflow indépendant permettant de vérifier les données Gold déjà construites.

## 5. Modèle analytique

Les principales tables analytiques produites sont :

| Table | Description |
|---|---|
| `flight_performance` | Analyse des performances des vols |
| `airport_traffic` | Analyse du trafic des aéroports |
| `delay_analysis` | Analyse des retards |
| `route_analysis` | Analyse des routes aériennes |
| `daily_kpis` | Indicateurs quotidiens |

Ces tables sont stockées dans PostgreSQL, dans la base `airflow_analytics`.

Elles constituent la couche de données destinée aux analyses et à la création de tableaux de bord Power BI.

## Tableaux de bord Power BI

### Vue générale du tableau de bord
<img width="752" height="424" alt="vue générale du tableau de bord" src="https://github.com/user-attachments/assets/76624362-45a3-49af-bb18-cb5c1b6c7e19" />


### Performance des compagnies aériennes
<img width="766" height="421" alt="performance des compagnies aériennes" src="https://github.com/user-attachments/assets/e4c6cbdf-fe07-4fcc-9e24-d1e2c3a8c6d3" />


### Analyse du trafic des aéroports et des retards
<img width="713" height="416" alt="analyse du trafic des aéroports et analyse des retards" src="https://github.com/user-attachments/assets/5bbc8e2b-abd4-41da-9acc-5d57313518ea" />


## 6. Installation et exécution

### Prérequis

- Docker Desktop
- Docker Compose
- WSL 2 avec Ubuntu (pour l'environnement de développement utilisé)
- Git

### Récupération du projet

```bash
git clone https://github.com/BoladeMmd/AirTraffic_Analytics.git
cd airtraffic-analytics
```

### Configuration

Créer le fichier `.env` à partir du modèle fourni :

```bash
cp .env.example .env
```

Renseigner les variables d'environnement nécessaires, notamment les paramètres d'authentification Airflow et PostgreSQL.

Ne jamais publier le fichier `.env` sur GitHub.

### Démarrage des services

```bash
docker compose up -d --build
```

### Interfaces

| Service | Adresse |
|---|---|
| Airflow | http://localhost:8085 |
| Spark Master | http://localhost:8081 |
| Spark Worker | http://localhost:8083 |

Les identifiants et paramètres d'accès doivent être définis dans la configuration locale.

## 7. Structure du projet

```text
airtraffic-analytics/
│
├── airflow/
│   ├── dags/
│   │   ├── airflow_analytics_pipeline.py
│   │   └── validate_existing_gold.py
│   │
│   └── scripts/
│       ├── ingest_bronze.py
│       └── validate_gold.py
│
├── docker/
│   └── airflow/
│       └── Dockerfile
│
├── src/
│   ├── ingestion/
│   ├── processing/
│   │   ├── clean_flights.py
│   │   ├── build_gold.py
│   │   └── export_gold_postgres.py
│   │
│   └── validation/
│
├── docker-compose.yml
├── .gitignore
└── README.md
```

## 8. Qualité des données

Le pipeline intègre des contrôles portant notamment sur :

- Les dates de vol.
- Les distances.
- Les durées de vol.
- Les retards extrêmes.
- Les valeurs manquantes.
- Les vols annulés et déroutés.

Ces contrôles permettent de distinguer les données exploitables des données nécessitant une vérification.

## 9. Perspectives d'évolution

- Mise en place d'un pipeline incrémental.
- Intégration de nouvelles sources de données aériennes africaines.
- Enrichissement des analyses des compagnies et des aéroports.
- Développement de tableaux de bord Power BI interactifs.
- Automatisation avancée du suivi de la qualité des données.

## 10. Auteur

Projet réalisé dans le cadre de la mise en pratique des compétences en Data Engineering, traitement distribué et Business Intelligence.

**Boladé MAMADOU**, **Data engineer & IA**

**Mail** : bolademamadou7@gmai.com






