# Chicago Taxi Trips : pipeline Data Lake local (Airflow, Spark, MinIO)

Pipeline de données de bout en bout qui extrait les courses de taxi de Chicago depuis l'API publique de la ville, les historise dans un data lake MinIO en architecture médaillon (Bronze, Silver, Gold) avec PySpark, et expose des indicateurs métier interrogeables en SQL avec DuckDB. L'ensemble est orchestré par Apache Airflow et tourne en local avec Docker Compose.

L'énoncé d'origine du test technique est conservé dans [docs/ENONCE.md](docs/ENONCE.md).

---

## Sommaire

1. [Contexte et objectifs](#1-contexte-et-objectifs)
2. [Architecture](#2-architecture)
3. [Les couches et les étapes du pipeline](#3-les-couches-et-les-étapes-du-pipeline)
4. [Choix techniques](#4-choix-techniques)
5. [Source de données](#5-source-de-données)
6. [Guide d'exécution sur une nouvelle machine](#6-guide-dexécution-sur-une-nouvelle-machine)
7. [Inspecter les données dans MinIO](#7-inspecter-les-données-dans-minio)
8. [Requêtes SQL avec DuckDB](#8-requêtes-sql-avec-duckdb)
9. [Tests](#9-tests)
10. [Règles de qualité des données](#10-règles-de-qualité-des-données)
11. [Organisation du code](#11-organisation-du-code)
12. [Limites connues](#12-limites-connues)
13. [Pistes d'amélioration](#13-pistes-damélioration)

---

## 1. Contexte et objectifs

Une entreprise de mobilité urbaine veut fournir à son équipe BI des indicateurs fiables sur l'activité des taxis : revenus quotidiens, durée moyenne des courses, zones de prise en charge les plus actives et répartition par moyen de paiement.

Le pipeline doit :

- **ingérer** une tranche raisonnable des données brutes (un mois complet) sans les modifier ;
- **nettoyer, typer et valider** ces données, sans perdre silencieusement les lignes invalides ;
- **agréger** des tables analytiques prêtes pour la BI ;
- être **orchestré**, **reproductible** et **idempotent** : relancer un mois remplace ce mois, sans doublon ni effet de bord sur les autres mois.

## 2. Architecture

```mermaid
flowchart LR
    API["API SODA<br/>data.cityofchicago.org<br/>dataset ajtu-isnz"]

    subgraph LAKE["MinIO · bucket datalake"]
        B["bronze/<br/>CSV bruts + _manifest.json"]
        S["silver/<br/>Parquet nettoyé<br/>+ quarantaine"]
        G["gold/<br/>4 tables Parquet"]
        Q["quality/<br/>rapports JSON"]
    end

    API -->|"1. extract_to_bronze<br/>Python, pagination"| B
    B -->|"2. validate_bronze"| B
    B -->|"3. transform_to_silver<br/>PySpark"| S
    S -->|"4. aggregate_to_gold<br/>PySpark"| G
    G -->|"5. check_data_quality<br/>DuckDB"| Q
    G --> SQL["DuckDB<br/>requêtes SQL BI"]
```

Le DAG Airflow `chicago_taxi_pipeline` enchaîne les cinq tâches dans l'ordre ci-dessus.

**Services Docker Compose**

| Service | Rôle |
|---|---|
| `postgres` | Base de métadonnées d'Airflow |
| `minio` | Stockage objet compatible S3 : le data lake (API sur le port 9000, console sur le port 9001) |
| `airflow-init` | Migre la base Airflow et crée l'utilisateur de l'interface, puis s'arrête |
| `airflow-apiserver` | Interface web et API d'Airflow (port 8080) |
| `airflow-scheduler` | Planifie et **exécute** les tâches (LocalExecutor). Spark tourne ici en mode local |
| `airflow-dag-processor` | Analyse les fichiers de DAG |

Tous les services Airflow utilisent la même image, construite à partir du [Dockerfile](Dockerfile) : image officielle `apache/airflow:3.4.1-python3.12`, à laquelle s'ajoutent Java 17, PySpark, le connecteur S3A et DuckDB. L'image est construite et exécutée **sans root**, avec l'utilisateur `airflow`.

**Organisation du data lake (bucket `datalake`)**

```
bronze/
  source=chicago_taxi/year=2025/month=01/
    part-000.csv … part-008.csv        # pages brutes de l'API
    _manifest.json                     # requête, volumes, liste des fichiers
  source=chicago_community_areas/
    community_areas.csv                # référentiel des 77 zones de Chicago
silver/
  chicago_taxi/trips/year=2025/month=1/*.parquet
  chicago_taxi/trips_quarantine/year=2025/month=1/*.parquet
gold/
  chicago_taxi/daily_revenue/year=2025/month=1/*.parquet
  chicago_taxi/daily_trip_duration/…
  chicago_taxi/top_pickup_zones/…
  chicago_taxi/payment_type_summary/…
quality/
  chicago_taxi/year=2025/month=01/
    bronze_validation.json  silver_metrics.json  gold_metrics.json  quality_report.json
```

## 3. Les couches et les étapes du pipeline

### Étape 1 : `extract_to_bronze` (Bronze, données brutes)

Code : [src/taxi_pipeline/ingestion/](src/taxi_pipeline/ingestion/)

1. Compte les courses de la période via l'API (`count(*)`), ce qui donne le volume attendu.
2. Supprime la partition Bronze du mois si elle existe déjà (idempotence).
3. Télécharge les pages au format CSV, triées par `trip_start_timestamp, trip_id`. Chaque page est écrite **en streaming** dans un fichier temporaire (jamais entièrement en mémoire), envoyée dans MinIO (`part-NNN.csv`), puis supprimée du disque local.
4. Compare le nombre de lignes extraites au volume attendu. En cas d'écart, la tâche échoue au lieu de perdre des lignes en silence.
5. Écrit `_manifest.json` **en dernier**. Ce fichier sert de marqueur de complétude et assure la traçabilité : il contient la requête SoQL, la période, le volume source, les fichiers et la date d'extraction.
6. Télécharge le référentiel des zones (`community_areas.csv`), utilisé en Gold.

Les valeurs métier ne sont jamais modifiées : les fichiers sont les réponses CSV de l'API, telles quelles.

**Pagination.** Le pipeline utilise une pagination *par clé* (keyset) plutôt que `$offset`. Chaque page reprend juste après le dernier couple `(trip_start_timestamp, trip_id)` reçu :

```
$where = trip_start_timestamp >= '2025-01-01T00:00:00' AND trip_start_timestamp < '2025-02-01T00:00:00'
         AND (trip_start_timestamp > '<dernier ts>' OR (trip_start_timestamp = '<dernier ts>' AND trip_id > '<dernier id>'))
$order = trip_start_timestamp,trip_id
$limit = 50000
```

Les horodatages de la source sont arrondis au quart d'heure, donc des milliers de courses partagent le même `trip_start_timestamp`. `trip_id` (clé primaire du dataset) départage ces égalités, ce qui garantit un ordre total et stable. Contrairement à `$offset`, ce découpage ne dépend pas de la position des lignes : il reste correct même si des lignes sont ajoutées pendant l'extraction. Lors de la conception, une page obtenue par clé a été comparée à la même page obtenue par `$offset` : les deux étaient identiques.

**Erreurs réseau.** En cas d'erreur de connexion (y compris DNS), de timeout, de réponse tronquée, de code 429 ou 5xx, le client réessaie avec un délai exponentiel (5 s, 10 s, 20 s…). Les erreurs 4xx (requête invalide) échouent immédiatement. Au niveau Airflow, la tâche a en plus 3 retries.

### Étape 2 : `validate_bronze`

Code : [src/taxi_pipeline/quality/checks.py](src/taxi_pipeline/quality/checks.py)

Ce contrôle léger tourne avant de lancer Spark :
- le manifeste existe, sinon l'extraction est incomplète ;
- les fichiers présents correspondent exactement au manifeste (noms et tailles) ;
- l'en-tête de chaque CSV contient les 23 colonnes attendues (seuls les premiers octets sont lus) ;
- le total des lignes est cohérent.

Le résultat est écrit dans `quality/…/bronze_validation.json`.

### Étape 3 : `transform_to_silver` (Silver, données nettoyées)

Code : [src/taxi_pipeline/processing/silver.py](src/taxi_pipeline/processing/silver.py)

1. **Lecture avec schéma explicite** : toutes les colonnes sont lues comme du texte, et Spark vérifie que l'en-tête correspond au schéma (`enforceSchema=false`). Le typage est fait ensuite explicitement, ce qui permet de **détecter** les valeurs non convertibles au lieu de les transformer en `null` sans le savoir.
2. **Nettoyage** : espaces supprimés, chaînes vides converties en `null`.
3. **Typage** :
   - horodatages en `TIMESTAMP_NTZ` : la source est en heure locale de Chicago, sans fuseau, donc aucune conversion implicite ;
   - montants en `DECIMAL(12,2)` : pas d'erreurs d'arrondi des flottants sur des valeurs financières ;
   - durée en `BIGINT`, distance et coordonnées en `DOUBLE`, zones en `INT`.
4. **Normalisation des noms** : les noms Silver portent leur unité (`trip_seconds` → `trip_duration_seconds`, `trip_miles` → `trip_distance_miles`, `fare` → `fare_amount`, `trip_total` → `total_amount`…). Les colonnes `*_centroid_location` (format WKT, redondantes avec latitude et longitude) sont abandonnées.
5. **Validation** : chaque ligne reçoit la liste des règles qu'elle enfreint (voir [section 10](#10-règles-de-qualité-des-données)).
6. **Quarantaine** : les lignes rejetées sont écrites dans `trips_quarantine`, avec leurs **valeurs d'origine** et la colonne `rejection_reasons`. Rien n'est supprimé en silence.
7. **Dédoublonnage** sur `trip_id`, la clé métier : une seule ligne est conservée par course, la première dans l'ordre des fichiers Bronze.
8. **Écriture en Parquet**, partitionnée par `year`/`month`. Avec environ 400 000 lignes par mois, des partitions journalières produiraient des dizaines de petits fichiers sans gain réel. La partition mensuelle correspond aussi à l'unité de rechargement du pipeline.
9. **Métriques** (`silver_metrics.json`) : lignes en entrée et en sortie, lignes rejetées par motif, doublons, valeurs nulles des colonnes critiques avant et après nettoyage, revenu total.

### Étape 4 : `aggregate_to_gold` (Gold, tables métier)

Code : [src/taxi_pipeline/processing/gold.py](src/taxi_pipeline/processing/gold.py)

**Définitions métier**

- **Revenu** = `total_amount`, c'est-à-dire le champ source `trip_total` : le montant total payé pour la course (tarif + pourboire + péages + suppléments). Seules les courses valides de Silver sont utilisées. Une course sans `trip_total` ou avec un montant négatif est donc en quarantaine et n'est pas comptée.
- **Durée** = `trip_seconds` de la source. Elle n'est pas recalculée à partir des horodatages, qui sont arrondis au quart d'heure.
- **Date d'une course** = date de `trip_start_timestamp`, en heure locale de Chicago.

| Table | Grain | Colonnes |
|---|---|---|
| `daily_revenue` | jour | `trip_date`, `trip_count`, `total_revenue`, `avg_revenue_per_trip`, `total_fare`, `total_tips` |
| `daily_trip_duration` | jour | `trip_date`, `trip_count`, `avg_duration_minutes`, `median_duration_minutes` (médiane approchée), `avg_distance_miles` |
| `top_pickup_zones` | mois × zone | `pickup_rank`, `pickup_community_area`, `community_area_name`, `trip_count`, `total_revenue`, `avg_revenue_per_trip` |
| `payment_type_summary` | mois × moyen de paiement | `payment_type`, `trip_count`, `trip_share_pct`, `total_revenue`, `revenue_share_pct`, `avg_revenue_per_trip` |

Toutes les tables contiennent aussi les colonnes de partition `year` et `month`.

- `top_pickup_zones` classe **toutes** les zones du mois par nombre de courses. En cas d'égalité, le revenu départage, puis le numéro de zone, ce qui rend le classement déterministe. Le nom de la zone provient d'une jointure avec le référentiel officiel. Les courses sans zone de prise en charge (hors de Chicago ou non renseignée) sont exclues du classement, et leur nombre est indiqué dans `gold_metrics.json`.
- `payment_type_summary` regroupe les moyens de paiement absents sous `Unknown`.

### Étape 5 : `check_data_quality`

Les tables Gold sont relues **avec DuckDB**, un autre moteur que celui qui les a produites, puis rapprochées des métriques Silver :
- nombre de courses identique dans chaque table ;
- revenu total identique, au centime près ;
- nombre de jours plausible pour le mois ;
- classement des zones continu (1..n) ;
- parts des moyens de paiement totalisant 100 % ;
- conservation des lignes : `entrée = valides + rejetées + doublons` ;
- taux de rejet ≤ `max_rejected_ratio` (10 % par défaut).

Le rapport est écrit dans `quality/…/quality_report.json`. Le run échoue si une règle n'est pas respectée.

**Idempotence.** Chaque étape remplace uniquement le mois traité : la partition Bronze est supprimée puis réécrite, et Silver et Gold sont écrits en *dynamic partition overwrite* après suppression explicite de la partition du mois. Relancer le DAG pour un mois donne le même résultat et ne touche pas aux autres mois.

## 4. Choix techniques

| Choix | Justification |
|---|---|
| **Airflow 3** (plutôt que Dagster) | Standard du marché, que l'on retrouve chez la plupart des clients (dont MWAA sur AWS). Le DAG reste un simple enchaînement de tâches : la logique métier vit dans des modules Python testables. |
| **LocalExecutor** | Suffisant pour un pipeline séquentiel sur une machine : pas de Celery ni de Redis à faire tourner. |
| **PySpark 4.3 en mode local** | Spark est imposé par l'énoncé. Le mode local suffit pour quelques centaines de milliers de lignes, et le même code tournerait sans modification sur un cluster (EMR, Glue, Kubernetes). Un cluster standalone n'apporterait ici que de la complexité. |
| **MinIO** (plutôt qu'AWS S3) | Compatible avec l'API S3, gratuit et local. Spark y accède par le connecteur S3A, comme il le ferait sur S3. Passer à AWS se limite à changer l'endpoint et les identifiants. |
| **Parquet** | Format colonnaire, compressé et typé, lisible par Spark, DuckDB, Athena, pandas… Les requêtes analytiques ne lisent que les colonnes utiles. |
| **CSV en Bronze** | La couche brute conserve exactement ce que l'API a renvoyé, ce qui permet de rejouer Silver à l'identique. |
| **DuckDB** | Moteur SQL embarqué qui lit directement le Parquet sur S3/MinIO, sans serveur supplémentaire. Idéal pour exposer et contrôler les tables Gold. |
| **Pagination par clé** | Stable et performante. Voir l'[étape 1](#étape-1--extract_to_bronze-bronze-données-brutes). |
| **Versions** | Airflow 3.4.1, PySpark 4.3.0 (Hadoop 3.5.0), hadoop-aws 3.5.0 avec le bundle AWS SDK v2 2.35.4 (versions déclarées par hadoop-aws), Java 17, DuckDB 2.0.1. Les dépendances Python suivent le fichier de contraintes officiel d'Airflow. |

## 5. Source de données

- **Portail** : Chicago Data Portal, <https://data.cityofchicago.org/>
- **Dataset** : *Taxi Trips (2024-)*, identifiant `ajtu-isnz`, API : `https://data.cityofchicago.org/resource/ajtu-isnz.csv`
- **Pourquoi pas `wrvz-psew`** : le dataset cité dans l'énoncé, *Taxi Trips (2013-2023)*, n'est plus mis à jour depuis février 2024. Les deux datasets ont les mêmes colonnes métier. L'identifiant est configurable (`SODA_DATASET_ID` dans `.env`) pour traiter une période antérieure à 2024.
- **Référentiel des zones** : *Boundaries - Community Areas*, `igwz-8jzy` (colonnes `area_numbe`, `community`).

**Période et volume par défaut : janvier 2025 (mois complet).**

| Information | Valeur |
|---|---|
| Courses en janvier 2025 | 424 927, compté via l'API le 20/12/2026 |
| Unicité de `trip_id` | 424 927 identifiants distincts |
| Taille d'une page de 50 000 lignes | environ 22 Mo de CSV, environ 52 s de téléchargement (mesuré) |
| Extraction complète du mois | 9 fichiers, environ 190 Mo, environ 8 minutes (estimé à partir de la mesure précédente) |

Le dataset est vivant : la ville peut corriger des lignes a posteriori. Le manifeste Bronze enregistre la date d'extraction et le volume source, ce qui permet de tracer exactement ce qui a été chargé.

Pour une démonstration rapide, le paramètre `max_records` limite l'extraction. Les courses sont prises dans l'ordre chronologique, donc `max_records = 100000` ne couvre que les premiers jours de janvier.

## 6. Guide d'exécution sur une nouvelle machine

### Prérequis

- Docker Engine ou Docker Desktop avec **Docker Compose v2** (`docker compose version`) ;
- **8 Go de RAM** alloués à Docker (4 Go minimum) et **10 Go** d'espace disque libre ;
- Git ;
- un accès Internet vers Docker Hub, PyPI, Maven Central, `raw.githubusercontent.com` (fichier de contraintes Airflow) et `data.cityofchicago.org`. Sur un réseau d'entreprise avec proxy ou DNS filtrant, le build de l'image peut échouer.

Aucun Python ni Java n'est nécessaire sur la machine hôte : tout s'exécute dans les conteneurs.

### Étape 1 : récupérer le projet et créer la configuration

```bash
git clone <url-du-repo> chicago-taxi-pipeline
cd chicago-taxi-pipeline
cp .env.example .env            # PowerShell : Copy-Item .env.example .env
```

**Sous Linux uniquement**, pour que les logs Airflow écrits dans `./logs` appartiennent à votre utilisateur :

```bash
mkdir -p logs
sed -i "s/^AIRFLOW_UID=.*/AIRFLOW_UID=$(id -u)/" .env
```

Le fichier `.env` contient tous les paramètres et identifiants, avec des valeurs de développement local. Aucun identifiant n'est écrit en dur dans le code. Les variables principales :

| Variable | Défaut | Rôle |
|---|---|---|
| `AIRFLOW_ADMIN_USER` / `AIRFLOW_ADMIN_PASSWORD` | `airflow` / `airflow` | Connexion à l'interface Airflow |
| `MINIO_ROOT_USER` / `MINIO_ROOT_PASSWORD` | `minioadmin` / `minioadmin123` | Identifiants MinIO, également utilisés par le pipeline |
| `DATALAKE_BUCKET` | `datalake` | Bucket du data lake (créé automatiquement) |
| `SODA_DATASET_ID` | `ajtu-isnz` | Dataset source |
| `SODA_APP_TOKEN` | vide | Jeton d'application SODA optionnel, qui relève les limites de débit |
| `SODA_PAGE_SIZE` | `50000` | Lignes par page d'API |
| `SPARK_DRIVER_MEMORY` | `3g` | Mémoire du driver Spark |

### Étape 2 : construire l'image et démarrer

```bash
docker compose up -d --build
```

Le premier build prend environ 10 à 15 minutes : il télécharge l'image Airflow, Java, PySpark et le bundle AWS SDK (environ 690 Mo). Les builds suivants utilisent le cache.

Vérifiez l'état des services :

```bash
docker compose ps -a
```

Au bout d'une à deux minutes, `airflow-init` doit être `Exited (0)` et tous les autres services `healthy`.

### Étape 3 (optionnelle) : vérifier l'infrastructure

```bash
docker compose exec airflow-scheduler id                       # uid=50000(airflow), pas root
docker compose exec airflow-scheduler python scripts/check_s3a.py
```

`check_s3a.py` écrit puis relit un petit fichier Parquet dans MinIO via Spark et S3A. Il doit afficher `S3A OK: wrote and read back 10 rows`.

### Étape 4 : lancer le pipeline

**Depuis l'interface** : ouvrez <http://localhost:8080> et connectez-vous avec `airflow` / `airflow`. Ouvrez le DAG `chicago_taxi_pipeline` (déjà actif), cliquez sur **Trigger** et ajustez si besoin les paramètres du formulaire :

| Paramètre | Défaut | Description |
|---|---|---|
| `year`, `month` | `2025`, `1` | Mois à traiter |
| `max_records` | vide | Plafond optionnel du nombre de courses extraites (vide = mois complet) |
| `page_size` | `50000` | Lignes par page d'API |
| `max_rejected_ratio` | `0.10` | Taux de rejet maximal accepté par le contrôle final |

**En ligne de commande**, avec les paramètres par défaut :

```bash
docker compose exec airflow-scheduler airflow dags trigger chicago_taxi_pipeline
```

Avec des paramètres (shell bash ou zsh) :

```bash
docker compose exec airflow-scheduler airflow dags trigger chicago_taxi_pipeline \
  --conf '{"year": 2025, "month": 1, "max_records": 100000}'
```

Suivez l'avancement dans la vue *Grid* du DAG. Les logs de chaque tâche affichent les volumes : pages téléchargées, métriques Silver, lignes écrites par table Gold, rapport qualité. Avec le mois complet, comptez environ 8 minutes d'extraction et quelques minutes de traitement Spark.

**Exécuter une étape hors Airflow** : les modules peuvent être lancés seuls, ce qui est pratique pour déboguer.

```bash
docker compose exec airflow-scheduler python -m taxi_pipeline.ingestion.extract --year 2025 --month 1 --max-records 100000
```

### Étape 5 : consulter les résultats

- Les fichiers sont visibles dans MinIO ([section 7](#7-inspecter-les-données-dans-minio)).
- Les tables Gold s'interrogent en SQL ([section 8](#8-requêtes-sql-avec-duckdb)).

### Arrêter et réinitialiser

```bash
docker compose down        # arrête les services, conserve les données
docker compose down -v     # supprime aussi les volumes (base Airflow et data lake)
```

### Dépannage

| Symptôme | Piste |
|---|---|
| Le build échoue sur `lookup … no such host` ou un timeout | Problème DNS ou proxy. Relancez le build, ou configurez un DNS dans Docker (`"dns": ["1.1.1.1", "8.8.8.8"]` dans les paramètres du Docker Engine). |
| `airflow-init` en erreur | `docker compose logs airflow-init`. Vérifiez que `.env` existe et contient toutes les variables. |
| Le DAG n'apparaît pas | `docker compose logs airflow-dag-processor`. Le DAG apparaît en général après environ 30 s. |
| Tâche Spark tuée (`exit code 137`) | Mémoire insuffisante : augmentez la RAM allouée à Docker ou réduisez `SPARK_DRIVER_MEMORY`. |
| `extract_to_bronze` en échec avec HTTP 429 | Limite de débit de l'API : renseignez `SODA_APP_TOKEN` (gratuit sur le portail) ou réduisez `page_size`. |

## 7. Inspecter les données dans MinIO

**Console web** : <http://localhost:9001>, identifiants `minioadmin` / `minioadmin123`, puis le bucket `datalake`.

**En ligne de commande**, avec le client `mc` fourni dans le conteneur MinIO :

```bash
docker compose exec minio sh -c 'mc alias set local http://localhost:9000 "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" >/dev/null && mc ls --recursive --summarize local/datalake'
docker compose exec minio sh -c 'mc alias set local http://localhost:9000 "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" >/dev/null && mc cat local/datalake/quality/chicago_taxi/year=2025/month=01/quality_report.json'
```

## 8. Requêtes SQL avec DuckDB

Le script [scripts/run_sql.py](scripts/run_sql.py) ouvre une connexion DuckDB vers MinIO et crée une vue par table Gold (`daily_revenue`, `daily_trip_duration`, `top_pickup_zones`, `payment_type_summary`), puis exécute les fichiers SQL.

```bash
# toutes les requêtes du dossier sql/
docker compose exec airflow-scheduler python scripts/run_sql.py

# une requête précise
docker compose exec airflow-scheduler python scripts/run_sql.py sql/top_pickup_zones.sql
```

| Fichier | Contenu |
|---|---|
| [sql/daily_revenue.sql](sql/daily_revenue.sql) | Évolution du revenu quotidien et variation par rapport à la veille |
| [sql/average_trip_duration.sql](sql/average_trip_duration.sql) | Durée et distance moyennes par jour de la semaine (moyennes pondérées) |
| [sql/top_pickup_zones.sql](sql/top_pickup_zones.sql) | Top 10 des zones de prise en charge par mois |
| [sql/revenue_by_payment_type.sql](sql/revenue_by_payment_type.sql) | Courses et revenus par moyen de paiement |

Pour écrire vos propres requêtes, ajoutez un fichier `.sql` dans `sql/`. Il pourra utiliser les quatre vues ci-dessus.

## 9. Tests

Les tests unitaires (pytest) portent sur de **petits jeux de données synthétiques**. Ils ne nécessitent ni téléchargement ni infrastructure : seule l'image doit être construite.

```bash
docker compose run --rm --no-deps --user 50000 --entrypoint python airflow-scheduler -m pytest -v
```

`--user 50000` lance les tests avec l'utilisateur `airflow` de l'image. Avec `--entrypoint`, l'entrypoint Airflow ne s'exécute pas et n'enregistre donc pas l'UID choisi dans `AIRFLOW_UID` : sans utilisateur connu, Java n'a pas de dossier personnel et Spark ne démarre pas. Si la stack tourne déjà, `docker compose exec airflow-scheduler python -m pytest -v` fonctionne aussi.

| Fichier | Ce qui est testé |
|---|---|
| [tests/test_ingestion.py](tests/test_ingestion.py) | Construction des requêtes SoQL (bornes du mois, clé de pagination, échappement), lecture des pages CSV, pagination (chaque ligne une seule fois et dans l'ordre malgré des horodatages égaux, respect de `max_records`, arrêt sur une page courte ou vide), retries HTTP (erreurs réseau et 5xx réessayées, 4xx non réessayées, abandon après N tentatives) |
| [tests/test_silver.py](tests/test_silver.py) | Typage, parsing des horodatages sans décalage de fuseau, valeurs vides et non convertibles, chaque règle de rejet, contenu de la quarantaine, dédoublonnage, colonnes de sortie |
| [tests/test_gold.py](tests/test_gold.py) | Calculs des quatre tables Gold : sommes, moyennes et arrondis financiers, médiane, classement et départage des zones, jointure du référentiel, parts des moyens de paiement |
| [tests/test_quality.py](tests/test_quality.py) | Règles du contrôle qualité final (seuil de rejet, conservation des lignes, valeurs nulles interdites) |
| [tests/test_dag.py](tests/test_dag.py) | Chargement du DAG, ordre des tâches, paramètres par défaut |

La validation d'intégration est assurée par le pipeline lui-même : `validate_bronze` et `check_data_quality` contrôlent, à chaque exécution, la cohérence de bout en bout entre l'API, Bronze, Silver et Gold.

## 10. Règles de qualité des données

**Règles de rejet en Silver.** Une ligne qui enfreint au moins une règle part en quarantaine, avec la liste de ses motifs.

| Motif | Règle |
|---|---|
| `missing_trip_id` | `trip_id` absent |
| `missing_or_invalid_trip_start_timestamp` | Début de course absent ou au mauvais format |
| `missing_or_invalid_trip_end_timestamp` | Fin de course absente ou au mauvais format |
| `trip_end_before_start` | Fin antérieure au début |
| `outside_extraction_period` | Début de course hors du mois extrait |
| `unparseable_<colonne>` | Valeur présente mais non numérique |
| `invalid_trip_duration` | `trip_seconds` absent, ≤ 0 ou > 24 h |
| `invalid_trip_distance` | `trip_miles` absent, < 0 ou > 500 miles |
| `missing_total_amount` | `trip_total` absent |
| `negative_amount` | Montant négatif (tarif, pourboire, péages, suppléments ou total) |
| `total_amount_above_limit` | `trip_total` > 1 000 $ |

Valeurs **acceptées** :
- une distance de 0 mile (courses très courtes ou GPS non renseigné) ;
- une zone de prise en charge absente (course hors de Chicago) ;
- un moyen de paiement ou des montants de détail absents, si le total est présent.

Les seuils (24 h, 500 miles, 1 000 $) sont des **choix documentés** pour écarter les valeurs aberrantes. Ce ne sont pas des règles fournies par le métier. Ils sont définis en tête de [silver.py](src/taxi_pipeline/processing/silver.py) et seraient à valider avec l'équipe BI.

**Doublons** : dédoublonnage sur `trip_id`. Les doublons sont comptés dans les métriques mais ne vont pas en quarantaine, car ce ne sont pas des données invalides.

**Contrôles à chaque étape**

| Étape | Contrôles | Rapport |
|---|---|---|
| Extraction | Lignes extraites = lignes annoncées par l'API | logs, `_manifest.json` |
| Bronze | Manifeste présent, fichiers et tailles conformes, 23 colonnes attendues | `bronze_validation.json` |
| Silver | Entrée, sortie, rejets par motif, doublons, valeurs nulles des colonnes critiques | `silver_metrics.json` |
| Gold | Lignes par table, courses sans zone, zones sans nom | `gold_metrics.json` |
| Final | Rapprochement Bronze → Silver → Gold, taux de rejet ≤ seuil | `quality_report.json` |

## 11. Organisation du code

```
.
├── dags/
│   └── chicago_taxi_pipeline.py     # DAG Airflow : orchestration uniquement
├── src/taxi_pipeline/
│   ├── settings.py                  # configuration (variables d'environnement) et chemins du data lake
│   ├── storage.py                   # helpers S3/MinIO (boto3)
│   ├── gold_sql.py                  # connexion DuckDB et vues sur les tables Gold
│   ├── ingestion/
│   │   ├── soda_client.py           # client de l'API SODA : requêtes, streaming, retries
│   │   └── extract.py               # pagination et écriture en Bronze
│   ├── processing/
│   │   ├── spark_session.py         # SparkSession locale configurée pour S3A
│   │   ├── silver.py                # nettoyage, validation, quarantaine, dédoublonnage
│   │   └── gold.py                  # agrégations métier
│   └── quality/
│       └── checks.py                # validation Bronze et contrôles finaux
├── sql/                             # requêtes analytiques DuckDB
├── scripts/
│   ├── run_sql.py                   # exécute les requêtes SQL sur les tables Gold
│   └── check_s3a.py                 # test rapide de l'accès Spark/S3A à MinIO
├── tests/                           # tests unitaires pytest
├── docs/ENONCE.md                   # énoncé du test technique
├── Dockerfile                       # image Airflow + Java + Spark + S3A + DuckDB (sans root)
├── docker-compose.yml
├── requirements.txt
├── pytest.ini
└── .env.example
```

La logique métier est entièrement dans `src/taxi_pipeline`. Le DAG ne fait qu'appeler ces fonctions, qui sont aussi exécutables et testables sans Airflow. Le code `src/` est importé sous le nom de package `taxi_pipeline`, ce qui évite les collisions avec des noms génériques comme `config` ou `processing`.

## 12. Limites connues

- **Extraction séquentielle** : les pages sont téléchargées une par une (environ 8 minutes pour un mois). Le débit dépend de l'API publique.
- **Un mois par exécution** : le DAG traite un mois passé en paramètre. Il n'y a pas de planification mensuelle ni de backfill automatique.
- **Spark local dans le scheduler** : Spark partage les ressources du conteneur Airflow. C'est adapté au volume actuel, mais pas à des dizaines de millions de lignes.
- **Écriture S3A avec le committer par défaut** : sur un stockage objet, le « renommage » final est une copie et n'est pas atomique. C'est acceptable sur MinIO local à ce volume. En production, on utiliserait le committer S3A *magic* ou un format de table (Iceberg, Delta).
- **Image MinIO** : l'image officielle `minio/minio` n'est plus publiée sur Docker Hub. Le projet utilise `bitnamilegacy/minio:2025.4.22`, la même version de MinIO (avril 2025) packagée par Bitnami. Cette image est figée et ne reçoit plus de mises à jour de sécurité : acceptable en local, à remplacer en production par un stockage objet managé (S3, GCS) ou une image maintenue.
- **Identifiants** : le pipeline utilise le compte root de MinIO, ce qui est acceptable en local uniquement.
- **Données vivantes** : une nouvelle extraction du même mois peut différer légèrement si la ville a corrigé des données entre-temps. Le manifeste trace la date et le volume de chaque extraction.
- **Seuils de qualité** : choix techniques raisonnables, non validés par le métier ([section 10](#10-règles-de-qualité-des-données)).
- **Image lourde** : le bundle AWS SDK v2 requis par hadoop-aws pèse environ 690 Mo.
- **Tests** : tests unitaires sur données synthétiques, sans test d'intégration automatisé dans pytest. La cohérence de bout en bout est vérifiée à chaque exécution par les tâches de qualité du DAG.

## 13. Pistes d'amélioration

- **Planification** : DAG `@monthly` piloté par la date logique d'Airflow, backfill de plusieurs mois (dynamic task mapping).
- **Extraction incrémentale** et téléchargement de plusieurs tranches en parallèle (par exemple par jour).
- **Format de table** Apache Iceberg ou Delta Lake : écritures atomiques, *time travel*, évolution de schéma.
- **Qualité** : framework dédié (Great Expectations, Soda Core), historisation des métriques dans une table, alerte sur les dérives de volume.
- **CI GitLab** : lint (ruff), tests, build et scan de l'image à chaque merge request.
- **Supervision** : alertes sur échec (e-mail, Slack, Teams), callbacks Airflow, SLA.
- **Passage sur AWS** :
  - S3 à la place de MinIO ;
  - MWAA ou Airflow sur EKS ;
  - Spark sur EMR Serverless ou Glue ;
  - rôles IAM à la place des clés ;
  - Secrets Manager pour le jeton SODA ;
  - Athena pour exposer Gold en SQL ;
  - CloudWatch pour les logs et les alarmes.
- **Restitution** : tableau de bord (Superset, Metabase, QuickSight) branché sur les tables Gold.
