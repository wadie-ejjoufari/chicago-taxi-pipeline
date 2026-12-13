# Chicago Taxi Trips : pipeline médaillon

**Français** · [English](README.en.md)

[![ci](https://github.com/wadie-ejjoufari/chicago-taxi-pipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/wadie-ejjoufari/chicago-taxi-pipeline/actions/workflows/ci.yml)

Pipeline de données de bout en bout sur le jeu de données public [Chicago Taxi Trips](https://data.cityofchicago.org/Transportation/Taxi-Trips-2013-2023-/wrvz-psew). Il télécharge les trajets depuis l'API SODA, les dépose dans un datalake S3 (MinIO) en couches bronze, silver et gold avec PySpark, puis expose les agrégats dans PostgreSQL et un tableau de bord Streamlit. L'orchestration est assurée par Airflow et tout tourne en local avec Docker Compose.

Par défaut, le pipeline traite le **premier trimestre 2023** : 1 446 439 trajets, 36,95 M USD de revenus, réconciliés à chaque couche. Sur une VM de 4 vCPU, le DAG complet prend environ 9 minutes, dont 5 de téléchargement.

<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="docs/img/dashboard-dark.png">
    <img src="docs/img/dashboard-light.png" alt="Tableau de bord Streamlit sur le T1 2023 : indicateurs clés, trajets et revenu par jour, top 10 des zones, moyens de paiement, profil horaire et qualité des données" width="760">
  </picture>
  <br>
  <em>Le tableau de bord (http://localhost:8501) après <code>make run</code> sur le T1 2023.</em>
</p>

## Pour le relecteur

1. **Lancer** : `make run` traite Q1 2023 en environ 12 minutes la première fois (build, téléchargement, traitement). `make quick` traite une seule semaine, en environ 4 minutes depuis zéro.
2. **Regarder** : le [tableau de bord](http://localhost:8501), le DAG dans [Airflow](http://localhost:8080) (`admin` / `admin`), les couches du lac dans la [console MinIO](http://localhost:9001) (`minioadmin` / `minioadmin`), et les vues `bi` depuis DBeaver ([paramètres de connexion](#se-connecter-à-postgresql)).
3. **Lire** : [les choix techniques et leurs arbitrages](#choix-techniques-et-arbitrages), [ce qui a été testé en cas de panne](#fiabilité--re-run-reprise-réconciliation), et [la définition de chaque KPI](docs/metrics.md).

## Sommaire

1. [Prérequis](#prérequis)
2. [Lancement pas à pas](#lancement-pas-à-pas)
3. [Données : période et téléchargement](#données--période-et-téléchargement)
4. [Architecture](#architecture)
5. [Ce que fait chaque couche](#ce-que-fait-chaque-couche)
6. [Fiabilité : re-run, reprise, réconciliation](#fiabilité--re-run-reprise-réconciliation)
7. [Choix techniques et arbitrages](#choix-techniques-et-arbitrages)
8. [Ce que révèlent les données](#ce-que-révèlent-les-données)
9. [Tests et qualité du code](#tests-et-qualité-du-code)
10. [Configuration](#configuration)
11. [Ce que j'aurais fait avec plus de temps](#ce-que-jaurais-fait-avec-plus-de-temps)
12. [Organisation du dépôt](#organisation-du-dépôt)

## Prérequis

- **Docker** avec **Docker Compose v2.20 ou plus récent** (pour `up --wait`). Testé avec Docker 29 et Compose 2.40.
- **GNU make**, conseillé mais pas obligatoire (les commandes équivalentes sont données plus bas).
- Environ **8 Go de RAM** et **10 Go de disque** libres pour Docker. Les images font environ 4 Go, et le trimestre occupe environ 760 Mo dans MinIO.
- Un **accès Internet sortant** vers `data.cityofchicago.org` (API SODA), et, au premier build, Docker Hub, PyPI, Maven Central (ou son miroir Google), GitHub (le fichier de contraintes Airflow) et les miroirs de paquets Debian.
- Ports libres sur `127.0.0.1` : 8080 (Airflow), 9000 et 9001 (MinIO), 5433 (PostgreSQL), 8501 (tableau de bord). Chacun se change dans `.env`.

Aucun Python n'est nécessaire sur la machine hôte : le déclencheur tourne dans un conteneur.

## Lancement pas à pas

```bash
git clone https://github.com/wadie-ejjoufari/chicago-taxi-pipeline.git
cd chicago-taxi-pipeline
make run
```

`make run` :

1. construit les images et démarre la stack (`docker compose up -d --build --wait`) en attendant que chaque service soit sain ;
2. attend que l'API Airflow réponde, refuse de continuer si un DAG ne s'importe pas, puis déclenche `chicago_taxi_pipeline` sur Q1 2023 ;
3. affiche la progression, puis le résumé de chaque étape : lignes bronze, réconciliation silver, porte de qualité, contrôles gold, lignes publiées ;
4. se termine avec le code 0 si le run réussit, 1 s'il échoue (en listant les tâches en échec), 2 en cas de délai dépassé.

Durées mesurées depuis un clone neuf, sur une VM de 4 vCPU : 82 s pour construire les images (images de base déjà téléchargées), puis 636 s pour `make run`, dont 541 s de DAG.

Le fichier `.env` est facultatif : chaque variable a une valeur par défaut. Pour changer un port ou un mot de passe, copiez `.env.example` vers `.env` et modifiez-le.

Ensuite :

| Quoi | Où | Identifiants |
|---|---|---|
| Tableau de bord | http://localhost:8501 | aucun |
| Airflow | http://localhost:8080 | `admin` / `admin` |
| Console MinIO (le datalake) | http://localhost:9001 | `minioadmin` / `minioadmin` |
| PostgreSQL, base `analytics` | `localhost:5433`, depuis un client SQL comme DBeaver | `bi_reader` / `bi_reader` (lecture seule) |

### Se connecter à PostgreSQL

Dans DBeaver (*Nouvelle connexion* → *PostgreSQL*), ou tout client SQL comme pgAdmin, DataGrip ou un outil BI :

| Paramètre | Valeur |
|---|---|
| Hôte | `localhost` |
| Port | `5433` |
| Base | `analytics` |
| Utilisateur / mot de passe | `bi_reader` / `bi_reader` |

Depuis un terminal, `docker compose exec postgres psql -U bi_reader -d analytics` ouvre la même session avec le client `psql` du conteneur. Avec `psql` installé en local : `psql "postgresql://bi_reader:bi_reader@localhost:5433/analytics"`.

Pour commencer :

```sql
SELECT * FROM bi.data_coverage;                        -- jours, trajets et revenu publiés
SELECT * FROM bi.daily_kpis ORDER BY trip_date;        -- une ligne par jour
SELECT * FROM bi.top_pickup_zones LIMIT 10;
```

Chaque vue et chaque colonne porte une description, que DBeaver affiche dans son onglet *Propriétés* et `psql` avec `\d+ bi.daily_kpis`.

L'instance a trois rôles, créés au premier démarrage d'un volume vide :

| Rôle | Mot de passe par défaut | Ce qu'il peut faire | Qui l'utilise |
|---|---|---|---|
| `bi_reader` | `bi_reader` | Lire les 9 vues du schéma `bi` de la base `analytics`. Il ne peut ni lire `mart` ou `ops`, ni écrire, ni se connecter à la base Airflow. | Le tableau de bord, les outils BI, les relecteurs |
| `analytics` | `analytics` | Possède la base `analytics` et ses schémas `mart`, `ops` et `bi` : crée les tables et les vues, et écrit à chaque publication. | La tâche `publish_postgres`, et `make psql` |
| `airflow` | `airflow` | Superutilisateur de l'instance ; possède la base de métadonnées Airflow. | Airflow |

Les mots de passe se changent dans `.env` avant le premier démarrage (voir [configuration](docs/configuration.md)).

### Autres fenêtres et commandes

```bash
make quick                                  # première semaine de 2023 seulement (~2 min une fois les images construites)
make run START=2023-02-01 END=2023-03-01    # n'importe quelle fenêtre, END exclu, 366 jours max
make run FORCE=true                         # re-télécharge les jours bronze déjà présents
make run QUALITY=warn                       # journalise les dépassements de la porte de qualité sans échouer
make test                                   # toute la suite de tests, dans un projet Compose isolé
make lint                                   # ruff check + format --check
make psql                                   # psql sur la base analytics
make logs SERVICE=airflow-scheduler
make down                                   # arrête la stack, garde les données
make clean                                  # arrête la stack et supprime volumes, lac et bases
make help
```

### Sans make

```bash
docker compose up -d --build --wait
docker compose exec airflow-webserver python -m taxi_pipeline.trigger --start 2023-01-01 --end 2023-04-01
```

On peut aussi déclencher le DAG `chicago_taxi_pipeline` depuis l'interface Airflow (bouton *Trigger DAG w/ config*) : ses paramètres sont `start_date`, `end_date` (exclu), `force_download` et `enforce_quality_gate`.

> **Stack créée avant l'ajout du rôle `bi_reader`.** PostgreSQL n'exécute ses scripts d'initialisation que sur un volume vide. Si le tableau de bord ne peut pas se connecter, lancez `make clean` puis `make run`.

## Données : période et téléchargement

- **Période** : du 2023-01-01 inclus au 2023-04-01 exclu (Q1 2023), sur `trip_start_timestamp`. C'est la fenêtre par défaut du DAG et de `make run`.
- **Volume** : 1 446 439 trajets, environ 650 Mo de CSV brut.
- **Le téléchargement fait partie du pipeline** : la tâche `ingest_bronze_day` télécharge chaque jour de la fenêtre, quatre jours en parallèle. Il n'y a donc pas de script séparé à lancer, et le résultat est reproductible : même fenêtre, mêmes lignes, vérifiées contre le `count(*)` de l'API.

Chaque jour correspond à une série de requêtes paginées de cette forme :

```bash
curl -G "https://data.cityofchicago.org/resource/wrvz-psew.csv" \
  --data-urlencode "\$select=trip_id,taxi_id,trip_start_timestamp,trip_end_timestamp,trip_seconds,trip_miles,pickup_census_tract,dropoff_census_tract,pickup_community_area,dropoff_community_area,fare,tips,tolls,extras,trip_total,payment_type,company,pickup_centroid_latitude,pickup_centroid_longitude,pickup_centroid_location,dropoff_centroid_latitude,dropoff_centroid_longitude,dropoff_centroid_location" \
  --data-urlencode "\$where=trip_start_timestamp >= '2023-01-02T00:00:00' AND trip_start_timestamp < '2023-01-03T00:00:00'" \
  --data-urlencode "\$order=trip_start_timestamp,trip_id" \
  --data-urlencode "\$limit=50000" \
  --data-urlencode "\$offset=0"
```

- Le filtre est un intervalle semi-ouvert par jour, donc aucun trajet n'est compté deux fois.
- L'ordre est total (`trip_id` départage), ce qui rend la pagination par `$offset` stable.
- La liste de colonnes est fixe, donc l'en-tête CSV ne varie pas d'une page à l'autre.

Le plus gros jour du trimestre (2023-03-16) compte 22 702 trajets et tient en une page. Une variable `SODA_APP_TOKEN` (facultative) relève la limite de débit de l'API.

## Architecture

```mermaid
flowchart LR
    soda["API SODA<br/>Chicago Taxi Trips"]

    subgraph lake["MinIO · bucket lake"]
        direction LR
        bronze[("bronze<br/>CSV brut par jour<br/>+ manifeste")]
        silver[("silver<br/>Parquet typé, dédupliqué<br/>+ rejets")]
        gate{"porte de<br/>qualité"}
        gold[("gold<br/>marts journaliers<br/>+ dim_zone")]
        reports[("ops/quality<br/>rapports JSON")]
    end

    subgraph pg["PostgreSQL 16 · analytics"]
        direction TB
        mart[("mart<br/>tables gold")]
        opsdb[("ops<br/>rapports, historique des runs")]
        bi[["bi<br/>vues documentées"]]
    end

    subgraph use["Consommateurs"]
        direction TB
        dash["Tableau de bord<br/>Streamlit"]
        sql["SQL / outil BI<br/>rôle bi_reader"]
    end

    soda -- "ingest_bronze_day<br/>1 tâche par jour" --> bronze
    bronze -- "build_silver" --> silver
    silver -- "check_quality" --> gate
    gate -- "build_gold" --> gold
    gold -- "publish_postgres<br/>1 transaction" --> mart
    silver -.-> reports
    gate -.-> reports
    gold -.-> reports
    reports -. "publish_postgres" .-> opsdb
    mart --> bi
    opsdb --> bi
    bi --> dash
    bi --> sql
```

Chaque flèche nommée est une tâche du DAG Airflow `chicago_taxi_pipeline` (Airflow 2.11, LocalExecutor) ; Spark tourne dans les tâches `build_silver` et `build_gold`, en `local[*]`. Les flèches pointillées portent les rapports de qualité.

### Disposition du datalake

```
lake/
├── bronze/taxi_trips/trip_date=2023-01-02/
│   ├── _manifest.json                        écrit en dernier : c'est le point de validation
│   └── attempt=20261212T221500Z-1a2b3c/page-00000.csv
├── silver/taxi_trips/trip_date=2023-01-02/part-….parquet
├── silver/taxi_trips_rejected/trip_date=…/part-….parquet
├── gold/agg_daily/trip_date=…/          gold/agg_zone_daily/trip_date=…/
├── gold/agg_hourly/trip_date=…/         gold/agg_payment_daily/trip_date=…/
├── gold/dim_zone/part-….parquet
└── ops/quality/{silver,gate,gold}/run_id=…/report.json
```

### Exposition dans PostgreSQL

| Schéma | Contenu | Qui le lit |
|---|---|---|
| `mart` | `dim_zone`, `agg_daily`, `agg_zone_daily`, `agg_hourly`, `agg_payment_daily` (clés primaires, une clé unique sur `agg_zone_daily` pour que sa ligne `Unknown` puisse n'avoir aucune zone, une clé étrangère vers `dim_zone`, un CHECK sur l'heure) | le propriétaire `analytics` |
| `ops` | `quality_reports` (rapports silver, porte et gold en jsonb), `publish_runs` | le propriétaire `analytics` |
| `bi` | 9 vues documentées : `daily_kpis`, `zone_daily`, `top_pickup_zones`, `hourly`, `hourly_profile`, `payment_daily`, `silver_quality_runs`, `pipeline_runs`, `data_coverage` | `bi_reader` (lecture seule, uniquement ce schéma) |

Chaque vue et chaque colonne porte un `COMMENT ON` : `\d+ bi.daily_kpis` dans `make psql` affiche les définitions. Le détail des métriques est dans [docs/metrics.md](docs/metrics.md).

## Ce que fait chaque couche

La version courte. Le détail (étapes du manifeste, règles de typage, chaque raison de rejet et chaque indicateur, contrôles et limites de la porte, étapes de la publication) est dans [docs/layers.md](docs/layers.md).

- **Bronze** : CSV brut par jour, tel que l'API le renvoie, vérifié contre `count(*)`. Le manifeste, écrit en dernier, est le point de validation.
- **Silver** : typage strict, rejets avec leurs raisons, dédoublonnage sur `trip_id`, et 7 indicateurs de qualité qui n'écartent jamais une ligne. Chaque jour se réconcilie : bronze = propres + rejetées.
- **Porte de qualité** : 9 taux comparés à des limites fixées nettement au-dessus de leurs valeurs de Q1. Un dépassement arrête le run avant gold.
- **Gold** : 4 marts journaliers et `dim_zone`, chacun vérifié contre silver au centime près.
- **Exposition** : une seule transaction PostgreSQL sous verrou consultatif : toute erreur annule l'ensemble.

## Fiabilité : re-run, reprise, réconciliation

| Situation | Comportement vérifié |
|---|---|
| Relancer la même fenêtre | Les jours bronze présents sont sautés. Silver, gold et Postgres remplacent exactement les partitions de la fenêtre. Mêmes chiffres. |
| Deux fenêtres qui se chevauchent | Seuls les jours de la nouvelle fenêtre sont remplacés, les autres restent intacts. |
| *Clear* d'une seule tâche dans Airflow | Chaque tâche peut être rejouée seule sans erreur. |
| API SODA lente ou en panne | Nouvelles tentatives sur 429, 5xx, coupures réseau et coupures en cours de réponse, avec backoff exponentiel, gigue et `Retry-After`. Échec immédiat sur les autres 4xx. |
| Panne pendant un téléchargement forcé | Le manifeste pointe toujours vers la tentative précédente, complète, donc les données valides restent en place. La tentative inachevée est supprimée à la prochaine ingestion réussie du jour. |
| Taux de rejets ou d'indicateurs anormal | La porte de qualité échoue avant gold, en nommant chaque contrôle dépassé : rien n'est publié. Son rapport est écrit avant l'échec. |
| Lignes perdues entre couches | La tâche échoue (bronze ≠ propres + rejets, ou gold ≠ silver), et le rapport est écrit avant l'échec. |
| Panne au milieu de la publication (testé : planificateur tué alors que les quatre marts étaient déjà réécrits dans la transaction ouverte) | Rollback complet : les lignes publiées sont identiques avant et après. La relance automatique publie ensuite normalement. |
| Planificateur tué en pleine tâche (testé : `kill -9` pendant `build_silver`) | Docker relance le conteneur (`restart: unless-stopped`). Airflow repère la tâche orpheline après environ 5 minutes sans signal de vie et la relance ; le run se termine avec succès. |
| Fenêtre invalide (inversée, vide, plus de 366 jours) | Refusée avant tout traitement. |

Les rapports silver, de la porte et gold sont dans MinIO (`ops/quality/…`) et dans Postgres (`ops.quality_reports`, `bi.silver_quality_runs`, `bi.pipeline_runs`). Le tableau de bord les affiche dans sa section *Data quality*.

## Choix techniques et arbitrages

| Choix | Pourquoi | Ce que ça coûte |
|---|---|---|
| **Airflow 2.11.2**, LocalExecutor | Documentation abondante, TaskFlow, *dynamic task mapping* pour un jour = une tâche, API REST pour le déclencheur. La 2.11 est la dernière 2.x. | La branche 2.x arrive en fin de maintenance : Airflow 3 est la première évolution prévue. LocalExecutor suffit en local, pas pour plusieurs machines. |
| **PySpark 3.5.10 en `local[*]` dans l'image Airflow** | Rien à orchestrer en plus : pas de cluster ni de `docker exec` vers un autre conteneur, et une session Spark par tâche, arrêtée dans un `finally`. Démarrage rapide et robuste. | Le calcul tient sur une machine. Pour passer à un cluster (Spark standalone, Kubernetes, EMR), il suffit de changer `SPARK_MASTER` et de déployer les jars : le code des jobs ne change pas. |
| **MinIO + Parquet** partitionné par `trip_date` | Compatible S3, Parquet est lu partout (Spark, pyarrow, DuckDB). Le partitionnement par jour correspond à l'unité de reprise. | Pas de transactions ACID côté lac : je les remplace par manifeste, suppression puis réécriture des partitions de la fenêtre, et réconciliation. Delta ou Iceberg seraient l'étape suivante. |
| **Bronze en CSV brut**, tel que renvoyé | Vraie donnée brute, rejouable, vérifiable par SHA-256. Aucune conversion avant silver. | Plus volumineux que du Parquet : 644 Mo de CSV contre 112 Mo en silver. Acceptable à cette échelle. |
| **Un jour = une unité** de téléchargement, de reprise et de remplacement | Reprise fine, parallélisme simple, re-run idempotent. | Beaucoup de petites tâches sur de longues fenêtres (limite de 366 jours par run). |
| **Indicateurs plutôt que rejets** pour les valeurs plausibles mais douteuses | Ne jamais perdre un trajet payé, et rendre chaque exclusion visible et comptée. | Chaque KPI doit dire quels trajets il utilise : c'est fait dans [docs/metrics.md](docs/metrics.md) et dans les commentaires SQL. |
| **PostgreSQL + vues `bi` documentées** comme couche d'exposition | Interface SQL standard pour la BI, droits en lecture seule, définitions au plus près des données. | Pas d'API REST. Les vues sont recréées à chaque publication (droits ré-appliqués). |
| **Agrégats dans Postgres, trajets dans le lac** | L'énoncé demande des agrégats prêts à l'emploi, et les quatre marts répondent directement aux questions BI. Silver contient déjà une ligne propre et typée par trajet, en Parquet, lisible avec Spark, pyarrow ou DuckDB. | La BI ne peut pas découper librement en SQL par zone d'arrivée, compagnie ou origine et destination. Une table de faits au niveau du trajet (1,45 M de lignes par trimestre) ou un mart origine-destination serait l'étape suivante. |
| **Publication avec pyarrow** plutôt que Spark JDBC | Une seule transaction pour toutes les tables, ce que Spark JDBC ne permet pas. Pas de JVM, quelques secondes (environ 6 s pour Q1). | Les marts doivent tenir en mémoire, ce qui est le cas : ils grandissent avec le nombre de jours, pas de trajets. |
| **Tables Postgres décrites en Python** | Une seule source pour DDL, INSERT et détection de dérive. Un test vérifie qu'elles correspondent aux colonnes Parquet. | Pas d'outil de migration : une dérive est détectée et bloque la publication, mais doit être migrée à la main. |
| **Streamlit** pour le tableau de bord | Léger, en Python, connecté aux vues `bi` comme n'importe quel outil BI. | Ce n'est pas un outil BI d'entreprise. Superset ou Metabase se brancheraient sur les mêmes vues. |
| **Code installé dans les images** (paquet `taxi_pipeline`, DAG, tableau de bord) | Images autonomes, qui tournent sans le dépôt à côté. | Chaque modification du code demande une reconstruction ; `make up` et `make run` la lancent, en quelques secondes grâce au cache. |
| **Versions figées** : images par empreinte (digest), paquets Python, jars vérifiés par SHA-256, contraintes Airflow, arbre de dépendances du tableau de bord verrouillé ; Java vient de la version Debian de l'image Airflow figée | Builds reproductibles, `pip check` propre. | Les mises à jour sont manuelles : changer la version, reconstruire, relancer les tests. |
| **CI GitHub Actions** avec les commandes locales | La CI lance `make lint`, `make test` et `make quick`, exactement ce que lance un relecteur. | Les images sont reconstruites à chaque run, et le job de bout en bout dépend de la disponibilité de l'API SODA. |

## Ce que révèlent les données

- **O'Hare** est la 2ᵉ zone en nombre de prises en charge, mais la 1ʳᵉ en revenu : environ un tiers du revenu du trimestre, avec des trajets longs vers l'aéroport. Near North Side est la zone la plus active 68 jours sur 90.
- **Un écart constant de 0,50 USD** : pour environ 27 % des trajets, `trip_total` dépasse fare + tips + tolls + extras d'exactement 0,50 USD, presque toujours avec un paiement par carte ou mobile. Aucune colonne ne porte ce montant. Le revenu utilise `trip_total`, donc l'inclut. L'indicateur `is_amount_consistent` signale ces trajets.
- **Environ 11 % des trajets déclarent 0 mile.** Ils comptent dans les trajets et le revenu, pas dans la distance moyenne.
- **Les pourboires en espèces ne sont presque jamais saisis** : le ratio pourboire/course vaut 0,001 en espèces contre 0,225 par carte. Il faut donc le lire par moyen de paiement.
- **6 % des trajets n'ont pas de zone de prise en charge** (87 594), mais ils pèsent 9 % du revenu. Ils restent comptés dans une ligne `Unknown` plutôt que d'être écartés.
- **Heure locale sans fuseau** : le 2023-03-12 (passage à l'heure d'été) n'a pas de 2 h du matin, donc ce jour-là `agg_hourly` compte 23 lignes. Le jour du retour à l'heure d'hiver (en novembre), 1 h du matin regroupe deux heures réelles, et un trajet qui la traverse peut afficher une fin avant son début.
- **Aucun rejet sur Q1 2023** : la source est bien formée sur cette période. Les problèmes de qualité apparaissent dans les indicateurs, pas dans les rejets.
- **Pic de demande entre 16 h et 18 h** en semaine. La courbe du week-end est plus plate et plus tardive.

## Tests et qualité du code

- `make test` lance **213 tests** dans un projet Compose isolé (`chicago-taxi-test`). Celui-ci démarre son propre PostgreSQL sur un port aléatoire et se supprime à la fin, sans toucher la stack principale. Les tests couvrent :
  - unitaires : réglages, client SODA (matrice de nouvelles tentatives), bronze avec un stockage en mémoire, porte de qualité, déclencheur ;
  - Spark : chaque raison de rejet, chaque indicateur, le départage des doublons, la frontière de minuit, la réconciliation, les marts, le job gold sur un vrai système de fichiers ;
  - PostgreSQL : publication, rollback, dérive de schéma, vues documentées, droits de `bi_reader`, requêtes du tableau de bord ;
  - intégrité du DAG.
- Les tests silver ont été vérifiés par mutation : chaque bug introduit volontairement dans les règles de typage, de rejet et de réconciliation fait échouer le test correspondant.
- `make lint` : ruff (pycodestyle, pyflakes, isort, bugbear, pyupgrade, simplify) et formatage.
- **CI GitHub Actions**, à chaque pull request et sur main : lint et validation Compose, puis la suite de tests dans l'image, puis `make quick` de bout en bout contre l'API réelle, avec vérification des données publiées et du tableau de bord.
- L'historique Git est découpé en petits commits, intégrés par pull requests.

## Configuration

Toutes les variables ont une valeur par défaut : [`.env.example`](.env.example) les liste toutes, et [docs/configuration.md](docs/configuration.md) décrit chacune. Les secrets par défaut ne conviennent qu'à un usage local.

## Ce que j'aurais fait avec plus de temps

1. **Passer à Airflow 3**, et à Spark 4 dans la foulée, avant la fin de maintenance de la branche 2.x. Il faudrait revalider le déclencheur (API v2) et les tests de reprise.
2. **Une CI plus rapide et plus large** : cache des images entre les runs, et un run nocturne de bout en bout sur une fenêtre plus longue.
3. **Secrets et ressources** : des secrets gérés (Docker secrets, Vault) plutôt que `.env` avec des valeurs par défaut, et des limites de mémoire et de CPU par service.
4. **Une porte de qualité plus fine** : contrôler aussi les indicateurs jour par jour (aujourd'hui seuls les rejets le sont), comparer chaque jour à une moyenne glissante plutôt qu'à un seuil fixe, et alerter sur un simple avertissement.
5. **Delta Lake ou Iceberg** pour silver et gold : écritures atomiques, historique, `MERGE`.
6. **Planification incrémentale** : un run quotidien sur J-1 avec rattrapage, plutôt que des fenêtres déclenchées à la main.
7. **Migrations de schéma** (Alembic ou sqitch) au lieu de la détection de dérive seule.
8. **Observabilité** : métriques StatsD vers Prometheus, alertes sur échec, et fraîcheur des données suivie à partir de `bi.data_coverage`.
9. **Tableaux de bord interactifs** : une couche gold pensée pour l'exploration, avec une table de faits au niveau du trajet et ses dimensions (zones de prise en charge et de dépose, compagnie, type de paiement, date, heure), plus un mart origine-destination. En plus du filtre de dates actuel, le tableau de bord pourrait alors proposer des filtres sur les zones, la compagnie et le type de paiement, un passage d'un jour à ses zones et à ses heures, et des graphiques qui se filtrent entre eux. La météo jointe aiderait à expliquer la demande.

## Organisation du dépôt

```
├── dags/
│   └── chicago_taxi_pipeline.py    le DAG : plan → bronze × N → silver → porte de qualité → gold → publish
├── src/taxi_pipeline/
│   ├── ingest/                     client SODA (pagination, nouvelles tentatives), bronze (manifeste)
│   ├── silver/                     schéma, typage, rejets, indicateurs, job et réconciliation
│   ├── gold/                       marts, dim_zone (seed CSV), job et contrôles
│   ├── publish/                    tables Postgres, vues bi, publication transactionnelle
│   ├── lake.py, storage.py         remplacement de partitions, rapports, accès S3
│   ├── quality_gate.py             porte de qualité sur le rapport silver
│   ├── settings.py, spark.py       configuration validée, session Spark
│   └── trigger.py                  déclencheur utilisé par make run
├── dashboard/                      application Streamlit et ses requêtes SQL
├── docker/                         images Airflow et dashboard, init Postgres
├── docs/                           détail des couches, configuration, métriques et pièges des données
├── tests/                          213 tests (unitaires, Spark, Postgres, DAG)
├── docker-compose.yml, Makefile, pyproject.toml, .env.example
```
