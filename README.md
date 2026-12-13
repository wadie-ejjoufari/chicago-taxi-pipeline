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
2. **Regarder** : le [tableau de bord](http://localhost:8501), le DAG dans [Airflow](http://localhost:8080) (`admin` / `admin`), les couches du lac dans la [console MinIO](http://localhost:9001) (`minioadmin` / `minioadmin`).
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

- **Docker** avec **Docker Compose v2.20 ou plus récent** (pour `up --wait`). Testé avec Docker 29 et Compose 2.40 sous Linux x86_64.
- **GNU make**, conseillé mais pas obligatoire (les commandes équivalentes sont données plus bas).
- Environ **8 Go de RAM** et **10 Go de disque** libres pour Docker. Les images font environ 4 Go, et le trimestre occupe environ 760 Mo dans MinIO.
- Un **accès Internet sortant** vers `data.cityofchicago.org` (API SODA), Docker Hub, PyPI et Maven Central au premier build.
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

Durées mesurées depuis un clone neuf, sur une VM Linux de 4 vCPU : 82 s pour construire les images (images de base déjà téléchargées), puis 636 s pour `make run`, dont 541 s de DAG.

Le fichier `.env` est facultatif : chaque variable a une valeur par défaut. Pour changer un port ou un mot de passe, copiez `.env.example` vers `.env` et modifiez-le.

Ensuite :

| Quoi | Où | Identifiants |
|---|---|---|
| Tableau de bord | http://localhost:8501 | aucun |
| Airflow | http://localhost:8080 | `admin` / `admin` |
| Console MinIO (le datalake) | http://localhost:9001 | `minioadmin` / `minioadmin` |
| PostgreSQL, base `analytics` | `localhost:5433`, ou `make psql` | `bi_reader` / `bi_reader` (lecture seule) |

### Autres fenêtres et commandes

```bash
make quick                                  # première semaine de 2023 seulement (~1,5 min)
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
└── ops/quality/{silver,gold}/run_id=…/report.json
```

### Exposition dans PostgreSQL

| Schéma | Contenu | Qui le lit |
|---|---|---|
| `mart` | `dim_zone`, `agg_daily`, `agg_zone_daily`, `agg_hourly`, `agg_payment_daily` (clés primaires, clé étrangère vers `dim_zone`, contraintes CHECK) | le propriétaire `analytics` |
| `ops` | `quality_reports` (rapports silver et gold en jsonb), `publish_runs` | le propriétaire `analytics` |
| `bi` | 9 vues documentées : `daily_kpis`, `zone_daily`, `top_pickup_zones`, `hourly`, `hourly_profile`, `payment_daily`, `silver_quality_runs`, `pipeline_runs`, `data_coverage` | `bi_reader` (lecture seule, uniquement ce schéma) |

Chaque vue et chaque colonne porte un `COMMENT ON` : `\d+ bi.daily_kpis` dans `make psql` affiche les définitions. Le détail des métriques est dans [docs/metrics.md](docs/metrics.md).

## Ce que fait chaque couche

### Bronze : brut, partitionné, non modifié

Pour chaque jour, la tâche :

1. interroge `count(*)` ;
2. télécharge les pages CSV telles que l'API les renvoie dans un préfixe `attempt=<id>`, en vérifiant l'en-tête de chaque page ;
3. compare le total au `count(*)` ;
4. écrit `_manifest.json` en dernier : clés, nombre de lignes, octets et SHA-256 de chaque page, plus la requête source ;
5. supprime seulement ensuite les tentatives précédentes.

Un jour déjà présent est sauté, sauf avec `force_download`. Même dans ce cas, les données valides ne sont jamais supprimées avant que leur remplaçante soit complète.

### Silver : typé, dédupliqué, contrôlé

Spark relit uniquement les fichiers listés dans les manifestes, avec un schéma explicite et `FAILFAST`.

- **Typage strict** : horodatages en `TIMESTAMP_NTZ` (heure locale de Chicago), entiers et montants validés par expression régulière avant conversion. `"7.6"` ne devient pas `7`, `"47.004"` n'est pas arrondi : ces valeurs sont rejetées. Montants en `decimal(10,2)`.
- **Rejets** vers une table dédiée, avec la liste des raisons et la ligne brute :
  - identifiant ou début manquant ;
  - valeur illisible ;
  - début hors du jour de la partition ;
  - montant négatif ;
  - doublon de `trip_id`. Le départage est déterministe : la tentative la plus ancienne, puis le fichier, puis le hash de la ligne.
- **Indicateurs de qualité** conservés sur les lignes propres, sans les écarter :
  - durée de 1 s à 6 h ;
  - distance de plus de 0 à 100 miles ;
  - fin après le début ;
  - vitesse de 80 mph au plus ;
  - montant d'au moins 1 000 USD ;
  - total cohérent avec ses composantes ;
  - zone de prise en charge connue.
- **Réconciliation** : pour chaque jour, bronze = propres + rejetées. Sinon la tâche échoue, après avoir écrit son rapport.

### Porte de qualité

La tâche `check_quality` relit le rapport silver, sans Spark, et compare chaque taux à une limite. Si une limite est dépassée, le run échoue avant gold : rien n'est publié. Le rapport de la porte (`ops/quality/gate/…`) liste chaque contrôle, sa valeur, sa limite et son résultat. Il est publié dans `ops.quality_reports`, et son statut apparaît dans `bi.pipeline_runs` et sur le tableau de bord.

| Contrôle | Ce qui est mesuré | Q1 2023 | Limite par défaut |
|---|---|---|---|
| `reject_rate` | lignes rejetées / lignes bronze, sur la fenêtre | 0 % | 1 % |
| `worst_day_reject_rate` | le même taux, sur le pire jour | 0 % | 5 % |
| `invalid_duration` | trajets propres de durée manquante, nulle ou de plus de 6 h | 2,07 % | 5 % |
| `invalid_distance` | distance manquante, nulle ou de plus de 100 miles | 10,67 % | 20 % |
| `invalid_end` | fin manquante ou avant le début | 0,003 % | 1 % |
| `implausible_speed` | plus de 80 mph | 0,08 % | 1 % |
| `amount_outlier` | course ou total d'au moins 1 000 USD | 0,002 % | 0,1 % |
| `inconsistent_amount` | total différent de la somme de ses composantes | 27,06 % | 40 % |
| `unknown_pickup` | zone de prise en charge inconnue | 6,06 % | 15 % |

Chaque limite est au moins deux fois au-dessus de la valeur de Q1 : la porte détecte une source qui se dégrade, pas le bruit normal. Chacune se règle par variable d'environnement (voir [Configuration](#configuration)). Pour explorer une autre période sans être bloqué, `make run QUALITY=warn` (ou le paramètre `enforce_quality_gate=false`) journalise les dépassements, marque la porte `warned` et laisse le run continuer.

### Gold : marts métier

| Table | Grain | Contenu |
|---|---|---|
| `agg_daily` | jour | trajets, revenu (somme de `trip_total`), revenu hors valeurs aberrantes, composantes, revenu par trajet, durée et distance moyennes, compteurs d'exclusions |
| `agg_zone_daily` | jour × zone de prise en charge | mêmes métriques, rang parmi les zones connues, part du jour, ligne `Unknown` |
| `agg_hourly` | jour × heure | mêmes métriques |
| `agg_payment_daily` | jour × moyen de paiement | mêmes métriques |
| `dim_zone` | zone | les 77 *community areas* officielles, issues du jeu de données de la Ville |

Toutes les tables partagent une seule définition des métriques. Les moyennes de durée et de distance n'utilisent que les trajets valides pour ce critère. Avant publication, chaque table est comparée à silver, jour par jour : mêmes trajets, même revenu au centime près, aucune clé en double.

### Exposition

La publication relit le gold de la fenêtre avec `pyarrow`, sans Spark. Elle écrit ensuite dans PostgreSQL en **une seule transaction**, sous verrou consultatif :

1. DDL idempotent ;
2. détection de dérive de colonnes ;
3. `dim_zone` en upsert ;
4. pour chaque mart, `DELETE` puis `INSERT` des jours de la fenêtre seulement, puis vérification des lignes, trajets et revenus stockés ;
5. recréation des vues `bi` et des droits ;
6. enregistrement des rapports de qualité et du run.

La moindre erreur annule tout.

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
| **Publication avec pyarrow** plutôt que Spark JDBC | Une seule transaction pour toutes les tables, ce que Spark JDBC ne permet pas. Pas de JVM, environ 2 s. | Les marts doivent tenir en mémoire, ce qui est le cas : ils grandissent avec le nombre de jours, pas de trajets. |
| **Tables Postgres décrites en Python** | Une seule source pour DDL, INSERT et détection de dérive. Un test vérifie qu'elles correspondent aux colonnes Parquet. | Pas d'outil de migration : une dérive est détectée et bloque la publication, mais doit être migrée à la main. |
| **Streamlit** pour le tableau de bord | Léger, en Python, connecté aux vues `bi` comme n'importe quel outil BI. | Ce n'est pas un outil BI d'entreprise. Superset ou Metabase se brancheraient sur les mêmes vues. |
| **Code installé dans les images** (paquet `taxi_pipeline`, DAG, tableau de bord) | Images autonomes, qui tournent sans le dépôt à côté. | Chaque modification du code demande une reconstruction ; `make up` et `make run` la lancent, en quelques secondes grâce au cache. |
| **Versions figées** : images par empreinte (digest), paquets, jars vérifiés par SHA-256, contraintes Airflow, arbre de dépendances du tableau de bord verrouillé | Builds reproductibles, `pip check` propre. | Les mises à jour sont manuelles : changer la version, reconstruire, relancer les tests. |
| **CI GitHub Actions** avec les commandes locales | La CI lance `make lint`, `make test` et `make quick`, exactement ce que lance un relecteur. | Les images sont reconstruites à chaque run, et le job de bout en bout dépend de la disponibilité de l'API SODA. |

## Ce que révèlent les données

- **O'Hare** est la 2ᵉ zone en nombre de prises en charge, mais la 1ʳᵉ en revenu : environ un tiers du revenu du trimestre, avec des trajets longs vers l'aéroport. Near North Side est la zone la plus active 68 jours sur 90.
- **Un écart constant de 0,50 USD** : pour environ 27 % des trajets, `trip_total` dépasse fare + tips + tolls + extras d'exactement 0,50 USD, presque toujours avec un paiement par carte ou mobile. Aucune colonne ne porte ce montant. Le revenu utilise `trip_total`, donc l'inclut. L'indicateur `is_amount_consistent` signale ces trajets.
- **Environ 11 % des trajets déclarent 0 mile.** Ils comptent dans les trajets et le revenu, pas dans la distance moyenne.
- **Les pourboires en espèces ne sont presque jamais saisis** : le ratio pourboire/course vaut 0,001 en espèces contre 0,225 par carte. Il faut donc le lire par moyen de paiement.
- **6 % des trajets n'ont pas de zone de prise en charge** (87 594), mais ils pèsent 9 % du revenu. Ils restent comptés dans une ligne `Unknown` plutôt que d'être écartés.
- **Heure locale sans fuseau** : le 2023-03-12 (passage à l'heure d'été) n'a pas de 2 h du matin, donc ce jour-là `agg_hourly` compte 23 lignes.
- **Aucun rejet sur Q1 2023** : la source est bien formée sur cette période. Les problèmes de qualité apparaissent dans les indicateurs, pas dans les rejets.
- **Pic de demande entre 16 h et 18 h** en semaine. La courbe du week-end est plus plate et plus tardive.

## Tests et qualité du code

- `make test` lance **210 tests** dans un projet Compose isolé (`chicago-taxi-test`). Celui-ci démarre son propre PostgreSQL sur un port aléatoire et se supprime à la fin, sans toucher la stack principale. Les tests couvrent :
  - unitaires : réglages, client SODA (matrice de nouvelles tentatives), bronze avec un stockage en mémoire, porte de qualité, déclencheur ;
  - Spark : chaque raison de rejet, chaque indicateur, le départage des doublons, la frontière de minuit, la réconciliation, les marts, le job gold sur un vrai système de fichiers ;
  - PostgreSQL : publication, rollback, dérive de schéma, vues documentées, droits de `bi_reader`, requêtes du tableau de bord ;
  - intégrité du DAG.
- Les tests silver ont été vérifiés par mutation : chaque bug introduit volontairement dans les règles de typage, de rejet et de réconciliation fait échouer le test correspondant.
- `make lint` : ruff (pycodestyle, pyflakes, isort, bugbear, pyupgrade, simplify) et formatage.
- **CI GitHub Actions**, à chaque pull request et sur main : lint et validation Compose, puis la suite de tests dans l'image, puis `make quick` de bout en bout contre l'API réelle, avec vérification des données publiées et du tableau de bord.
- L'historique Git est découpé en petits commits, intégrés par pull requests.

## Configuration

Toutes les variables ont une valeur par défaut. [`.env.example`](.env.example) les liste toutes.

| Variable | Défaut | Rôle |
|---|---|---|
| `SODA_APP_TOKEN` | vide | Jeton applicatif SODA, facultatif (limite de débit plus haute) |
| `SODA_PAGE_SIZE` | 50000 | Lignes par page (maximum 50 000) |
| `SODA_TIMEOUT_SECONDS`, `SODA_COUNT_TIMEOUT_SECONDS`, `SODA_MAX_ATTEMPTS` | 120, 60, 5 | Délais et nombre de tentatives |
| `POSTGRES_USER`, `POSTGRES_PASSWORD`, `POSTGRES_DB` | airflow | Base de métadonnées Airflow |
| `AIRFLOW_ADMIN_USER`, `AIRFLOW_ADMIN_PASSWORD` | admin, admin | Compte Airflow |
| `AIRFLOW_FERNET_KEY`, `AIRFLOW_WEBSERVER_SECRET_KEY` | valeurs de développement | Chiffrement des connexions et sessions Airflow |
| `MINIO_ROOT_USER`, `MINIO_ROOT_PASSWORD`, `LAKE_BUCKET` | minioadmin, minioadmin, lake | Datalake |
| `ANALYTICS_DB_*`, `BI_DB_USER`, `BI_DB_PASSWORD` | analytics, bi_reader | Base d'exposition et rôle en lecture seule |
| `QUALITY_MAX_REJECT_RATE`, `QUALITY_MAX_DAY_REJECT_RATE` | 0.01, 0.05 | Part maximale de rejets, sur la fenêtre et sur le pire jour |
| `QUALITY_MAX_<CONTRÔLE>_RATE` | voir [la porte de qualité](#porte-de-qualité) | Part maximale de trajets propres touchés par chaque indicateur, par exemple `QUALITY_MAX_UNKNOWN_PICKUP_RATE` |
| `*_HOST_PORT` | 8080, 9000, 9001, 5433, 8501 | Ports publiés sur 127.0.0.1 |

Les secrets par défaut ne conviennent qu'à un usage local.

## Ce que j'aurais fait avec plus de temps

1. **Passer à Airflow 3**, et à Spark 4 dans la foulée, avant la fin de maintenance de la branche 2.x. Il faudrait revalider le déclencheur (API v2) et les tests de reprise.
2. **Une CI plus rapide et plus large** : cache des images entre les runs, et un run nocturne de bout en bout sur une fenêtre plus longue.
3. **Secrets et ressources** : des secrets gérés (Docker secrets, Vault) plutôt que `.env` avec des valeurs par défaut, et des limites de mémoire et de CPU par service.
4. **Une porte de qualité plus fine** : contrôler aussi les indicateurs jour par jour (aujourd'hui seuls les rejets le sont), comparer chaque jour à une moyenne glissante plutôt qu'à un seuil fixe, et alerter sur un simple avertissement.
5. **Delta Lake ou Iceberg** pour silver et gold : écritures atomiques, historique, `MERGE`.
6. **Planification incrémentale** : un run quotidien sur J-1 avec rattrapage, plutôt que des fenêtres déclenchées à la main.
7. **Migrations de schéma** (Alembic ou sqitch) au lieu de la détection de dérive seule.
8. **Observabilité** : métriques StatsD vers Prometheus, alertes sur échec, et fraîcheur des données suivie à partir de `bi.data_coverage`.
9. **Plus de données métier** : zones de dépose, matrices origine-destination, compagnies, météo jointe pour expliquer la demande.
10. **Tester sur macOS et arm64** (Docker Desktop). Tout a été validé sous Linux x86_64 ; l'image est conçue pour être indépendante de l'architecture, mais ce n'est pas vérifié.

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
├── docker/                         images Airflow et dashboard, init Postgres et MinIO
├── docs/metrics.md                 définition des métriques et pièges des données
├── tests/                          210 tests (unitaires, Spark, Postgres, DAG)
├── docker-compose.yml, Makefile, pyproject.toml, .env.example
```
