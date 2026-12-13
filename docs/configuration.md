# Configuration

**Français** · [English](configuration.en.md) · [retour au README](../README.md)

Toutes les variables ont une valeur par défaut. [`.env.example`](../.env.example) les liste toutes.

| Variable | Défaut | Rôle |
|---|---|---|
| `SODA_BASE_URL` | `https://data.cityofchicago.org/resource/wrvz-psew` | Point d'accès SODA du jeu de données |
| `SODA_APP_TOKEN` | vide | Jeton applicatif SODA, facultatif (limite de débit plus haute) |
| `SODA_PAGE_SIZE` | 50000 | Lignes par page (maximum 50 000) |
| `SODA_TIMEOUT_SECONDS`, `SODA_COUNT_TIMEOUT_SECONDS`, `SODA_MAX_ATTEMPTS` | 120, 60, 5 | Délais et nombre de tentatives |
| `POSTGRES_USER`, `POSTGRES_PASSWORD`, `POSTGRES_DB` | airflow | Base de métadonnées Airflow |
| `AIRFLOW_ADMIN_USER`, `AIRFLOW_ADMIN_PASSWORD` | admin, admin | Compte Airflow |
| `AIRFLOW_FERNET_KEY`, `AIRFLOW_WEBSERVER_SECRET_KEY` | valeurs de développement | Chiffrement des connexions et sessions Airflow |
| `MINIO_ROOT_USER`, `MINIO_ROOT_PASSWORD`, `LAKE_BUCKET` | minioadmin, minioadmin, lake | Datalake |
| `SPARK_MASTER`, `SPARK_DRIVER_MEMORY` | `local[*]`, 1g | Master Spark et mémoire du driver pour les tâches silver et gold |
| `ANALYTICS_DB_*`, `BI_DB_USER`, `BI_DB_PASSWORD` | analytics, bi_reader | Base d'exposition et rôle en lecture seule |
| `QUALITY_MAX_REJECT_RATE`, `QUALITY_MAX_DAY_REJECT_RATE` | 0.01, 0.05 | Part maximale de rejets, sur la fenêtre et sur le pire jour |
| `QUALITY_MAX_<CONTRÔLE>_RATE` | voir [la porte de qualité](layers.md#porte-de-qualité) | Part maximale de trajets propres touchés par chaque indicateur, par exemple `QUALITY_MAX_UNKNOWN_PICKUP_RATE` |
| `*_HOST_PORT` | 8080, 9000, 9001, 5433, 8501 | Ports publiés sur 127.0.0.1 |

Les secrets par défaut ne conviennent qu'à un usage local.
