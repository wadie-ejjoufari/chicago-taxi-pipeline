#!/bin/sh
# Runs once, on the first start of an empty Postgres volume.

# The same Postgres instance hosts two databases:
#   - the Airflow metadata database
#   - the analytics database exposed to the BI team
set -eu

psql -v ON_ERROR_STOP=1 \
     --username "$POSTGRES_USER" \
     --dbname "$POSTGRES_DB" \
     -v analytics_db="$ANALYTICS_DB_NAME" \
     -v analytics_user="$ANALYTICS_DB_USER" \
     -v analytics_password="$ANALYTICS_DB_PASSWORD" <<'EOSQL'
CREATE ROLE :"analytics_user" LOGIN PASSWORD :'analytics_password';
CREATE DATABASE :"analytics_db" OWNER :"analytics_user";
EOSQL
