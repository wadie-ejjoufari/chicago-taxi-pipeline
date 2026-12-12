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
     -v analytics_password="$ANALYTICS_DB_PASSWORD" \
     -v bi_user="$BI_DB_USER" \
     -v bi_password="$BI_DB_PASSWORD" \
     -v airflow_db="$POSTGRES_DB" <<'EOSQL'
CREATE ROLE :"analytics_user" LOGIN PASSWORD :'analytics_password';
CREATE DATABASE :"analytics_db" OWNER :"analytics_user";
CREATE ROLE :"bi_user" LOGIN PASSWORD :'bi_password' NOSUPERUSER NOCREATEDB NOCREATEROLE;
REVOKE ALL ON DATABASE :"analytics_db" FROM PUBLIC;
GRANT CONNECT ON DATABASE :"analytics_db" TO :"analytics_user", :"bi_user";
REVOKE CONNECT ON DATABASE :"airflow_db" FROM PUBLIC;
EOSQL
