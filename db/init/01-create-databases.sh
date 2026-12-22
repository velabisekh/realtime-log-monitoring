#!/bin/bash
set -e

psql -v ON_ERROR_STOP=1 \
  --username "$POSTGRES_USER" \
  --dbname postgres <<-EOSQL
    CREATE USER log_monitor_user WITH PASSWORD '${DB_PASSWORD}';
    CREATE DATABASE log_monitoring OWNER log_monitor_user;

    CREATE USER airflow_user WITH PASSWORD '${AIRFLOW_DB_PASSWORD}';
    CREATE DATABASE airflow OWNER airflow_user;
EOSQL
