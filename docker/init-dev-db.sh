#!/usr/bin/env bash
set -euo pipefail

echo "Initializing isolated Dude Perfect databases..."

psql \
    --username "$POSTGRES_USER" \
    --dbname postgres \
    --set ON_ERROR_STOP=1 \
    --set dev_user="$DB_USER" \
    --set dev_password="$DB_PASSWORD" \
    --set dev_db="$DB_NAME" \
    --set test_user="$TEST_DB_USER" \
    --set test_password="$TEST_DB_PASSWORD" \
    --set test_db="$TEST_DB_NAME" <<'SQL'

CREATE ROLE :"dev_user"
    LOGIN
    PASSWORD :'dev_password'
    NOSUPERUSER
    NOCREATEDB
    NOCREATEROLE
    NOREPLICATION;

CREATE ROLE :"test_user"
    LOGIN
    PASSWORD :'test_password'
    NOSUPERUSER
    NOCREATEDB
    NOCREATEROLE
    NOREPLICATION;

CREATE DATABASE :"dev_db" OWNER :"dev_user";
CREATE DATABASE :"test_db" OWNER :"test_user";

REVOKE ALL ON DATABASE :"dev_db" FROM PUBLIC;
REVOKE ALL ON DATABASE :"test_db" FROM PUBLIC;

REVOKE CONNECT ON DATABASE postgres FROM PUBLIC;
REVOKE CONNECT ON DATABASE template1 FROM PUBLIC;

GRANT CONNECT ON DATABASE :"dev_db" TO :"dev_user";
GRANT CONNECT ON DATABASE :"test_db" TO :"test_user";

SQL

echo "Database initialization complete."
