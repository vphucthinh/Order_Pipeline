#!/bin/bash
# Runs once, when the source database is created.
set -e
psql -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB" -v pw="$DEBEZIUM_PASSWORD" <<'SQL'
\i /docker-entrypoint-initdb.d/schema.sql.txt
-- Debezium's own account: it may only read and follow changes
CREATE ROLE debezium WITH LOGIN REPLICATION PASSWORD :'pw';
GRANT USAGE ON SCHEMA public TO debezium;
GRANT SELECT ON customers, sellers, products, orders, order_items, order_payments TO debezium;
SQL
