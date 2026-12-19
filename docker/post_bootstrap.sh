#!/bin/bash
# Called by Patroni once, on the first leader, right after initdb.
# $1 = connection URL of the freshly created cluster (superuser).
# Creates the application role + database and loads the SafeNest schema.
set -e
URL="$1"

psql "$URL" -v ON_ERROR_STOP=1 \
  -c "CREATE ROLE safenest SUPERUSER LOGIN PASSWORD 'safenest'" \
  -c "CREATE DATABASE safenest OWNER safenest"

# same connection, different database. Patroni passes either a key/value string
# ("host=... port=... dbname=postgres user=postgres") or a postgresql:// URL.
DBURL=$(echo "$URL" | sed -e 's#dbname=postgres#dbname=safenest#' \
                          -e 's#/postgres?#/safenest?#' -e 's#/postgres$#/safenest#')
if [ "$DBURL" = "$URL" ]; then
  echo "post_bootstrap: cannot derive the safenest DB connection from: $URL" >&2; exit 1
fi
for f in /sql/01_schema.sql /sql/02_functions.sql /sql/03_security.sql \
         /sql/04_replication.sql /sql/05_reports.sql; do
  echo "post_bootstrap: loading $f"
  psql "$DBURL" -v ON_ERROR_STOP=1 -q -f "$f"
done
