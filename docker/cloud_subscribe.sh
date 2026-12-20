#!/bin/bash
# Site C bootstrap: subscribe to the primary's row-filtered publication.
# Rows of residency_restricted clients are never sent (see sql/12_replication.sql).
# The replication slot "cloud_sub" is a permanent logical slot owned by Patroni
# (docker/patroni-*.yml, `slots:`), so it is kept - and copied to the standby - across
# failovers. The subscription therefore must not create its own slot.
set -e
SRC="host=haproxy port=5000 dbname=safenest user=safenest password=safenest sslmode=require"
echo "cloud: waiting for the primary, its publication and the cloud_sub slot ..."
until PGCONNECT_TIMEOUT=3 psql "$SRC" -Atc "SELECT count(*) FROM pg_publication WHERE pubname = 'pub_cloud'" 2>/dev/null | grep -q '^1$' \
   && PGCONNECT_TIMEOUT=3 psql "$SRC" -Atc "SELECT count(*) FROM pg_replication_slots WHERE slot_name = 'cloud_sub'" 2>/dev/null | grep -q '^1$'; do
  sleep 3
done
psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -v ON_ERROR_STOP=1 -c \
  "CREATE SUBSCRIPTION cloud_sub CONNECTION '$SRC' PUBLICATION pub_cloud WITH (copy_data = true, create_slot = false, slot_name = 'cloud_sub')"
echo "cloud: subscribed"