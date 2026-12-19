#!/bin/bash
# Fallback if the cloud copy ever has to be rebuilt from scratch (e.g. the slot was lost):
# drop the subscription and the stale slot, empty the cloud copy and subscribe again.
# The copy is made from the (row-filtered) publication, so nothing restricted can appear.
#   docker exec safenest-pg-cloud /resubscribe_cloud.sh
# In a normal failover this is NOT needed: Patroni keeps the permanent slot on the new primary.
set -e
SRC="host=haproxy port=5000 dbname=safenest user=safenest password=safenest sslmode=require"
psql -U safenest -d safenest -v ON_ERROR_STOP=1 <<SQL
ALTER SUBSCRIPTION cloud_sub DISABLE;
ALTER SUBSCRIPTION cloud_sub SET (slot_name = NONE);
DROP SUBSCRIPTION cloud_sub;
TRUNCATE client, protected_database, backup_job, snapshot, restore_request, quota_billing, storage_node CASCADE;
SQL
# drop the stale slot; Patroni re-creates it (it is in the cluster's `slots:` config)
until psql "$SRC" -Atc "SELECT pg_drop_replication_slot('cloud_sub') WHERE EXISTS (SELECT 1 FROM pg_replication_slots WHERE slot_name='cloud_sub' AND NOT active)" >/dev/null 2>&1; do sleep 2; done
sleep 6
exec /docker-entrypoint-initdb.d/99_subscribe.sh