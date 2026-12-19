#!/usr/bin/env bash
# Base backup + point-in-time recovery of the lab PostgreSQL (report section 4.5, evidence E4).
#
#   bash scripts/backup_restore.sh            # needs docker-compose.lab.yml (container safenest-pg-lab)
#
# 1. take a base backup (physical, WAL streamed)           -> duration and size
# 2. commit a GOOD change (node 3: free_slots = 15) and keep committing marker rows
# 3. record the time, then DAMAGE the data (DELETE FROM quota_billing)
# 4. restore the base backup into a NEW data directory, replay archived WAL up to the recorded time,
#    start it as a second server (port 5433) -> recovery time (RTO), data lost (RPO), check values
# The original server keeps running; nothing it holds is touched by the recovery.
set -euo pipefail
C=safenest-pg-lab
export MSYS_NO_PATHCONV=1
sql()   { docker exec -e PGPASSWORD=safenest "$C" psql -U safenest -d safenest -Atq -c "$1"; }
sql2()  { docker exec -e PGPASSWORD=safenest "$C" psql -h 127.0.0.1 -p 5433 -U safenest -d safenest -Atq -c "$1"; }
now()   { date +%s.%N; }
secs()  { awk -v a="$1" -v b="$2" 'BEGIN{printf "%.1f", b-a}'; }
say()   { printf '\n== %s\n' "$*"; }

docker exec -u root "$C" bash -c 'mkdir -p /backup /restore && chown postgres:postgres /backup /restore /wal_archive && rm -rf /backup/base /backup/base_tar /restore/data'

say "0. state before"
sql "SELECT 'node 3 free_slots = ' || free_slots FROM storage_node WHERE node_id = 3"
sql "SELECT 'quota_billing rows = ' || count(*) FROM quota_billing"
sql "SELECT 'database size = ' || pg_size_pretty(pg_database_size('safenest'))"

say "1. base backup"
t0=$(now)
docker exec -u postgres "$C" pg_basebackup -h 127.0.0.1 -U safenest -D /backup/base -Fp -X stream -c fast -P -v 2>&1 | tail -2
t1=$(now)
size=$(docker exec "$C" du -sh /backup/base | cut -f1)
echo "base backup (plain): $(secs $t0 $t1) s, $size"
t0=$(now)
docker exec -u postgres "$C" pg_basebackup -h 127.0.0.1 -U safenest -D /backup/base_tar -Ft -z -X stream -c fast 2>&1 | tail -1 || true
t1=$(now)
echo "base backup (tar + gzip): $(secs $t0 $t1) s, $(docker exec "$C" du -sh /backup/base_tar | cut -f1) compressed"

say "2. a good change, then more commits (marker rows once per second)"
sql "CREATE TABLE IF NOT EXISTS pitr_marker (id serial PRIMARY KEY, ts timestamptz NOT NULL DEFAULT clock_timestamp())"
sql "UPDATE storage_node SET free_slots = 15 WHERE node_id = 3"
for i in 1 2 3 4 5 6 7 8; do sql "INSERT INTO pitr_marker DEFAULT VALUES"; sleep 1; done
last_marker=$(sql "SELECT max(id) FROM pitr_marker")

say "3. record the recovery target, then damage the data"
target=$(sql "SELECT to_char(clock_timestamp(), 'YYYY-MM-DD HH24:MI:SS.US') || '+00'")
echo "recovery target time (just before the damage): $target"
sleep 1
damage_at=$(now)
sql "DELETE FROM quota_billing"
sql "UPDATE storage_node SET free_slots = 0 WHERE node_id = 3"
sql "SELECT 'AFTER DAMAGE: quota_billing rows = ' || count(*) || ', node 3 free_slots = ' || (SELECT free_slots FROM storage_node WHERE node_id = 3) FROM quota_billing"
sql "SELECT pg_switch_wal()" >/dev/null          # make sure every WAL record up to the damage is archived
sleep 3

say "4. point-in-time recovery into a new server"
tr0=$(now)
docker exec -u postgres "$C" bash -c "cp -a /backup/base /restore/data && chmod 700 /restore/data && rm -f /restore/data/postmaster.pid"
docker exec -u postgres "$C" bash -c "cat >> /restore/data/postgresql.auto.conf <<CFG
port = 5433
archive_mode = off
archive_command = ''
restore_command = 'cp /wal_archive/%f %p'
recovery_target_time = '$target'
recovery_target_action = 'promote'
recovery_target_inclusive = true
CFG
touch /restore/data/recovery.signal"
docker exec -u postgres "$C" pg_ctl -D /restore/data -l /restore/recovery.log -w -t 600 start >/dev/null
# wait until recovery has finished and the server accepts writes
for i in $(seq 1 120); do
  r=$(sql2 "SELECT pg_is_in_recovery()" 2>/dev/null || echo x)
  [ "$r" = "f" ] && break; sleep 1
done
tr1=$(now)
echo "recovery finished: server accepts writes again after $(secs $tr0 $tr1) s (RTO target: 5 min)"

say "5. what the recovered server contains"
sql2 "SELECT 'quota_billing rows = ' || count(*) FROM quota_billing"
sql2 "SELECT 'node 3 free_slots = ' || free_slots FROM storage_node WHERE node_id = 3"
rec_marker=$(sql2 "SELECT max(id) FROM pitr_marker")
lost=$(sql2 "SELECT round(extract(epoch FROM (timestamptz '$target' - max(ts)))::numeric, 1) FROM pitr_marker")
echo "last marker recovered: $rec_marker of $last_marker; the newest recovered commit is $lost s older than the target time (data lost, RPO target: 1 min)"
docker exec "$C" bash -c "grep -E 'recovery stopping|recovery target|archive recovery complete|database system is ready' /restore/recovery.log | tail -4"

say "6. repair the original server from the recovered one, then clean up"
docker exec -u postgres "$C" bash -c "pg_dump -h 127.0.0.1 -p 5433 -U safenest -d safenest --data-only -t quota_billing | psql -h 127.0.0.1 -U safenest -d safenest -q" >/dev/null
sql "UPDATE storage_node SET free_slots = 20 WHERE node_id = 3"
echo "original server repaired: quota_billing rows = $(sql 'SELECT count(*) FROM quota_billing'), node 3 free_slots = $(sql 'SELECT free_slots FROM storage_node WHERE node_id = 3')"
docker exec -u postgres "$C" pg_ctl -D /restore/data -m fast stop >/dev/null
docker exec -u root "$C" rm -rf /restore/data /backup/base /backup/base_tar
sql "DROP TABLE IF EXISTS pitr_marker"
