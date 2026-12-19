-- =====================================================================
-- 07_index_study.sql - report sections 3.5 (B+ tree vs hash, height estimate) and 3.6 (index to reject)
--
--   psql -f sql/07_index_study.sql       (after 02_generate.sql; experiment objects are rolled back)
-- =====================================================================
\set ON_ERROR_STOP on
\pset pager off
CREATE EXTENSION IF NOT EXISTS pageinspect;
CREATE EXTENSION IF NOT EXISTS pgstattuple;
VACUUM (ANALYZE) backup_job, snapshot;

\echo '#### 3.5a height / fan-out of the production index (database_id, scheduled_at DESC)'
-- the report's estimate: page 8192 B, ~40 B overhead, entry = 8 B header + 16 B key + 4 B line pointer = 28 B, 90% fill
SELECT floor((8192 - 40) * 0.9 / 28) AS estimated_fanout,
       ceil(1500000 / (floor((8192 - 40) * 0.9 / 28))) AS estimated_leaf_pages_1_5M,
       ceil(125000  / (floor((8192 - 40) * 0.9 / 28))) AS estimated_leaf_pages_one_month;
SELECT c.relname AS partition_index, (bt_metap(c.oid::regclass::text)).level AS btree_level,
       s.leaf_pages, s.internal_pages, s.root_block_no, pg_size_pretty(pg_relation_size(c.oid)) AS size
FROM pg_class c JOIN pg_index i ON i.indexrelid = c.oid
JOIN pg_class t ON t.oid = i.indrelid
CROSS JOIN LATERAL pgstatindex(c.oid::regclass::text) s
WHERE t.relname LIKE 'backup_job\_20%' AND c.relname LIKE 'backup_job\_20%\_database\_id\_scheduled\_at%'
ORDER BY c.relname;
\echo '(level 0 = a single leaf; level 2 = root + one internal level + leaves = 3 levels)'
SELECT 'sum over all partitions' AS scope, sum(s.leaf_pages) AS leaf_pages, sum(s.internal_pages) AS internal_pages,
       pg_size_pretty(sum(pg_relation_size(c.oid))) AS size
FROM pg_class c JOIN pg_index i ON i.indexrelid = c.oid JOIN pg_class t ON t.oid = i.indrelid
CROSS JOIN LATERAL pgstatindex(c.oid::regclass::text) s
WHERE t.relname LIKE 'backup_job\_20%' AND c.relname LIKE 'backup_job\_20%\_database\_id\_scheduled\_at%';

\echo
\echo '#### 3.5b equality lookup on snapshot(checksum): B-tree versus hash'
BEGIN;
SELECT checksum AS probe FROM snapshot OFFSET 400000 LIMIT 1 \gset
CREATE TEMP TABLE res (variant text, ms numeric, buffers text);
CREATE FUNCTION pg_temp.measure(p_variant text, p_sql text) RETURNS json LANGUAGE plpgsql AS $$
DECLARE j json; t numeric[] := '{}'; i int;
BEGIN
  FOR i IN 1..7 LOOP
    EXECUTE 'EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) ' || p_sql INTO j;
    t := t || (j->0->>'Execution Time')::numeric;
  END LOOP;
  RETURN json_build_object('variant', p_variant,
    'ms', round((SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY x) FROM unnest(t) x)::numeric, 3),
    'buffers', 'hit=' || (j->0->'Plan'->>'Shared Hit Blocks') || ' read=' || (j->0->'Plan'->>'Shared Read Blocks'));
END $$;
\set Q 'SELECT * FROM snapshot WHERE checksum = ''':probe''''

SAVEPOINT s;
CREATE INDEX idx_snap_checksum_btree ON snapshot USING btree (checksum);
\echo '---- B-tree'
EXPLAIN (ANALYZE, BUFFERS) :Q;
SELECT pg_temp.measure('btree', :'Q') AS r \gset
SELECT pg_size_pretty(pg_relation_size('idx_snap_checksum_btree')) AS btree_size,
       (bt_metap('idx_snap_checksum_btree')).level AS btree_level \gset
ROLLBACK TO s;
INSERT INTO res SELECT * FROM json_populate_record(null::res, :'r'::json);

SAVEPOINT s;
CREATE INDEX idx_snap_checksum_hash ON snapshot USING hash (checksum);
\echo '---- hash'
EXPLAIN (ANALYZE, BUFFERS) :Q;
SELECT pg_temp.measure('hash', :'Q') AS r \gset
SELECT pg_size_pretty(pg_relation_size('idx_snap_checksum_hash')) AS hash_size \gset
ROLLBACK TO s;
INSERT INTO res SELECT * FROM json_populate_record(null::res, :'r'::json);

SELECT variant, ms AS median_lookup_ms, buffers FROM res ORDER BY variant;
SELECT :'btree_size' AS btree_index_size, :'hash_size' AS hash_index_size, :btree_level AS btree_level_bt_metap;
\echo 'A hash index answers equality only (no range, no ORDER BY); a B-tree serves both.'
\echo 'range query on the hash column cannot use the hash index:'
SAVEPOINT s;
CREATE INDEX idx_snap_checksum_hash ON snapshot USING hash (checksum);
EXPLAIN (COSTS OFF) SELECT count(*) FROM snapshot WHERE checksum > :'probe';
ROLLBACK TO s;
ROLLBACK;

\echo
\echo '#### 3.6 an index we expect to reject: backup_job(status, bytes)'
-- Workload: 100,000 job inserts (one night's worth, x5) versus the occasional "large successful jobs" report.
-- (The report text says "large failed jobs"; in the generated data only successful jobs carry a byte count.)
\set REPORT 'SELECT count(*) FROM backup_job WHERE status = ''success'' AND bytes > 5000000000'
\set INS 'INSERT INTO backup_job (database_id, job_type, status, request_key, scheduled_at, bytes, restricted) SELECT 1 + (g % 20000), ''log'', CASE WHEN g % 10 < 9 THEN ''success'' ELSE ''failed'' END, gen_random_uuid(), now() - interval ''1 hour'' - make_interval(secs => g % 100000), (g * 7919) % 6000000000, false FROM generate_series(1, 100000) g'
BEGIN;
SET LOCAL session_replication_role = replica;
CREATE TEMP TABLE r36 (what text, without_index numeric, with_index numeric);
-- without the index
SELECT clock_timestamp() AS t0 \gset
:INS;
SELECT round(extract(epoch FROM clock_timestamp() - :'t0'::timestamptz) * 1000) AS ins_without \gset
ROLLBACK;
BEGIN;
SET LOCAL session_replication_role = replica;
CREATE TEMP TABLE m (ms numeric);
DO $$ DECLARE j json; BEGIN
  FOR i IN 1..5 LOOP EXECUTE 'EXPLAIN (ANALYZE, FORMAT JSON) SELECT count(*) FROM backup_job WHERE status = ''success'' AND bytes > 5000000000' INTO j;
    INSERT INTO m VALUES ((j->0->>'Execution Time')::numeric); END LOOP; END $$;
SELECT round(percentile_cont(0.5) WITHIN GROUP (ORDER BY ms)::numeric, 1) AS rep_without FROM m \gset
TRUNCATE m;
-- with the index
CREATE INDEX idx_job_status_bytes ON backup_job (status, bytes);
ANALYZE backup_job;
\echo '---- plan of the report query WITH the index'
EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF) :REPORT;
DO $$ DECLARE j json; BEGIN
  FOR i IN 1..5 LOOP EXECUTE 'EXPLAIN (ANALYZE, FORMAT JSON) SELECT count(*) FROM backup_job WHERE status = ''success'' AND bytes > 5000000000' INTO j;
    INSERT INTO m VALUES ((j->0->>'Execution Time')::numeric); END LOOP; END $$;
SELECT round(percentile_cont(0.5) WITHIN GROUP (ORDER BY ms)::numeric, 1) AS rep_with FROM m \gset
SELECT clock_timestamp() AS t0 \gset
:INS;
SELECT round(extract(epoch FROM clock_timestamp() - :'t0'::timestamptz) * 1000) AS ins_with \gset
SELECT pg_size_pretty(sum(pg_relation_size(i.indexrelid))) AS idx_size FROM pg_index i JOIN pg_class ic ON ic.oid = i.indexrelid
 WHERE ic.relname LIKE 'backup_job%status_bytes%' \gset
SELECT 'insert 100,000 rows (ms)' AS measure, :ins_without AS without_index, :ins_with AS with_index,
       round(100.0 * (:ins_with - :ins_without) / :ins_without, 1) || ' % slower' AS delta
UNION ALL SELECT 'report query (ms, median of 5)', :rep_without, :rep_with,
       round(100.0 * (:rep_without - :rep_with) / :rep_without, 1) || ' % faster'
UNION ALL SELECT 'index size (all partitions)', NULL, NULL, :'idx_size';
ROLLBACK;
\echo 'Decision rule from the report: reject if the daily write penalty outweighs the time saved (inserts are the heaviest write path, O1).'
