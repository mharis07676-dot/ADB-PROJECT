-- =====================================================================
-- 06_optimize.sql - report sections 3.2 - 3.4
--
--   psql -f sql/06_optimize.sql        (after 02_generate.sql; the whole script ends with ROLLBACK)
--
-- 1. Drops the tuning indexes INSIDE a transaction, so the baseline plans P1-P5 are measured with no
--    tuning index in place (DDL is transactional in PostgreSQL).
-- 2. For every query applies Strategy 1 (an index) and Strategy 2 (not an index: a rewrite, a
--    materialized view or a denormalized table), each inside a SAVEPOINT that is rolled back.
-- 3. Every figure is the MEDIAN OF THREE runs of EXPLAIN (ANALYZE); the first run warms the cache.
--    The full EXPLAIN (ANALYZE, BUFFERS) of each variant is printed once, the summary table last.
-- 4. stats_demo reproduces the stale-histogram experiment of section 3.3.
-- Differences from the report text: P5 asks for a week that exists in the generated data
-- (the generator spans the last ~120 days), not 2026-05-01..2026-05-08.
-- =====================================================================
\set ON_ERROR_STOP on
\pset pager off
-- visibility map + statistics up to date (VACUUM cannot run inside the transaction below)
VACUUM (ANALYZE) backup_job, snapshot, restore_request, protected_database, client;
BEGIN;
SET LOCAL max_parallel_workers_per_gather = 2;

CREATE TEMP TABLE res (q text, variant text, ms numeric, est_rows numeric, act_rows numeric, top_node text);
CREATE FUNCTION pg_temp.measure(p_q text, p_variant text, p_sql text) RETURNS json LANGUAGE plpgsql AS $$
DECLARE j json; t numeric[] := '{}'; i int; r res;
BEGIN
  FOR i IN 1..3 LOOP
    EXECUTE 'EXPLAIN (ANALYZE, FORMAT JSON) ' || p_sql INTO j;
    t := t || (j->0->>'Execution Time')::numeric;
  END LOOP;
  r := ROW(p_q, p_variant,
    round((SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY x) FROM unnest(t) x)::numeric, 2),
    (j->0->'Plan'->>'Plan Rows')::numeric, (j->0->'Plan'->>'Actual Rows')::numeric,
    (j->0->'Plan'->>'Node Type'));
  RETURN row_to_json(r);
END $$;

-- ---------------------------------------------------------------- the five queries
\set P1 'SELECT c.region, count(*) FROM backup_job j JOIN protected_database p USING(database_id) JOIN client c USING(client_id) WHERE j.status=''failed'' GROUP BY c.region'
\set P2 'SELECT database_id, date_trunc(''month'',scheduled_at) m, sum(bytes) FROM backup_job GROUP BY 1,2'
\set P3 'SELECT p.database_id, (SELECT max(scheduled_at) FROM backup_job j WHERE j.database_id=p.database_id AND j.scheduled_at>=''2026-12-01'') FROM protected_database p WHERE p.client_id<=5'
\set P4 'SELECT * FROM restore_request WHERE status=''queued'' ORDER BY requested_at LIMIT 20'
\set P5 'SELECT count(*) FROM snapshot WHERE expires_at BETWEEN ''2026-10-01'' AND ''2026-10-08'''

\echo '#### 0. baseline: every tuning index removed (primary / unique keys remain)'
DROP INDEX idx_job_db_time, idx_snap_job_verified, idx_snap_expires, idx_restore_queue, idx_pdb_client;
SELECT indexrelid::regclass AS remaining_index FROM pg_index WHERE indrelid IN
   ('backup_job'::regclass,'snapshot'::regclass,'restore_request'::regclass,'protected_database'::regclass)
ORDER BY 1;
ANALYZE;

\echo '#### 1. BASELINE plans'
\echo '---- P1'
EXPLAIN (ANALYZE, BUFFERS) :P1;
SELECT pg_temp.measure('P1','baseline', :'P1') AS r \gset
INSERT INTO res SELECT * FROM json_populate_record(null::res, :'r'::json);
\echo '---- P2'
EXPLAIN (ANALYZE, BUFFERS) :P2;
SELECT pg_temp.measure('P2','baseline', :'P2') AS r \gset
INSERT INTO res SELECT * FROM json_populate_record(null::res, :'r'::json);
\echo '---- P3'
EXPLAIN (ANALYZE, BUFFERS) :P3;
SELECT pg_temp.measure('P3','baseline', :'P3') AS r \gset
INSERT INTO res SELECT * FROM json_populate_record(null::res, :'r'::json);
\echo '---- P4'
EXPLAIN (ANALYZE, BUFFERS) :P4;
SELECT pg_temp.measure('P4','baseline', :'P4') AS r \gset
INSERT INTO res SELECT * FROM json_populate_record(null::res, :'r'::json);
\echo '---- P5'
EXPLAIN (ANALYZE, BUFFERS) :P5;
SELECT pg_temp.measure('P5','baseline', :'P5') AS r \gset
INSERT INTO res SELECT * FROM json_populate_record(null::res, :'r'::json);

\echo '#### 2. STRATEGY 1 (an index) and STRATEGY 2 (not an index)'
-- ---- P1
SAVEPOINT s;
CREATE INDEX idx_failed_jobs ON backup_job (database_id) WHERE status = 'failed';
ANALYZE backup_job;
\echo '---- P1 / S1 partial index on failed jobs'
EXPLAIN (ANALYZE, BUFFERS) :P1;
SELECT pg_temp.measure('P1','S1 partial index', :'P1') AS r \gset
ROLLBACK TO s;
INSERT INTO res SELECT * FROM json_populate_record(null::res, :'r'::json);
\set P1b 'SELECT c.region, sum(f.n) FROM (SELECT database_id, count(*) n FROM backup_job WHERE status=''failed'' GROUP BY database_id) f JOIN protected_database p USING(database_id) JOIN client c USING(client_id) GROUP BY c.region'
\echo '---- P1 / S2 rewrite: pre-aggregate before joining'
EXPLAIN (ANALYZE, BUFFERS) :P1b;
SELECT pg_temp.measure('P1','S2 pre-aggregate rewrite', :'P1b') AS r \gset
INSERT INTO res SELECT * FROM json_populate_record(null::res, :'r'::json);

-- ---- P2
SAVEPOINT s;
CREATE INDEX idx_job_db_time_cov ON backup_job (database_id, scheduled_at) INCLUDE (bytes);
ANALYZE backup_job;
\echo '---- P2 / S1 covering index (database_id, scheduled_at) INCLUDE (bytes)'
EXPLAIN (ANALYZE, BUFFERS) :P2;
SELECT pg_temp.measure('P2','S1 covering index', :'P2') AS r \gset
ROLLBACK TO s;
INSERT INTO res SELECT * FROM json_populate_record(null::res, :'r'::json);
SAVEPOINT s;
CREATE MATERIALIZED VIEW mv_monthly AS
  SELECT database_id, date_trunc('month', scheduled_at) m, sum(bytes) AS sum_bytes FROM backup_job GROUP BY 1, 2;
\set P2b 'SELECT database_id, m, sum_bytes FROM mv_monthly'
\echo '---- P2 / S2 materialized view mv_monthly (stale until REFRESH)'
EXPLAIN (ANALYZE, BUFFERS) :P2b;
SELECT pg_temp.measure('P2','S2 materialized view', :'P2b') AS r \gset
ROLLBACK TO s;
INSERT INTO res SELECT * FROM json_populate_record(null::res, :'r'::json);

-- ---- P3
SAVEPOINT s;
CREATE INDEX idx_job_db_time ON backup_job (database_id, scheduled_at DESC);
ANALYZE backup_job;
\echo '---- P3 / S1 index (database_id, scheduled_at DESC)'
EXPLAIN (ANALYZE, BUFFERS) :P3;
SELECT pg_temp.measure('P3','S1 index', :'P3') AS r \gset
ROLLBACK TO s;
INSERT INTO res SELECT * FROM json_populate_record(null::res, :'r'::json);
\set P3b 'SELECT p.database_id, max(j.scheduled_at) FROM protected_database p LEFT JOIN backup_job j ON j.database_id=p.database_id AND j.scheduled_at>=''2026-12-01'' WHERE p.client_id<=5 GROUP BY p.database_id'
\echo '---- P3 / S2 rewrite as outer join + GROUP BY (partition pruning on scheduled_at)'
EXPLAIN (ANALYZE, BUFFERS) :P3b;
SELECT pg_temp.measure('P3','S2 outer-join rewrite', :'P3b') AS r \gset
INSERT INTO res SELECT * FROM json_populate_record(null::res, :'r'::json);

-- ---- P4
SAVEPOINT s;
CREATE INDEX idx_restore_queue ON restore_request (requested_at) WHERE status = 'queued';
ANALYZE restore_request;
\echo '---- P4 / S1 partial index on queued requests'
EXPLAIN (ANALYZE, BUFFERS) :P4;
SELECT pg_temp.measure('P4','S1 partial index', :'P4') AS r \gset
ROLLBACK TO s;
INSERT INTO res SELECT * FROM json_populate_record(null::res, :'r'::json);
SAVEPOINT s;
CREATE TABLE restore_queue AS SELECT * FROM restore_request WHERE status = 'queued';
CREATE INDEX ON restore_queue (requested_at);
ANALYZE restore_queue;
\set P4b 'SELECT * FROM restore_queue ORDER BY requested_at LIMIT 20'
\echo '---- P4 / S2 denormalized restore_queue table (needs triggers to stay current)'
EXPLAIN (ANALYZE, BUFFERS) :P4b;
SELECT pg_temp.measure('P4','S2 restore_queue table', :'P4b') AS r \gset
ROLLBACK TO s;
INSERT INTO res SELECT * FROM json_populate_record(null::res, :'r'::json);

-- ---- P5
SAVEPOINT s;
CREATE INDEX idx_snap_expires ON snapshot (expires_at);
ANALYZE snapshot;
\echo '---- P5 / S1 B-tree on expires_at'
EXPLAIN (ANALYZE, BUFFERS) :P5;
SELECT pg_temp.measure('P5','S1 B-tree', :'P5') AS r \gset
ROLLBACK TO s;
INSERT INTO res SELECT * FROM json_populate_record(null::res, :'r'::json);
SAVEPOINT s;
CREATE MATERIALIZED VIEW mv_expiry_daily AS SELECT expires_at::date AS d, count(*) AS n FROM snapshot GROUP BY 1;
\set P5b 'SELECT sum(n) FROM mv_expiry_daily WHERE d BETWEEN ''2026-10-01'' AND ''2026-10-07'''
\echo '---- P5 / S2 daily-count materialized view'
EXPLAIN (ANALYZE, BUFFERS) :P5b;
SELECT pg_temp.measure('P5','S2 daily-count MV', :'P5b') AS r \gset
ROLLBACK TO s;
INSERT INTO res SELECT * FROM json_populate_record(null::res, :'r'::json);

\echo '#### 3. SUMMARY (median of 3 runs, milliseconds, warm cache)'
SELECT q, variant, ms, est_rows, act_rows, top_node FROM res ORDER BY q, ms DESC;
SELECT q,
       max(ms) FILTER (WHERE variant = 'baseline') AS before_ms,
       max(ms) FILTER (WHERE variant LIKE 'S1%') AS s1_ms,
       max(ms) FILTER (WHERE variant LIKE 'S2%') AS s2_ms
FROM res GROUP BY q ORDER BY q;

-- ---------------------------------------------------------------- stats_demo (3.3)
\echo '#### 4. stale statistics experiment (stats_demo)'
CREATE TABLE stats_demo (id int PRIMARY KEY, status text NOT NULL, payload text) WITH (autovacuum_enabled = false);
INSERT INTO stats_demo SELECT i, 'done', repeat('x', 40) FROM generate_series(1, 100000) i;
UPDATE stats_demo SET status = 'queued' WHERE id <= 5;        -- a handful of queued rows -> they appear in the histogram
CREATE INDEX idx_stats_status ON stats_demo (status);
ANALYZE stats_demo;                                           -- statistics say: almost everything is 'done'
UPDATE stats_demo SET status = 'queued' WHERE id <= 95000;    -- 95,000 rows change, autovacuum off, no ANALYZE
\echo '---- stale statistics'
EXPLAIN (ANALYZE, BUFFERS) SELECT count(payload) FROM stats_demo WHERE status = 'queued';
SELECT pg_temp.measure('stats_demo','stale statistics', 'SELECT count(payload) FROM stats_demo WHERE status = ''queued''') AS r \gset
INSERT INTO res SELECT * FROM json_populate_record(null::res, :'r'::json);
ANALYZE stats_demo;
\echo '---- after ANALYZE'
EXPLAIN (ANALYZE, BUFFERS) SELECT count(payload) FROM stats_demo WHERE status = 'queued';
SELECT pg_temp.measure('stats_demo','after ANALYZE', 'SELECT count(payload) FROM stats_demo WHERE status = ''queued''') AS r \gset
INSERT INTO res SELECT * FROM json_populate_record(null::res, :'r'::json);
SELECT q, variant, ms, est_rows, act_rows, top_node FROM res WHERE q = 'stats_demo';

ROLLBACK;
\echo 'Everything above was rolled back: the tuning indexes are back and no experiment object remains.'
