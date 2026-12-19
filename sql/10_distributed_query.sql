-- =====================================================================
-- 10_distributed_query.sql - report section 5.3 (distributed query O9) with postgres_fdw
--
--   psql -f sql/10_distributed_query.sql     (after 02_generate.sql and 09_fragmentation.sql)
--
-- O9: "node 17 failed: for every affected database, its latest verified recovery point".
--   SELECT j.database_id, max(j.scheduled_at) FROM snapshot s JOIN backup_job j USING (job_id, scheduled_at)
--   WHERE s.node_id = 17 AND s.verified GROUP BY j.database_id
-- The three sites are reached through postgres_fdw foreign servers. In this lab the servers are loopback
-- connections to the same instance (schemas lhr / khi / cld), so wall-clock times show the work done, NOT
-- the WAN: the transfer time is computed from the MEASURED byte counts with the report's formula
--     time = round_trips * 0.1 s + bytes * 8 / 100 Mbit/s.
-- Strategy A ships whole fragments, B ships job ids (semijoin) and brings matching rows back,
-- C joins inside each fragment and ships only the result.
-- =====================================================================
\set ON_ERROR_STOP on
\pset pager off
CREATE EXTENSION IF NOT EXISTS postgres_fdw;
DROP SCHEMA IF EXISTS fdw CASCADE;
CREATE SCHEMA fdw;
DO $$
DECLARE s text;
BEGIN
  FOREACH s IN ARRAY ARRAY['lhr','khi','cld'] LOOP
    EXECUTE format('DROP SERVER IF EXISTS srv_%s CASCADE', s);
    EXECUTE format('CREATE SERVER srv_%s FOREIGN DATA WRAPPER postgres_fdw
                    OPTIONS (host %L, port %L, dbname %L, fetch_size %L, use_remote_estimate %L)',
                   s, 'localhost', '5432', current_database(), '10000', 'true');
    EXECUTE format('CREATE USER MAPPING FOR CURRENT_USER SERVER srv_%s OPTIONS (user %L, password %L)', s, 'safenest', 'safenest');
    EXECUTE format('IMPORT FOREIGN SCHEMA %I LIMIT TO (snapshot, backup_job) FROM SERVER srv_%s INTO fdw', s, s);
    EXECUTE format('ALTER FOREIGN TABLE fdw.snapshot RENAME TO snapshot_%s', s);
    EXECUTE format('ALTER FOREIGN TABLE fdw.backup_job RENAME TO backup_job_%s', s);
  END LOOP;
END $$;
-- Planner statistics for the foreign tables come from use_remote_estimate (a remote EXPLAIN).

CREATE TEMP TABLE o9 (strategy text, rows_returned bigint, bytes_moved bigint, round_trips int, lab_ms numeric, est_wan_s numeric);

-- reference answer, computed on the unfragmented catalog
CREATE TEMP TABLE o9_ref AS
SELECT j.database_id, max(j.scheduled_at) AS latest FROM public.snapshot s JOIN public.backup_job j USING (job_id, scheduled_at)
WHERE s.node_id = 17 AND s.verified GROUP BY j.database_id;
SELECT count(*) AS reference_rows FROM o9_ref;

-- ---------------------------------------------------------------- Strategy A: ship whole fragments
DO $$
DECLARE t0 timestamptz := clock_timestamp(); b bigint; rows_out bigint;
BEGIN
  CREATE TEMP TABLE a_snap ON COMMIT DROP AS
    SELECT * FROM fdw.snapshot_lhr UNION ALL SELECT * FROM fdw.snapshot_khi UNION ALL SELECT * FROM fdw.snapshot_cld;
  CREATE TEMP TABLE a_job ON COMMIT DROP AS
    SELECT * FROM fdw.backup_job_lhr UNION ALL SELECT * FROM fdw.backup_job_khi UNION ALL SELECT * FROM fdw.backup_job_cld;
  SELECT (SELECT sum(pg_column_size(x.*)) FROM a_snap x) + (SELECT sum(pg_column_size(x.*)) FROM a_job x) INTO b;
  CREATE TEMP TABLE a_res ON COMMIT DROP AS
    SELECT j.database_id, max(j.scheduled_at) AS latest FROM a_snap s JOIN a_job j USING (job_id, scheduled_at)
    WHERE s.node_id = 17 AND s.verified GROUP BY j.database_id;
  SELECT count(*) INTO rows_out FROM a_res;
  INSERT INTO o9 VALUES ('A ship whole fragments', rows_out, b, 2,
                         round(extract(epoch FROM clock_timestamp() - t0)::numeric * 1000, 0), NULL);
  IF (SELECT count(*) FROM (SELECT * FROM a_res EXCEPT SELECT * FROM o9_ref) z) <> 0 THEN RAISE EXCEPTION 'A differs from the reference'; END IF;
END $$;

-- ---------------------------------------------------------------- Strategy B: semijoin (send job ids, get matches back)
DO $$
DECLARE t0 timestamptz := clock_timestamp(); b bigint := 0; rows_out bigint; v_site text;
BEGIN
  CREATE TEMP TABLE b_ids (site text, job_id bigint, scheduled_at timestamptz) ON COMMIT DROP;
  CREATE TEMP TABLE b_res (database_id bigint, scheduled_at timestamptz) ON COMMIT DROP;
  -- round trip 1: the snapshot fragments return only the (job_id, scheduled_at) of verified snapshots on node 17
  INSERT INTO b_ids SELECT 'lhr', job_id, scheduled_at FROM fdw.snapshot_lhr WHERE node_id = 17 AND verified;
  INSERT INTO b_ids SELECT 'khi', job_id, scheduled_at FROM fdw.snapshot_khi WHERE node_id = 17 AND verified;
  INSERT INTO b_ids SELECT 'cld', job_id, scheduled_at FROM fdw.snapshot_cld WHERE node_id = 17 AND verified;
  SELECT sum(pg_column_size(x.job_id) + pg_column_size(x.scheduled_at)) INTO b FROM b_ids x;     -- ids shipped to the coordinator
  -- round trip 2: ship the ids to the job fragments of the same site, receive only the matching rows
  FOREACH v_site IN ARRAY ARRAY['lhr','khi','cld'] LOOP
    EXECUTE format('INSERT INTO b_res SELECT j.database_id, j.scheduled_at FROM fdw.backup_job_%s j
                    WHERE (j.job_id) = ANY (%L::bigint[]) AND j.scheduled_at = ANY (%L::timestamptz[])',
                   v_site,
                   (SELECT '{' || coalesce(string_agg(job_id::text, ','), '') || '}' FROM b_ids WHERE b_ids.site = v_site),
                   (SELECT '{' || coalesce(string_agg('"' || scheduled_at::text || '"', ','), '') || '}' FROM b_ids WHERE b_ids.site = v_site));
  END LOOP;
  SELECT b + (SELECT sum(pg_column_size(x.*)) FROM b_res x) INTO b;
  SELECT count(*) INTO rows_out FROM (SELECT database_id, max(scheduled_at) FROM b_res GROUP BY database_id) q;
  INSERT INTO o9 VALUES ('B semijoin (ids out, matches back)', rows_out, b, 2,
                         round(extract(epoch FROM clock_timestamp() - t0)::numeric * 1000, 0), NULL);
END $$;

-- ---------------------------------------------------------------- Strategy C: join inside each fragment, ship the result
DO $$
DECLARE t0 timestamptz := clock_timestamp(); b bigint; rows_out bigint;
BEGIN
  CREATE TEMP TABLE c_part ON COMMIT DROP AS
    SELECT j.database_id, j.scheduled_at FROM fdw.snapshot_lhr s JOIN fdw.backup_job_lhr j USING (job_id, scheduled_at)
     WHERE s.node_id = 17 AND s.verified
    UNION ALL
    SELECT j.database_id, j.scheduled_at FROM fdw.snapshot_khi s JOIN fdw.backup_job_khi j USING (job_id, scheduled_at)
     WHERE s.node_id = 17 AND s.verified
    UNION ALL
    SELECT j.database_id, j.scheduled_at FROM fdw.snapshot_cld s JOIN fdw.backup_job_cld j USING (job_id, scheduled_at)
     WHERE s.node_id = 17 AND s.verified;
  SELECT sum(pg_column_size(x.*)) INTO b FROM c_part x;
  CREATE TEMP TABLE c_res ON COMMIT DROP AS SELECT database_id, max(scheduled_at) AS latest FROM c_part GROUP BY database_id;
  SELECT count(*) INTO rows_out FROM c_res;
  INSERT INTO o9 VALUES ('C fragment-wise join, ship results', rows_out, b, 1,
                         round(extract(epoch FROM clock_timestamp() - t0)::numeric * 1000, 0), NULL);
  IF (SELECT count(*) FROM (SELECT * FROM c_res EXCEPT SELECT * FROM o9_ref) z) <> 0 THEN RAISE EXCEPTION 'C differs from the reference'; END IF;
END $$;

UPDATE o9 SET est_wan_s = round(round_trips * 0.1 + bytes_moved * 8 / 100000000.0, 2);
\echo '#### O9 - three strategies. lab_ms = loopback wall clock; est_wan_s = the report formula with the measured bytes'
SELECT strategy, rows_returned, pg_size_pretty(bytes_moved) AS data_moved, bytes_moved, round_trips, lab_ms, est_wan_s
FROM o9 ORDER BY strategy;

\echo
\echo '#### Strategy C with EXPLAIN (ANALYZE, VERBOSE): look at "Remote SQL" (join pushed down) and the rows of each Foreign Scan'
EXPLAIN (ANALYZE, VERBOSE, COSTS OFF)
SELECT database_id, max(scheduled_at) FROM (
  SELECT j.database_id, j.scheduled_at FROM fdw.snapshot_lhr s JOIN fdw.backup_job_lhr j USING (job_id, scheduled_at) WHERE s.node_id = 17 AND s.verified
  UNION ALL
  SELECT j.database_id, j.scheduled_at FROM fdw.snapshot_khi s JOIN fdw.backup_job_khi j USING (job_id, scheduled_at) WHERE s.node_id = 17 AND s.verified
  UNION ALL
  SELECT j.database_id, j.scheduled_at FROM fdw.snapshot_cld s JOIN fdw.backup_job_cld j USING (job_id, scheduled_at) WHERE s.node_id = 17 AND s.verified) u
GROUP BY database_id;

