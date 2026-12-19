-- =====================================================================
-- 02_generate.sql - reproducible data generator (report section 3.1)
--
--   psql -v scale=1 -v group=1 -f sql/02_generate.sql
--
-- scale 1 = the report's volumes: 5,000 clients, 20,000 databases, 1,500,000 jobs,
-- 800,000 snapshots, 60,000 restore requests, 60 storage nodes.
-- setseed() is called with the group number, so every run with the same scale and
-- group produces identical counts.
--   * the top 1% of clients (50 at scale 1) receive about 40% of the jobs
--   * about 6% of job reports arrive more than 15 minutes late (received_at - scheduled_at)
--   * ~6% duplicate agent retries are replayed and rejected by UNIQUE(database_id, request_key, ...)
--   * restricted clients' snapshots are only placed on Pakistani nodes (LHR / KHI)
-- Telemetry (4,000,000 events) is produced by scripts/telemetry.js.
-- Needs a superuser (it disables triggers while loading), e.g. the database owner in the lab.
-- =====================================================================
\if :{?scale}
\else
  \set scale 1
\endif
\if :{?group}
\else
  \set group 1
\endif
SELECT set_config('safenest.scale', :'scale', false), set_config('safenest.group', :'group', false);
\timing on
\set ON_ERROR_STOP on

SELECT setseed( (:group)::float8 / 1000.0 );
SET session_replication_role = replica;       -- load without per-row triggers / FK checks
SET synchronous_commit = off;
SET max_parallel_workers_per_gather = 0;

TRUNCATE failover_event, purge_request, replica, restore_request, snapshot, backup_job,
         quota_billing, protected_database, client, storage_node, audit_log RESTART IDENTITY;

CREATE TEMP TABLE gp AS
SELECT GREATEST(100, (5000   * :scale)::int)                         AS n_client,
       GREATEST(200, (20000  * :scale)::int)                         AS n_db,
       (1500000 * :scale)::int                                       AS n_job,
       (800000  * :scale)::int                                       AS n_snap,
       (60000   * :scale)::int                                       AS n_restore,
       GREATEST(1, round(GREATEST(100, 5000 * :scale) * 0.01))::int  AS n_top;

-- ---------------------------------------------------------------- storage nodes
-- 30 Lahore + 20 Karachi + 10 cloud nodes, 20 restore slots each
INSERT INTO storage_node (node_id, site, total_slots, free_slots, capacity_bytes, used_bytes)
SELECT i, CASE WHEN i <= 30 THEN 'LHR' WHEN i <= 50 THEN 'KHI' ELSE 'CLD' END,
       20, 20, 50::bigint * 10^12, 0
FROM generate_series(1, 60) i;

-- ---------------------------------------------------------------------- clients
INSERT INTO client (client_id, name, contact_email, region, plan, sla, residency_restricted)
SELECT i, 'Client-' || lpad(i::text, 5, '0'), 'ops' || i || '@client' || lpad(i::text, 5, '0') || '.example',
       r.region,
       (ARRAY['basic','standard','premium'])[1 + floor(random()*3)::int],
       (ARRAY['bronze','silver','gold'])[1 + floor(random()*3)::int],
       r.region <> 'INTL' AND random() < 0.30
FROM generate_series(1, (SELECT n_client FROM gp)) i
CROSS JOIN LATERAL (SELECT CASE WHEN random() < 0.45 THEN 'PB' WHEN random() < 0.545 THEN 'SD' ELSE 'INTL' END AS region
                    WHERE i > 0) r;

INSERT INTO quota_billing (client_id, quota_bytes, used_bytes, amount_due, restricted)
SELECT client_id, 10^12, 0, 0, residency_restricted FROM client;

-- -------------------------------------------------------------------- databases
-- every client owns at least one database; the rest are assigned at random
INSERT INTO protected_database (database_id, client_id, engine, size_gb, rpo_min, rto_min, restricted)
SELECT d.i, d.cid,
       (ARRAY['postgresql','mysql','mssql','mongodb','oracle'])[1 + floor(random()*5)::int],
       round(LEAST(5000, exp(ln(40) + 1.1 * (random()+random()+random()+random()+random()+random()-3) * 0.7071))::numeric, 2),
       CASE c.sla WHEN 'gold' THEN 5 WHEN 'silver' THEN 60 ELSE 360 END,
       CASE c.sla WHEN 'gold' THEN 15 WHEN 'silver' THEN 120 ELSE 480 END,
       c.residency_restricted
FROM (SELECT i, CASE WHEN i <= gp.n_client THEN i ELSE 1 + (random()*(gp.n_client-1))::int END AS cid
      FROM gp, generate_series(1, (SELECT n_db FROM gp)) i) d
JOIN client c ON c.client_id = d.cid;

-- ------------------------------------------------------------------------- jobs
-- Client pick: 40% of jobs go to the top 1% of clients (ids 1..n_top), 60% to the rest.
-- Databases of a client are picked uniformly.
CREATE TEMP TABLE db_of AS
SELECT client_id, array_agg(database_id ORDER BY database_id) AS dbs, count(*) AS n
FROM protected_database GROUP BY client_id;
CREATE UNIQUE INDEX ON db_of (client_id);

SELECT count(*) AS partitions_ready FROM (
  SELECT ensure_job_partition(now() - make_interval(days => d)) FROM generate_series(0, 130, 15) d) x;

CREATE TEMP TABLE job_stage AS
SELECT g.j AS job_id, g.client_id, g.db_pick, g.sched, g.u_status, g.u_type, g.u_late
FROM (SELECT j,
             CASE WHEN random() < 0.40 THEN 1 + (random()*(gp.n_top-1))::int
                  ELSE gp.n_top + 1 + (random()*(gp.n_client-gp.n_top-1))::int END AS client_id,
             random() AS db_pick,
             date_trunc('day', now()) - make_interval(days => (random()*120)::int)
               + CASE WHEN random() < 0.60 THEN make_interval(secs => (random()*7200)::int)
                      ELSE make_interval(secs => (random()*86399)::int) END AS sched,
             random() AS u_status, random() AS u_type, random() AS u_late
      FROM gp, generate_series(1, (SELECT n_job FROM gp)) j) g;

INSERT INTO backup_job (job_id, database_id, job_type, status, request_key, scheduled_at, received_at,
                        finished_at, bytes, restricted)
SELECT s.job_id,
       o.dbs[1 + floor(s.db_pick * o.n)::int],
       t.job_type, st.status, gen_random_uuid(),
       LEAST(s.sched, now() - interval '1 hour'),
       LEAST(s.sched, now() - interval '1 hour')
         + CASE WHEN s.u_late < 0.06 THEN make_interval(secs => 901 + (random()*20000)::int)
                ELSE make_interval(secs => (random()*4)::int) END,
       LEAST(s.sched, now() - interval '1 hour') + make_interval(secs => 60 + (random()*1800)::int),
       CASE WHEN st.status = 'success'
            THEN GREATEST(100000, (CASE t.job_type WHEN 'full' THEN 2e9 WHEN 'incremental' THEN 2e8 ELSE 2e7 END
                 * exp(0.9 * (random()+random()+random()+random()+random()+random()-3) * 0.7071))::bigint) END,
       c.residency_restricted
FROM job_stage s
JOIN db_of o ON o.client_id = s.client_id
JOIN client c ON c.client_id = s.client_id
CROSS JOIN LATERAL (SELECT CASE WHEN s.u_type < 0.10 THEN 'full' WHEN s.u_type < 0.40 THEN 'incremental' ELSE 'log' END AS job_type) t
CROSS JOIN LATERAL (SELECT CASE WHEN s.u_status < 0.91 THEN 'success' WHEN s.u_status < 0.98 THEN 'failed'
                                WHEN s.u_status < 0.99 THEN 'checksum_failed' ELSE 'quota_exceeded' END AS status) st;
SELECT setval(pg_get_serial_sequence('backup_job','job_id'), (SELECT max(job_id) FROM backup_job));
DROP TABLE job_stage;

-- agent retries: 6% of the requests are submitted again with the same request_key
WITH dup AS (SELECT database_id, job_type, request_key, scheduled_at, received_at, restricted
             FROM backup_job TABLESAMPLE BERNOULLI (6) REPEATABLE (:group)),
     ins AS (INSERT INTO backup_job (database_id, job_type, status, request_key, scheduled_at, received_at, restricted)
             SELECT database_id, job_type, 'queued', request_key, scheduled_at, received_at, restricted FROM dup
             ON CONFLICT (database_id, request_key, scheduled_at) DO NOTHING RETURNING 1)
SELECT (SELECT count(*) FROM dup) AS retries_replayed, (SELECT count(*) FROM ins) AS inserted_despite_unique;

-- --------------------------------------------------------------------- snapshots
-- a random subset of the successful jobs gets a snapshot; restricted jobs only on LHR/KHI nodes
CREATE TEMP TABLE snap_pick AS
SELECT x.job_id, x.scheduled_at, x.job_type, x.bytes, x.restricted,
       CASE WHEN x.restricted THEN 1 + floor(random()*50)::int ELSE 1 + floor(random()*60)::int END AS node_id,
       random() AS u_ver
FROM (SELECT j.job_id, j.scheduled_at, j.job_type, j.bytes, j.restricted
      FROM backup_job j WHERE j.status = 'success'
      ORDER BY md5(j.job_id::text) LIMIT (SELECT n_snap FROM gp)) x;       -- deterministic pick

INSERT INTO snapshot (job_id, scheduled_at, node_id, checksum, verified, size_bytes, expires_at, restricted, locator)
SELECT job_id, scheduled_at, node_id, md5(random()::text) || md5(random()::text), u_ver < 0.97, bytes,
       scheduled_at + make_interval(days => CASE job_type WHEN 'full' THEN 90 WHEN 'incremental' THEN 30 ELSE 14 END),
       restricted, 'vault://node' || node_id || '/job' || job_id
FROM snap_pick;
DROP TABLE snap_pick;

-- ------------------------------------------------------------- restore requests
-- 90% done, 5% failed, 5% queued waiting for a slot, plus a few running ones (they hold slots)
CREATE TEMP TABLE ok_snap AS
SELECT row_number() OVER (ORDER BY snapshot_id) AS rn, snapshot_id, node_id, restricted
FROM snapshot WHERE verified;
INSERT INTO restore_request (snapshot_id, node_id, status, requested_at, finished_at, restricted)
SELECT s.snapshot_id, s.node_id, st.status,
       now() - make_interval(secs => 120 + (random()*45*86400)::int),
       NULL, s.restricted
FROM (SELECT 1 + (random() * ((SELECT count(*) FROM ok_snap) - 1))::int AS rn, random() AS u
      FROM generate_series(1, (SELECT n_restore FROM gp))) g
JOIN ok_snap s ON s.rn = g.rn
CROSS JOIN LATERAL (SELECT CASE WHEN g.u < 0.90 THEN 'done' WHEN g.u < 0.95 THEN 'failed' ELSE 'queued' END AS status) st;
DROP TABLE ok_snap;
UPDATE restore_request SET finished_at = requested_at + make_interval(secs => 20 + (random()*2400)::int)
 WHERE status IN ('done','failed');
-- running restores: at most 2 per node (so every node keeps free slots), taken from the queue
WITH r AS (SELECT restore_id, row_number() OVER (PARTITION BY node_id ORDER BY restore_id) AS k
           FROM restore_request WHERE status = 'queued')
UPDATE restore_request q SET status = 'running', requested_at = now() - interval '4 minutes'
FROM r WHERE r.restore_id = q.restore_id AND r.k <= 2 AND q.restore_id % 7 = 0;
UPDATE storage_node n SET free_slots = n.total_slots - COALESCE(
   (SELECT count(*) FROM restore_request r WHERE r.node_id = n.node_id AND r.status = 'running'), 0);

-- ---------------------------------------------------------- aggregates / misc
UPDATE storage_node n SET used_bytes = COALESCE((SELECT sum(size_bytes) FROM snapshot s WHERE s.node_id = n.node_id), 0);
UPDATE quota_billing q SET used_bytes = x.used, amount_due = round(x.used / 1e9 * 0.02, 2),
       quota_bytes = GREATEST(q.quota_bytes, (x.used * 1.25)::bigint)
FROM (SELECT p.client_id, sum(s.size_bytes)::bigint AS used FROM snapshot s
      JOIN backup_job j ON j.job_id = s.job_id AND j.scheduled_at = s.scheduled_at
      JOIN protected_database p ON p.database_id = j.database_id GROUP BY p.client_id) x
WHERE x.client_id = q.client_id;

-- the dependency graph's relational mirror: one replica per database, a few with two copies
INSERT INTO replica (database_id, node_id)
SELECT p.database_id, CASE WHEN p.restricted THEN 1 + floor(random()*50)::int ELSE 1 + floor(random()*60)::int END
FROM protected_database p ON CONFLICT DO NOTHING;
INSERT INTO replica (database_id, node_id)
SELECT p.database_id, CASE WHEN p.restricted THEN 1 + floor(random()*50)::int ELSE 1 + floor(random()*60)::int END
FROM protected_database p WHERE random() < 0.25 ON CONFLICT DO NOTHING;

INSERT INTO failover_event (kind, from_site, to_site, status, requested_by, started_at, completed_at, details)
SELECT (ARRAY['failover','switchover','pitr','restore_drill'])[1 + floor(random()*4)::int], 'LHR', 'KHI', 'completed', 'seed',
       now() - make_interval(secs => 3600 + (random()*100*86400)::int),
       now() - make_interval(secs => 3500), '{"synthetic": true}'
FROM generate_series(1, GREATEST(5, (SELECT n_restore FROM gp) / 100));

-- sequences + statistics
SELECT setval(pg_get_serial_sequence('client','client_id'), (SELECT max(client_id) FROM client));
SELECT setval(pg_get_serial_sequence('protected_database','database_id'), (SELECT max(database_id) FROM protected_database));
SELECT setval(pg_get_serial_sequence('restore_request','restore_id'), (SELECT max(restore_id) FROM restore_request));
SELECT setval(pg_get_serial_sequence('snapshot','snapshot_id'), (SELECT max(snapshot_id) FROM snapshot));
SELECT setval(pg_get_serial_sequence('storage_node','node_id'), 60);
SET session_replication_role = origin;
ANALYZE;
REFRESH MATERIALIZED VIEW mv_restore_sla_30d;

-- --------------------------------------------------------------- verification
SELECT 'clients' AS what, count(*) AS n FROM client
UNION ALL SELECT 'protected_database', count(*) FROM protected_database
UNION ALL SELECT 'backup_job', count(*) FROM backup_job
UNION ALL SELECT 'snapshot', count(*) FROM snapshot
UNION ALL SELECT 'restore_request', count(*) FROM restore_request
UNION ALL SELECT 'storage_node', count(*) FROM storage_node
UNION ALL SELECT 'failover_event', count(*) FROM failover_event
UNION ALL SELECT 'replica', count(*) FROM replica
UNION ALL SELECT 'total relational rows', (SELECT count(*) FROM client) + (SELECT count(*) FROM protected_database)
       + (SELECT count(*) FROM backup_job) + (SELECT count(*) FROM snapshot) + (SELECT count(*) FROM restore_request)
       + (SELECT count(*) FROM storage_node) + (SELECT count(*) FROM quota_billing) + (SELECT count(*) FROM failover_event)
       + (SELECT count(*) FROM replica);
SELECT round(100.0 * sum(c) FILTER (WHERE rk <= (SELECT n_top FROM gp)) / sum(c), 1) AS top_1pct_share_of_jobs_pct
FROM (SELECT count(*) c, row_number() OVER (ORDER BY count(*) DESC) rk
      FROM backup_job j JOIN protected_database p USING (database_id) GROUP BY p.client_id) x;
SELECT round(100.0 * count(*) FILTER (WHERE received_at - scheduled_at > interval '15 minutes') / count(*), 1) AS late_pct
FROM backup_job;
SELECT count(*) AS restricted_snapshots_on_cloud_nodes
FROM snapshot s JOIN storage_node n USING (node_id) WHERE s.restricted AND n.site = 'CLD';
