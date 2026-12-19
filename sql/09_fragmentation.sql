-- =====================================================================
-- 09_fragmentation.sql - report section 5.1 (fragmentation, allocation and its three correctness checks)
--
--   psql -f sql/09_fragmentation.sql        (after 02_generate.sql)
--
-- Horizontal + vertical fragments of `client`, derived fragments of its dependants:
--   <site>.client_ops(client_id, region, residency_restricted, plan, sla)  region = PB -> lhr, SD -> khi, INTL -> cld
--   lhr.client_identity(client_id, name, contact_email)                     vertical piece, home site Lahore
--   <site>.protected_database / backup_job / snapshot                       derived (semijoin on the owner fragment)
-- (sla is carried in client_ops so that the reconstruction is lossless; the report's example lists four columns.)
-- In the lab the three "sites" are three schemas of one database; sql/10_distributed_query.sql
-- reaches them through postgres_fdw as if they were remote.
-- =====================================================================
\set ON_ERROR_STOP on
\pset pager off
\timing on
DROP SCHEMA IF EXISTS lhr CASCADE;
DROP SCHEMA IF EXISTS khi CASCADE;
DROP SCHEMA IF EXISTS cld CASCADE;
CREATE SCHEMA lhr;  CREATE SCHEMA khi;  CREATE SCHEMA cld;

DO $$
DECLARE s record;
BEGIN
  FOR s IN SELECT * FROM (VALUES ('lhr','PB'), ('khi','SD'), ('cld','INTL')) v(sch, reg) LOOP
    EXECUTE format('CREATE TABLE %I.client_ops AS SELECT client_id, region, residency_restricted, plan, sla
                    FROM public.client WHERE region = %L', s.sch, s.reg);
    EXECUTE format('ALTER TABLE %I.client_ops ADD PRIMARY KEY (client_id)', s.sch);
    EXECUTE format('ALTER TABLE %I.client_ops ADD CHECK (region = %L)', s.sch, s.reg);
    EXECUTE format('CREATE TABLE %I.protected_database AS SELECT p.* FROM public.protected_database p
                    WHERE p.client_id IN (SELECT client_id FROM %I.client_ops)', s.sch, s.sch);
    EXECUTE format('ALTER TABLE %I.protected_database ADD PRIMARY KEY (database_id)', s.sch);
    EXECUTE format('CREATE TABLE %I.backup_job AS SELECT j.* FROM public.backup_job j
                    WHERE j.database_id IN (SELECT database_id FROM %I.protected_database)', s.sch, s.sch);
    EXECUTE format('ALTER TABLE %I.backup_job ADD PRIMARY KEY (job_id, scheduled_at)', s.sch);
    EXECUTE format('CREATE INDEX ON %I.backup_job (database_id)', s.sch);
    EXECUTE format('CREATE TABLE %I.snapshot AS SELECT sn.* FROM public.snapshot sn
                    WHERE (sn.job_id, sn.scheduled_at) IN (SELECT job_id, scheduled_at FROM %I.backup_job)', s.sch, s.sch);
    EXECUTE format('ALTER TABLE %I.snapshot ADD PRIMARY KEY (snapshot_id)', s.sch);
    EXECUTE format('CREATE INDEX ON %I.snapshot (node_id) WHERE verified', s.sch);
    EXECUTE format('CREATE INDEX ON %I.snapshot (job_id, scheduled_at)', s.sch);
    EXECUTE format('ANALYZE %I.client_ops, %I.protected_database, %I.backup_job, %I.snapshot', s.sch, s.sch, s.sch, s.sch);
  END LOOP;
END $$;
CREATE TABLE lhr.client_identity AS SELECT client_id, name, contact_email FROM public.client;
ALTER TABLE lhr.client_identity ADD PRIMARY KEY (client_id);
ANALYZE lhr.client_identity;

\echo
\echo '#### Completeness + disjointness: both numbers in each row must match'
SELECT 'client' t, (SELECT count(*) FROM public.client) original,
  (SELECT count(*) FROM (SELECT client_id FROM lhr.client_ops UNION SELECT client_id FROM khi.client_ops
                         UNION SELECT client_id FROM cld.client_ops) u) distinct_in_fragments,
  (SELECT count(*) FROM lhr.client_ops) + (SELECT count(*) FROM khi.client_ops) + (SELECT count(*) FROM cld.client_ops) AS sum_of_fragments
UNION ALL SELECT 'protected_database', (SELECT count(*) FROM public.protected_database),
  (SELECT count(*) FROM (SELECT database_id FROM lhr.protected_database UNION SELECT database_id FROM khi.protected_database UNION SELECT database_id FROM cld.protected_database) u),
  (SELECT count(*) FROM lhr.protected_database)+(SELECT count(*) FROM khi.protected_database)+(SELECT count(*) FROM cld.protected_database)
UNION ALL SELECT 'backup_job', (SELECT count(*) FROM public.backup_job), NULL,
  (SELECT count(*) FROM lhr.backup_job)+(SELECT count(*) FROM khi.backup_job)+(SELECT count(*) FROM cld.backup_job)
UNION ALL SELECT 'snapshot', (SELECT count(*) FROM public.snapshot), NULL,
  (SELECT count(*) FROM lhr.snapshot)+(SELECT count(*) FROM khi.snapshot)+(SELECT count(*) FROM cld.snapshot);
SELECT 'lhr' AS fragment, count(*) AS snapshots FROM lhr.snapshot UNION ALL SELECT 'khi', count(*) FROM khi.snapshot
UNION ALL SELECT 'cld', count(*) FROM cld.snapshot;

\echo '#### Reconstruction: client = client_identity JOIN (client_ops_L UNION ALL client_ops_K UNION ALL client_ops_C); must return 0'
SELECT count(*) AS rows_lost_by_reconstruction FROM (
  SELECT client_id, name, contact_email, region, residency_restricted, plan, sla FROM public.client
  EXCEPT
  SELECT i.client_id, i.name, i.contact_email, o.region, o.residency_restricted, o.plan, o.sla FROM lhr.client_identity i
  JOIN (SELECT * FROM lhr.client_ops UNION ALL SELECT * FROM khi.client_ops UNION ALL SELECT * FROM cld.client_ops) o USING (client_id)) d;
SELECT count(*) AS rows_invented_by_reconstruction FROM (
  SELECT i.client_id, i.name, i.contact_email, o.region, o.residency_restricted, o.plan, o.sla FROM lhr.client_identity i
  JOIN (SELECT * FROM lhr.client_ops UNION ALL SELECT * FROM khi.client_ops UNION ALL SELECT * FROM cld.client_ops) o USING (client_id)
  EXCEPT
  SELECT client_id, name, contact_email, region, residency_restricted, plan, sla FROM public.client) d;
\echo '#### Reconstruction of the derived tables (union of the three fragments) - both EXCEPT directions must return 0'
SELECT (SELECT count(*) FROM (SELECT * FROM public.snapshot EXCEPT
          (SELECT * FROM lhr.snapshot UNION ALL SELECT * FROM khi.snapshot UNION ALL SELECT * FROM cld.snapshot)) a) AS snapshot_missing,
       (SELECT count(*) FROM ((SELECT * FROM lhr.snapshot UNION ALL SELECT * FROM khi.snapshot UNION ALL SELECT * FROM cld.snapshot)
          EXCEPT SELECT * FROM public.snapshot) b) AS snapshot_extra,
       (SELECT count(*) FROM (SELECT job_id, scheduled_at FROM public.backup_job EXCEPT
          (SELECT job_id, scheduled_at FROM lhr.backup_job UNION ALL SELECT job_id, scheduled_at FROM khi.backup_job
           UNION ALL SELECT job_id, scheduled_at FROM cld.backup_job)) c) AS job_missing;

\echo '#### Allocation rule: no restricted fragment lives in the cloud (restricted clients are PB or SD only)'
SELECT (SELECT count(*) FROM cld.client_ops WHERE residency_restricted) AS restricted_clients_in_cld,
       (SELECT count(*) FROM cld.protected_database WHERE restricted) AS restricted_databases_in_cld,
       (SELECT count(*) FROM cld.backup_job WHERE restricted) AS restricted_jobs_in_cld,
       (SELECT count(*) FROM cld.snapshot WHERE restricted) AS restricted_snapshots_in_cld;
