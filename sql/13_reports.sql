-- =====================================================================
-- SafeNest Cloud - views and reports (report 2.3, O8, FR7)
-- Heavy reports should run on a replica or from these materialized views.
-- =====================================================================

-- report 2.3: only verified, successful, unexpired snapshots can be listed for restore
CREATE OR REPLACE VIEW v_restorable_snapshot AS
SELECT s.snapshot_id, s.job_id, s.scheduled_at, s.node_id, s.checksum, s.size_bytes,
       s.expires_at, s.restricted, j.database_id, d.client_id
  FROM snapshot s
  JOIN backup_job j ON j.job_id = s.job_id AND j.scheduled_at = s.scheduled_at
  JOIN protected_database d ON d.database_id = j.database_id
 WHERE s.verified AND j.status = 'success' AND s.expires_at > now();

-- report 2.3: restores, average duration and RTO compliance per client
CREATE OR REPLACE VIEW v_client_sla AS
SELECT c.client_id, c.name,
       count(*)                                                    AS restores,
       avg(r.finished_at - r.requested_at)                         AS avg_duration,
       count(*) FILTER (WHERE r.finished_at - r.requested_at
                              <= make_interval(mins => d.rto_min)) AS met_rto,
       count(*) FILTER (WHERE r.finished_at - r.requested_at
                              >  make_interval(mins => d.rto_min)) AS missed_rto
  FROM restore_request r
  JOIN snapshot s            USING (snapshot_id)
  JOIN backup_job j          USING (job_id, scheduled_at)
  JOIN protected_database d  USING (database_id)
  JOIN client c              USING (client_id)
 WHERE r.status = 'done'
 GROUP BY c.client_id, c.name;

-- Restore time per client for the last 30 days (O8, 5 s target)
DROP MATERIALIZED VIEW IF EXISTS mv_restore_sla_30d;
CREATE MATERIALIZED VIEW mv_restore_sla_30d AS
SELECT d.client_id,
       COUNT(*)                                          AS restores,
       AVG(r.finished_at - r.requested_at)               AS avg_restore_time,
       COUNT(*) FILTER (WHERE r.finished_at - r.requested_at
                              <= make_interval(mins => d.rto_min)) AS met_rto
  FROM restore_request r
  JOIN snapshot s            USING (snapshot_id)
  JOIN backup_job j          USING (job_id, scheduled_at)
  JOIN protected_database d  USING (database_id)
 WHERE r.status = 'done' AND r.finished_at >= now() - INTERVAL '30 days'
 GROUP BY d.client_id;
CREATE UNIQUE INDEX mv_restore_sla_30d_pk ON mv_restore_sla_30d (client_id);

-- RPO compliance: is the latest successful backup younger than the database's RPO?
CREATE OR REPLACE VIEW v_rpo_compliance AS
SELECT d.client_id, d.database_id, d.rpo_min,
       lj.last_ok,
       EXTRACT(EPOCH FROM (now() - lj.last_ok))::bigint AS age_seconds,
       (lj.last_ok IS NOT NULL
        AND now() - lj.last_ok <= make_interval(mins => d.rpo_min)) AS rpo_met
  FROM protected_database d
  LEFT JOIN LATERAL (
        SELECT j.scheduled_at AS last_ok
          FROM backup_job j
         WHERE j.database_id = d.database_id AND j.status = 'success'
         ORDER BY j.scheduled_at DESC LIMIT 1) lj ON TRUE;

-- Per-client SLA / compliance summary
CREATE OR REPLACE FUNCTION client_sla_report(p_client_id bigint)
RETURNS TABLE (client_id bigint, client_name text, sla text, plan text, residency_restricted boolean,
               databases bigint, rpo_met bigint, restores_30d bigint, restores_met_rto bigint,
               quota_bytes bigint, used_bytes bigint, amount_due numeric)
LANGUAGE sql STABLE AS $$
  SELECT c.client_id, c.name, c.sla, c.plan, c.residency_restricted,
         (SELECT count(*) FROM protected_database d WHERE d.client_id = c.client_id),
         (SELECT count(*) FROM v_rpo_compliance v WHERE v.client_id = c.client_id AND v.rpo_met),
         COALESCE(m.restores, 0), COALESCE(m.met_rto, 0),
         q.quota_bytes, q.used_bytes, q.amount_due
    FROM client c
    LEFT JOIN quota_billing q ON q.client_id = c.client_id
    LEFT JOIN mv_restore_sla_30d m ON m.client_id = c.client_id
   WHERE c.client_id = p_client_id;
$$;

-- Residency audit: snapshots of restricted clients that sit on a cloud (CLD) node.
-- New placements are refused by register_snapshot; this lists the ones that existed before
-- a client became restricted - they must be migrated to a Pakistani site.
CREATE OR REPLACE VIEW v_residency_violations AS
SELECT s.snapshot_id, s.node_id, n.site, d.client_id, c.name AS client_name, s.size_bytes, s.expires_at
  FROM snapshot s
  JOIN storage_node n ON n.node_id = s.node_id
  JOIN backup_job j ON j.job_id = s.job_id AND j.scheduled_at = s.scheduled_at
  JOIN protected_database d ON d.database_id = j.database_id
  JOIN client c ON c.client_id = d.client_id
 WHERE c.residency_restricted AND n.site = 'CLD';

-- ---------------------------------------------------------------------
-- Hardening (loaded last): pin the search_path of every routine of this schema.
-- pg_dump / pg_restore / logical-replication workers run with an empty search_path, and the
-- trigger functions refer to tables by their plain name; without this a data-only restore
-- (e.g. repairing from a point-in-time recovery) fails with 'relation "client" does not exist'.
-- ---------------------------------------------------------------------
DO $$
DECLARE r record;
BEGIN
  FOR r IN SELECT p.oid::regprocedure AS sig
           FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace
           WHERE n.nspname = 'public' AND p.prokind IN ('f', 'p')
             AND NOT EXISTS (SELECT 1 FROM pg_depend d WHERE d.objid = p.oid AND d.deptype = 'e')
  LOOP
    EXECUTE format('ALTER ROUTINE %s SET search_path = public, pg_temp', r.sig);
  END LOOP;
END $$;
