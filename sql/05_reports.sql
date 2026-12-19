-- =====================================================================
-- SafeNest Cloud - reporting (FR7, section 8)
-- Heavy reports should run on a replica or from these materialized views.
-- =====================================================================

-- Restore time per client for the last 30 days (query from section 8)
DROP MATERIALIZED VIEW IF EXISTS mv_restore_sla_30d;
CREATE MATERIALIZED VIEW mv_restore_sla_30d AS
SELECT d.client_id,
       COUNT(*)                                          AS restores,
       AVG(r.completed_at - r.requested_at)              AS avg_restore_time,
       COUNT(*) FILTER (WHERE r.completed_at - r.requested_at
                              <= make_interval(secs => d.rto_seconds)) AS met_rto
  FROM restore_request r
  JOIN snapshot s            USING (snapshot_id)
  JOIN backup_job j          USING (job_id, scheduled_at)
  JOIN protected_database d  USING (database_id)
 WHERE r.completed_at >= now() - INTERVAL '30 days'
 GROUP BY d.client_id;
CREATE UNIQUE INDEX mv_restore_sla_30d_pk ON mv_restore_sla_30d (client_id);

-- RPO compliance: is the latest successful backup younger than the database's RPO?
CREATE OR REPLACE VIEW v_rpo_compliance AS
SELECT d.client_id, d.database_id, d.rpo_seconds,
       lj.last_ok,
       EXTRACT(EPOCH FROM (now() - lj.last_ok))::bigint AS age_seconds,
       (lj.last_ok IS NOT NULL
        AND now() - lj.last_ok <= make_interval(secs => d.rpo_seconds)) AS rpo_met
  FROM protected_database d
  LEFT JOIN LATERAL (
        SELECT j.scheduled_at AS last_ok
          FROM backup_job j
         WHERE j.database_id = d.database_id AND j.status = 'succeeded'
         ORDER BY j.scheduled_at DESC LIMIT 1) lj ON TRUE;

-- Per-client SLA / compliance summary
CREATE OR REPLACE FUNCTION client_sla_report(p_client_id bigint)
RETURNS TABLE (client_id bigint, client_name text, sla text, plan text, in_country_only boolean,
               databases bigint, rpo_met bigint, restores_30d bigint, restores_met_rto bigint,
               quota_bytes bigint, used_bytes bigint, amount_due numeric)
LANGUAGE sql STABLE AS $$
  SELECT c.client_id, c.name, c.sla, c.plan, c.in_country_only,
         (SELECT count(*) FROM protected_database d WHERE d.client_id = c.client_id),
         (SELECT count(*) FROM v_rpo_compliance v WHERE v.client_id = c.client_id AND v.rpo_met),
         COALESCE(m.restores, 0), COALESCE(m.met_rto, 0),
         q.quota_bytes, q.used_bytes, q.amount_due
    FROM client c
    LEFT JOIN quota_billing q ON q.client_id = c.client_id
    LEFT JOIN mv_restore_sla_30d m ON m.client_id = c.client_id
   WHERE c.client_id = p_client_id;
$$;

-- Residency audit: snapshots of in_country_only clients that sit on a cloud (site C) node.
-- New placements are refused by register_snapshot; this lists the ones that existed before
-- a client became restricted - they must be migrated to a Pakistani site.
CREATE OR REPLACE VIEW v_residency_violations AS
SELECT s.snapshot_id, s.node_id, n.site, d.client_id, c.name AS client_name, s.size_bytes, s.expires_at
  FROM snapshot s
  JOIN storage_node n ON n.node_id = s.node_id
  JOIN backup_job j ON j.job_id = s.job_id AND j.scheduled_at = s.scheduled_at
  JOIN protected_database d ON d.database_id = j.database_id
  JOIN client c ON c.client_id = d.client_id
 WHERE c.in_country_only AND n.site = 'C';
