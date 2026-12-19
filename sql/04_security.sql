-- =====================================================================
-- SafeNest Cloud - security (section 12)
--   * role-based access + row-level security for tenants
--   * append-only audit trail for restores, failovers and deletions
-- =====================================================================

-- ---------------------------------------------------------------------
-- Roles
--   tenant_app : what a client-facing session runs as (RLS applies)
--   ops_readonly : support staff, read-only, sees everything
-- Application/owner sessions keep full access (table owner bypasses RLS).
-- ---------------------------------------------------------------------
DO $$
BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'tenant_app') THEN
    CREATE ROLE tenant_app NOLOGIN;
  END IF;
  IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'ops_readonly') THEN
    CREATE ROLE ops_readonly NOLOGIN;
  END IF;
END $$;

GRANT SELECT ON client, protected_database, backup_job, snapshot, restore_request,
                quota_billing, storage_node TO tenant_app;
GRANT SELECT ON ALL TABLES IN SCHEMA public TO ops_readonly;
GRANT EXECUTE ON FUNCTION recovery_chain(bigint, timestamptz) TO tenant_app;

-- ---------------------------------------------------------------------
-- Row-level security: a tenant session sets app.client_id and only sees
-- its own rows. current_setting(..., true) returns NULL when unset, so an
-- unconfigured session sees nothing.
-- ---------------------------------------------------------------------
ALTER TABLE client              ENABLE ROW LEVEL SECURITY;
ALTER TABLE protected_database  ENABLE ROW LEVEL SECURITY;
ALTER TABLE backup_job          ENABLE ROW LEVEL SECURITY;
ALTER TABLE snapshot            ENABLE ROW LEVEL SECURITY;
ALTER TABLE restore_request     ENABLE ROW LEVEL SECURITY;
ALTER TABLE quota_billing       ENABLE ROW LEVEL SECURITY;

DROP POLICY IF EXISTS tenant_client   ON client;
DROP POLICY IF EXISTS tenant_pdb      ON protected_database;
DROP POLICY IF EXISTS tenant_job      ON backup_job;
DROP POLICY IF EXISTS tenant_snap     ON snapshot;
DROP POLICY IF EXISTS tenant_restore  ON restore_request;
DROP POLICY IF EXISTS tenant_quota    ON quota_billing;

CREATE POLICY tenant_client ON client FOR SELECT TO tenant_app
  USING (client_id = NULLIF(current_setting('app.client_id', true), '')::bigint);
CREATE POLICY tenant_pdb ON protected_database FOR SELECT TO tenant_app
  USING (client_id = NULLIF(current_setting('app.client_id', true), '')::bigint);
CREATE POLICY tenant_quota ON quota_billing FOR SELECT TO tenant_app
  USING (client_id = NULLIF(current_setting('app.client_id', true), '')::bigint);
-- child tables inherit the filter through the (already filtered) parent
CREATE POLICY tenant_job ON backup_job FOR SELECT TO tenant_app
  USING (database_id IN (SELECT database_id FROM protected_database));
CREATE POLICY tenant_snap ON snapshot FOR SELECT TO tenant_app
  USING (EXISTS (SELECT 1 FROM backup_job j
                  WHERE j.job_id = snapshot.job_id AND j.scheduled_at = snapshot.scheduled_at));
CREATE POLICY tenant_restore ON restore_request FOR SELECT TO tenant_app
  USING (snapshot_id IN (SELECT snapshot_id FROM snapshot));

-- ---------------------------------------------------------------------
-- Append-only audit log: UPDATE / DELETE / TRUNCATE are refused.
-- ---------------------------------------------------------------------
CREATE OR REPLACE FUNCTION audit_log_immutable() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  RAISE EXCEPTION 'audit_log is append-only (% refused)', TG_OP USING ERRCODE = '42501';
END $$;

DROP TRIGGER IF EXISTS audit_no_update   ON audit_log;
DROP TRIGGER IF EXISTS audit_no_truncate ON audit_log;
CREATE TRIGGER audit_no_update   BEFORE UPDATE OR DELETE ON audit_log
  FOR EACH ROW EXECUTE FUNCTION audit_log_immutable();
CREATE TRIGGER audit_no_truncate BEFORE TRUNCATE ON audit_log
  FOR EACH STATEMENT EXECUTE FUNCTION audit_log_immutable();
REVOKE UPDATE, DELETE, TRUNCATE ON audit_log FROM PUBLIC;

-- ---------------------------------------------------------------------
-- Audit triggers: restores, failovers, deletions
-- The acting user comes from the session setting app.actor.
-- t_restore_audit (report 2.3): every restore status change is logged with
-- old and new status; an INSERT logs old_status = NULL.
-- ---------------------------------------------------------------------
CREATE OR REPLACE FUNCTION trg_audit_restore() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  IF TG_OP = 'UPDATE' AND NEW.status IS NOT DISTINCT FROM OLD.status THEN
    RETURN NEW;                               -- UPDATE OF status that changed nothing
  END IF;
  INSERT INTO audit_log (changed_by, action, object_type, object_id, restore_id, old_status,
                         new_status, details)
  VALUES (_actor(), 'restore_' || NEW.status, 'restore', NEW.restore_id::text, NEW.restore_id,
          CASE WHEN TG_OP = 'UPDATE' THEN OLD.status END, NEW.status,
          jsonb_build_object('snapshot_id', NEW.snapshot_id, 'node_id', NEW.node_id));
  RETURN NEW;
END $$;

CREATE OR REPLACE FUNCTION audit_failover() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  INSERT INTO audit_log (changed_by, action, object_type, object_id, details)
  VALUES (COALESCE(NULLIF(current_setting('app.actor', true), ''), NEW.requested_by, 'system'),
          NEW.kind || '_' || NEW.status, 'failover', NEW.failover_id::text,
          jsonb_build_object('from_site', NEW.from_site, 'to_site', NEW.to_site,
                             'database_id', NEW.database_id));
  RETURN NULL;
END $$;

CREATE OR REPLACE FUNCTION audit_snapshot_delete() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  INSERT INTO audit_log (changed_by, action, object_type, object_id, details)
  VALUES (COALESCE(NULLIF(current_setting('app.actor', true), ''), 'retention'),
          'snapshot_deleted', 'snapshot', OLD.snapshot_id::text,
          jsonb_build_object('job_id', OLD.job_id, 'node_id', OLD.node_id,
                             'size_bytes', OLD.size_bytes, 'expires_at', OLD.expires_at));
  RETURN NULL;
END $$;

DROP TRIGGER IF EXISTS aud_restore_ins ON restore_request;
DROP TRIGGER IF EXISTS aud_restore_upd ON restore_request;
DROP TRIGGER IF EXISTS t_restore_audit ON restore_request;
DROP TRIGGER IF EXISTS aud_failover    ON failover_event;
DROP TRIGGER IF EXISTS aud_snap_del    ON snapshot;
CREATE TRIGGER t_restore_audit AFTER INSERT OR UPDATE OF status ON restore_request
  FOR EACH ROW EXECUTE FUNCTION trg_audit_restore();
CREATE TRIGGER aud_failover AFTER INSERT ON failover_event
  FOR EACH ROW EXECUTE FUNCTION audit_failover();
CREATE TRIGGER aud_snap_del AFTER DELETE ON snapshot
  FOR EACH ROW EXECUTE FUNCTION audit_snapshot_delete();
