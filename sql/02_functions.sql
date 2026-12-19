-- =====================================================================
-- SafeNest Cloud - transactional logic (sections 6, 9, 12 of the docs)
--
-- Lock order used by every function that touches several rows
-- (documented in 6.3 as "rows are locked in a fixed order"):
--        storage_node  ->  quota_billing  ->  job / snapshot / restore rows
--
-- Custom SQLSTATE codes (mapped to HTTP codes by the API):
--   SN001 no free restore slot (retryable)     SN002 snapshot not restorable
--   SN003 residency violation                   SN004 two-person rule violated
--   SN005 object not found                      SN006 node offline
-- =====================================================================

-- ---------------------------------------------------------------------
-- Residency flag inheritance (needed by logical-replication row filters)
-- ---------------------------------------------------------------------
CREATE OR REPLACE FUNCTION trg_res_from_client() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  SELECT COALESCE(c.in_country_only, FALSE) INTO NEW.in_country_only
    FROM client c WHERE c.client_id = NEW.client_id;
  RETURN NEW;
END $$;

CREATE OR REPLACE FUNCTION trg_res_job() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  SELECT COALESCE(d.in_country_only, FALSE) INTO NEW.in_country_only
    FROM protected_database d WHERE d.database_id = NEW.database_id;
  RETURN NEW;
END $$;

CREATE OR REPLACE FUNCTION trg_res_snapshot() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  SELECT COALESCE(j.in_country_only, FALSE) INTO NEW.in_country_only
    FROM backup_job j WHERE j.job_id = NEW.job_id AND j.scheduled_at = NEW.scheduled_at;
  RETURN NEW;
END $$;

CREATE OR REPLACE FUNCTION trg_res_restore() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  SELECT COALESCE(s.in_country_only, FALSE) INTO NEW.in_country_only
    FROM snapshot s WHERE s.snapshot_id = NEW.snapshot_id;
  RETURN NEW;
END $$;

DROP TRIGGER IF EXISTS res_pdb     ON protected_database;
DROP TRIGGER IF EXISTS res_quota   ON quota_billing;
DROP TRIGGER IF EXISTS res_job     ON backup_job;
DROP TRIGGER IF EXISTS res_snap    ON snapshot;
DROP TRIGGER IF EXISTS res_restore ON restore_request;
CREATE TRIGGER res_pdb     BEFORE INSERT ON protected_database FOR EACH ROW EXECUTE FUNCTION trg_res_from_client();
CREATE TRIGGER res_quota   BEFORE INSERT ON quota_billing      FOR EACH ROW EXECUTE FUNCTION trg_res_from_client();
CREATE TRIGGER res_job     BEFORE INSERT ON backup_job         FOR EACH ROW EXECUTE FUNCTION trg_res_job();
CREATE TRIGGER res_snap    BEFORE INSERT ON snapshot           FOR EACH ROW EXECUTE FUNCTION trg_res_snapshot();
CREATE TRIGGER res_restore BEFORE INSERT ON restore_request   FOR EACH ROW EXECUTE FUNCTION trg_res_restore();

-- When a client flips to in_country_only, propagate the flag to its rows
-- (the logical-replication row filters then remove them from the cloud).
CREATE OR REPLACE FUNCTION client_residency_changed() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  IF NEW.in_country_only IS DISTINCT FROM OLD.in_country_only THEN
    UPDATE quota_billing      SET in_country_only = NEW.in_country_only WHERE client_id = NEW.client_id;
    UPDATE protected_database SET in_country_only = NEW.in_country_only WHERE client_id = NEW.client_id;
    UPDATE backup_job j SET in_country_only = NEW.in_country_only
      FROM protected_database d WHERE d.database_id = j.database_id AND d.client_id = NEW.client_id;
    UPDATE snapshot s SET in_country_only = NEW.in_country_only
      FROM backup_job j, protected_database d
      WHERE j.job_id = s.job_id AND j.scheduled_at = s.scheduled_at
        AND d.database_id = j.database_id AND d.client_id = NEW.client_id;
    UPDATE restore_request r SET in_country_only = NEW.in_country_only
      FROM snapshot s, backup_job j, protected_database d
      WHERE s.snapshot_id = r.snapshot_id AND j.job_id = s.job_id AND j.scheduled_at = s.scheduled_at
        AND d.database_id = j.database_id AND d.client_id = NEW.client_id;
  END IF;
  RETURN NEW;
END $$;
DROP TRIGGER IF EXISTS client_res_changed ON client;
CREATE TRIGGER client_res_changed AFTER UPDATE OF in_country_only ON client
  FOR EACH ROW EXECUTE FUNCTION client_residency_changed();

-- ---------------------------------------------------------------------
-- FR1 / 6.2  Backup jobs: idempotent registration + start
-- A retry reuses request_key and scheduled_at, so the UNIQUE constraint
-- turns the duplicate into a no-op and the original job id is returned.
-- ---------------------------------------------------------------------
CREATE OR REPLACE FUNCTION register_backup_job(
  p_database_id bigint, p_job_type text, p_request_key uuid, p_scheduled_at timestamptz)
RETURNS TABLE (o_job_id bigint, o_created boolean)
LANGUAGE plpgsql AS $$
DECLARE v_id bigint;
BEGIN
  INSERT INTO backup_job (database_id, job_type, status, request_key, scheduled_at)
  VALUES (p_database_id, p_job_type, 'queued', p_request_key, p_scheduled_at)
  ON CONFLICT (database_id, request_key, scheduled_at) DO NOTHING
  RETURNING job_id INTO v_id;

  IF v_id IS NOT NULL THEN
    RETURN QUERY SELECT v_id, TRUE;
  ELSE
    RETURN QUERY SELECT j.job_id, FALSE FROM backup_job j
      WHERE j.database_id = p_database_id AND j.request_key = p_request_key
        AND j.scheduled_at = p_scheduled_at;
  END IF;
END $$;

CREATE OR REPLACE FUNCTION start_backup_job(p_job_id bigint, p_scheduled_at timestamptz)
RETURNS boolean LANGUAGE plpgsql AS $$
BEGIN
  UPDATE backup_job SET status = 'running'
   WHERE job_id = p_job_id AND scheduled_at = p_scheduled_at AND status = 'queued';
  RETURN FOUND;
END $$;

-- ---------------------------------------------------------------------
-- FR2 / FR4 / 6.2  Register a snapshot and bill for it - atomically.
-- Returns the snapshot id, or NULL when the snapshot was rejected; the job
-- status then says why (checksum_failed / quota_exceeded / residency_blocked).
-- ---------------------------------------------------------------------
CREATE OR REPLACE FUNCTION register_snapshot(
  p_job_id bigint, p_job_scheduled_at timestamptz, p_node_id int, p_size_bytes bigint,
  p_reported_checksum text, p_computed_checksum text, p_expires_at timestamptz,
  p_locator text DEFAULT NULL)
RETURNS bigint LANGUAGE plpgsql AS $$
DECLARE
  v_job  record;
  v_node record;
  v_rate numeric;
  v_id   bigint;
BEGIN
  -- retry of an already registered snapshot: same answer, no second charge
  SELECT snapshot_id INTO v_id FROM snapshot
   WHERE job_id = p_job_id AND scheduled_at = p_job_scheduled_at AND node_id = p_node_id;
  IF FOUND THEN RETURN v_id; END IF;

  SELECT j.database_id, j.job_type, d.client_id, c.in_country_only, c.plan
    INTO v_job
    FROM backup_job j
    JOIN protected_database d ON d.database_id = j.database_id
    JOIN client c ON c.client_id = d.client_id
   WHERE j.job_id = p_job_id AND j.scheduled_at = p_job_scheduled_at;
  IF NOT FOUND THEN
    RAISE EXCEPTION 'backup job % not found', p_job_id USING ERRCODE = 'SN005';
  END IF;

  -- 1. integrity: the snapshot is only inserted after its checksum is verified
  IF p_reported_checksum !~ '^[0-9a-f]{64}$' OR p_reported_checksum <> p_computed_checksum THEN
    UPDATE backup_job SET status = 'checksum_failed', finished_at = now()
     WHERE job_id = p_job_id AND scheduled_at = p_job_scheduled_at;
    INSERT INTO audit_log (actor, action, object_type, object_id, details)
    VALUES (COALESCE(NULLIF(current_setting('app.actor', true), ''), 'system'),
            'checksum_failed', 'job', p_job_id::text,
            jsonb_build_object('reported', p_reported_checksum, 'computed', p_computed_checksum));
    RETURN NULL;
  END IF;

  -- 2. residency: restricted clients never leave Lahore/Karachi
  IF v_job.in_country_only AND
     (SELECT site FROM storage_node WHERE node_id = p_node_id) = 'C' THEN
    UPDATE backup_job SET status = 'residency_blocked', finished_at = now()
     WHERE job_id = p_job_id AND scheduled_at = p_job_scheduled_at;
    INSERT INTO audit_log (actor, action, object_type, object_id, details)
    VALUES (COALESCE(NULLIF(current_setting('app.actor', true), ''), 'system'),
            'residency_blocked', 'job', p_job_id::text, jsonb_build_object('node_id', p_node_id));
    RETURN NULL;
  END IF;

  BEGIN  -- sub-transaction: a CHECK failure undoes every change made inside
    -- lock order: node -> quota
    SELECT * INTO v_node FROM storage_node WHERE node_id = p_node_id FOR UPDATE;
    IF NOT FOUND THEN
      RAISE EXCEPTION 'storage node % not found', p_node_id USING ERRCODE = 'SN005';
    END IF;
    IF v_node.status = 'offline' THEN
      RAISE EXCEPTION 'storage node % is offline', p_node_id USING ERRCODE = 'SN006';
    END IF;
    SELECT usd_per_gb INTO v_rate FROM plan_rate WHERE plan = v_job.plan;
    PERFORM 1 FROM quota_billing WHERE client_id = v_job.client_id FOR UPDATE;

    INSERT INTO snapshot (job_id, scheduled_at, node_id, size_bytes, checksum, verified,
                          expires_at, locator)
    VALUES (p_job_id, p_job_scheduled_at, p_node_id, p_size_bytes, p_reported_checksum, TRUE,
            p_expires_at, p_locator)
    RETURNING snapshot_id INTO v_id;

    UPDATE storage_node SET used_bytes = used_bytes + p_size_bytes WHERE node_id = p_node_id;
    UPDATE quota_billing
       SET used_bytes = used_bytes + p_size_bytes,
           amount_due = amount_due + round(p_size_bytes::numeric / 1e9 * COALESCE(v_rate, 0.03), 2)
     WHERE client_id = v_job.client_id;
    UPDATE backup_job SET status = 'succeeded', finished_at = now()
     WHERE job_id = p_job_id AND scheduled_at = p_job_scheduled_at;
  EXCEPTION WHEN check_violation THEN
    -- quota or node capacity exceeded: nothing above was kept
    UPDATE backup_job SET status = 'quota_exceeded', finished_at = now()
     WHERE job_id = p_job_id AND scheduled_at = p_job_scheduled_at;
    INSERT INTO audit_log (actor, action, object_type, object_id, details)
    VALUES (COALESCE(NULLIF(current_setting('app.actor', true), ''), 'system'),
            'quota_exceeded', 'job', p_job_id::text,
            jsonb_build_object('client_id', v_job.client_id, 'size_bytes', p_size_bytes));
    RETURN NULL;
  END;
  RETURN v_id;
END $$;

-- Re-verify a stored artifact (periodic integrity scan / restore drill).
-- A mismatch flips verified to FALSE, so it can never be offered for restore.
CREATE OR REPLACE FUNCTION verify_snapshot(p_snapshot_id bigint, p_recomputed_checksum text)
RETURNS boolean LANGUAGE plpgsql AS $$
DECLARE v_stored text;
BEGIN
  SELECT checksum INTO v_stored FROM snapshot WHERE snapshot_id = p_snapshot_id FOR UPDATE;
  IF NOT FOUND THEN
    RAISE EXCEPTION 'snapshot % not found', p_snapshot_id USING ERRCODE = 'SN005';
  END IF;
  IF v_stored = p_recomputed_checksum THEN
    UPDATE snapshot SET verified = TRUE WHERE snapshot_id = p_snapshot_id;
    RETURN TRUE;
  END IF;
  UPDATE snapshot SET verified = FALSE WHERE snapshot_id = p_snapshot_id;
  INSERT INTO audit_log (actor, action, object_type, object_id, details)
  VALUES (COALESCE(NULLIF(current_setting('app.actor', true), ''), 'system'),
          'checksum_failed', 'snapshot', p_snapshot_id::text,
          jsonb_build_object('stored', v_stored, 'recomputed', p_recomputed_checksum));
  RETURN FALSE;
END $$;

-- ---------------------------------------------------------------------
-- FR3 / 6.1  Reserve a restore slot.
-- The documented statement: one conditional UPDATE locks the node row and
-- prevents overbooking; the INSERT only happens for a verified snapshot.
-- If no row is inserted the function raises, which rolls the slot back.
-- ---------------------------------------------------------------------
CREATE OR REPLACE FUNCTION reserve_restore_slot(p_node_id int, p_snapshot_id bigint)
RETURNS bigint LANGUAGE plpgsql AS $$
DECLARE
  v_restore_id bigint;
  v_snap record;
BEGIN
  WITH slot AS (
    UPDATE storage_node SET free_slots = free_slots - 1
     WHERE node_id = p_node_id AND free_slots > 0 AND status <> 'offline'
    RETURNING node_id),
  ins AS (
    INSERT INTO restore_request (snapshot_id, node_id, status)
    SELECT s.snapshot_id, slot.node_id, 'reserved'
      FROM slot JOIN snapshot s ON s.node_id = slot.node_id
     WHERE s.snapshot_id = p_snapshot_id AND s.verified AND s.expires_at > now()
    RETURNING restore_id)
  SELECT restore_id INTO v_restore_id FROM ins;

  IF v_restore_id IS NOT NULL THEN
    RETURN v_restore_id;
  END IF;

  -- Nothing inserted: explain why. The exception aborts the transaction,
  -- so a slot decremented by the CTE above is rolled back automatically.
  SELECT s.verified, s.expires_at, s.node_id INTO v_snap
    FROM snapshot s WHERE s.snapshot_id = p_snapshot_id;
  IF NOT FOUND THEN
    RAISE EXCEPTION 'snapshot % does not exist', p_snapshot_id USING ERRCODE = 'SN005';
  ELSIF NOT v_snap.verified THEN
    RAISE EXCEPTION 'snapshot % is not verified', p_snapshot_id USING ERRCODE = 'SN002';
  ELSIF v_snap.expires_at <= now() THEN
    RAISE EXCEPTION 'snapshot % has expired', p_snapshot_id USING ERRCODE = 'SN002';
  ELSIF v_snap.node_id <> p_node_id THEN
    RAISE EXCEPTION 'snapshot % is not stored on node %', p_snapshot_id, p_node_id
      USING ERRCODE = 'SN002';
  ELSE
    RAISE EXCEPTION 'no free restore slot on node %', p_node_id USING ERRCODE = 'SN001';
  END IF;
END $$;

CREATE OR REPLACE FUNCTION start_restore(p_restore_id bigint) RETURNS boolean
LANGUAGE plpgsql AS $$
BEGIN
  UPDATE restore_request SET status = 'running'
   WHERE restore_id = p_restore_id AND status = 'reserved';
  RETURN FOUND;
END $$;

-- The slot is returned when the restore completes or fails. Idempotent.
CREATE OR REPLACE FUNCTION release_restore_slot(p_restore_id bigint, p_outcome text)
RETURNS boolean LANGUAGE plpgsql AS $$
DECLARE v_node int;
BEGIN
  IF p_outcome NOT IN ('completed', 'failed') THEN
    RAISE EXCEPTION 'outcome must be completed or failed';
  END IF;
  SELECT node_id INTO v_node FROM restore_request WHERE restore_id = p_restore_id;
  IF NOT FOUND THEN RETURN FALSE; END IF;

  PERFORM 1 FROM storage_node WHERE node_id = v_node FOR UPDATE;     -- node first
  UPDATE restore_request SET status = p_outcome, completed_at = now()
   WHERE restore_id = p_restore_id AND status IN ('reserved', 'running');
  IF NOT FOUND THEN RETURN FALSE; END IF;                             -- already released
  UPDATE storage_node SET free_slots = LEAST(free_slots + 1, max_slots) WHERE node_id = v_node;
  RETURN TRUE;
END $$;

-- ---------------------------------------------------------------------
-- FR6 / section 9  Retention purge that respects dependencies.
--
--  * full        is needed while a later, unexpired incremental or log exists
--                in the same chain (no newer full in between)
--  * incremental is needed while a later, unexpired incremental or log exists
--                in the same chain
--  * log         is independent (the PITR window is bounded by log retention)
--  * a snapshot that appears in restore history is kept (audit trail / FK)
-- ---------------------------------------------------------------------
CREATE OR REPLACE FUNCTION _delete_snapshots(p_ids bigint[])
RETURNS TABLE (o_purged bigint, o_freed bigint) LANGUAGE plpgsql AS $$
BEGIN
  -- lock order: storage_node -> quota_billing
  PERFORM 1 FROM storage_node
   WHERE node_id IN (SELECT node_id FROM snapshot WHERE snapshot_id = ANY (p_ids))
   ORDER BY node_id FOR UPDATE;
  PERFORM 1 FROM quota_billing
   WHERE client_id IN (SELECT d.client_id FROM snapshot s
                         JOIN backup_job j ON j.job_id = s.job_id AND j.scheduled_at = s.scheduled_at
                         JOIN protected_database d ON d.database_id = j.database_id
                        WHERE s.snapshot_id = ANY (p_ids))
   ORDER BY client_id FOR UPDATE;

  RETURN QUERY
  WITH del AS (
    DELETE FROM snapshot WHERE snapshot_id = ANY (p_ids)
    RETURNING snapshot_id, node_id, size_bytes, job_id, scheduled_at),
  per_node AS (SELECT node_id, sum(size_bytes) AS b FROM del GROUP BY node_id),
  upd_n AS (
    UPDATE storage_node n SET used_bytes = n.used_bytes - p.b
      FROM per_node p WHERE n.node_id = p.node_id RETURNING 1),
  per_client AS (
    SELECT d.client_id, sum(x.size_bytes) AS b
      FROM del x
      JOIN backup_job j ON j.job_id = x.job_id AND j.scheduled_at = x.scheduled_at
      JOIN protected_database d ON d.database_id = j.database_id
     GROUP BY d.client_id),
  upd_c AS (
    UPDATE quota_billing q SET used_bytes = q.used_bytes - c.b
      FROM per_client c WHERE q.client_id = c.client_id RETURNING 1)
  SELECT count(*)::bigint, COALESCE(sum(size_bytes), 0)::bigint FROM del;
END $$;

CREATE OR REPLACE FUNCTION purge_expired_snapshots(p_batch int DEFAULT 10000)
RETURNS TABLE (o_purged bigint, o_freed bigint) LANGUAGE plpgsql AS $$
DECLARE v_ids bigint[];
BEGIN
  -- Set-based (one pass, window functions) instead of a correlated check per
  -- snapshot, so it scales to the full 800,000-snapshot catalog:
  --   chain_start = scheduled_at of the latest full backup up to this row
  --   last_live   = newest unexpired incremental/log of the same chain
  -- a full/incremental that is older than last_live is still needed.
  WITH exp_db AS (
    SELECT DISTINCT j.database_id
      FROM snapshot s
      JOIN backup_job j ON j.job_id = s.job_id AND j.scheduled_at = s.scheduled_at
     WHERE s.expires_at <= now()),
  ev AS (
    SELECT s.snapshot_id, j.database_id, j.job_type, j.scheduled_at, s.expires_at
      FROM exp_db d
      JOIN backup_job j ON j.database_id = d.database_id
      JOIN snapshot s   ON s.job_id = j.job_id AND s.scheduled_at = j.scheduled_at),
  chained AS (
    SELECT ev.*,
           max(CASE WHEN job_type = 'full' THEN scheduled_at END)
             OVER (PARTITION BY database_id ORDER BY scheduled_at, snapshot_id) AS chain_start
      FROM ev),
  need AS (
    SELECT chained.*,
           max(CASE WHEN job_type IN ('incremental', 'log') AND expires_at > now()
                    THEN scheduled_at END)
             OVER (PARTITION BY database_id, chain_start) AS last_live
      FROM chained)
  SELECT array_agg(q.snapshot_id) INTO v_ids FROM (
    SELECT n.snapshot_id
      FROM need n
     WHERE n.expires_at <= now()
       AND NOT (n.job_type IN ('full', 'incremental')
                AND n.last_live IS NOT NULL AND n.last_live > n.scheduled_at)
       AND NOT EXISTS (SELECT 1 FROM restore_request r WHERE r.snapshot_id = n.snapshot_id)
     ORDER BY n.expires_at
     LIMIT p_batch) q;

  IF v_ids IS NULL THEN
    RETURN QUERY SELECT 0::bigint, 0::bigint;
  ELSE
    RETURN QUERY SELECT * FROM _delete_snapshots(v_ids);
  END IF;
END $$;

-- Manual purge needs two different people (section 12).
CREATE OR REPLACE FUNCTION request_manual_purge(p_snapshot_id bigint, p_requested_by text, p_reason text)
RETURNS bigint LANGUAGE plpgsql AS $$
DECLARE v_id bigint;
BEGIN
  PERFORM 1 FROM snapshot WHERE snapshot_id = p_snapshot_id;
  IF NOT FOUND THEN
    RAISE EXCEPTION 'snapshot % not found', p_snapshot_id USING ERRCODE = 'SN005';
  END IF;
  INSERT INTO purge_request (snapshot_id, reason, requested_by)
  VALUES (p_snapshot_id, p_reason, p_requested_by) RETURNING request_id INTO v_id;
  INSERT INTO audit_log (actor, action, object_type, object_id, details)
  VALUES (p_requested_by, 'manual_purge_requested', 'snapshot', p_snapshot_id::text,
          jsonb_build_object('request_id', v_id, 'reason', p_reason));
  RETURN v_id;
END $$;

CREATE OR REPLACE FUNCTION approve_manual_purge(p_request_id bigint, p_approver text)
RETURNS boolean LANGUAGE plpgsql AS $$
DECLARE v_req purge_request;
BEGIN
  SELECT * INTO v_req FROM purge_request WHERE request_id = p_request_id FOR UPDATE;
  IF NOT FOUND THEN
    RAISE EXCEPTION 'purge request % not found', p_request_id USING ERRCODE = 'SN005';
  END IF;
  IF v_req.executed THEN RETURN FALSE; END IF;
  IF v_req.requested_by = p_approver THEN
    RAISE EXCEPTION 'two-person rule: % cannot approve their own purge request', p_approver
      USING ERRCODE = 'SN004';
  END IF;
  IF EXISTS (SELECT 1 FROM restore_request
              WHERE snapshot_id = v_req.snapshot_id AND status IN ('reserved', 'running')) THEN
    RAISE EXCEPTION 'snapshot % has an active restore', v_req.snapshot_id USING ERRCODE = 'SN002';
  END IF;
  UPDATE purge_request SET approved_by = p_approver, approved_at = now(), executed = TRUE
   WHERE request_id = p_request_id;
  PERFORM _delete_snapshots(ARRAY[v_req.snapshot_id]);
  INSERT INTO audit_log (actor, action, object_type, object_id, details)
  VALUES (p_approver, 'manual_purge_executed', 'snapshot', v_req.snapshot_id::text,
          jsonb_build_object('request_id', p_request_id, 'requested_by', v_req.requested_by));
  RETURN TRUE;
END $$;

-- ---------------------------------------------------------------------
-- FR5  Choose the recovery chain for a point-in-time restore.
-- Returns base full + incrementals + the log segments that cover the target.
-- The caller must check `verified` on every row (an unverified link means
-- the chain is not restorable). Run it under SERIALIZABLE (see services.py).
-- ---------------------------------------------------------------------
CREATE OR REPLACE FUNCTION recovery_chain(p_database_id bigint, p_target timestamptz)
RETURNS TABLE (seq int, snapshot_id bigint, job_type text, scheduled_at timestamptz,
               node_id int, size_bytes bigint, checksum text, verified boolean, locator text)
LANGUAGE sql STABLE AS $$
  WITH cand AS (                       -- one snapshot per job, best copy first
    SELECT DISTINCT ON (s.job_id, s.scheduled_at)
           s.snapshot_id, j.job_type, j.scheduled_at, s.node_id, s.size_bytes,
           s.checksum::text AS checksum, s.verified, s.locator, s.expires_at
      FROM backup_job j
      JOIN snapshot s ON s.job_id = j.job_id AND s.scheduled_at = j.scheduled_at
     WHERE j.database_id = p_database_id AND j.status = 'succeeded'
     ORDER BY s.job_id, s.scheduled_at, s.verified DESC, s.snapshot_id),
  base AS (
    SELECT * FROM cand
     WHERE job_type = 'full' AND scheduled_at <= p_target AND verified AND expires_at > now()
     ORDER BY scheduled_at DESC LIMIT 1),
  incs AS (
    SELECT c.* FROM cand c, base b
     WHERE c.job_type = 'incremental' AND c.scheduled_at > b.scheduled_at
       AND c.scheduled_at <= p_target),
  anchor AS (
    SELECT max(scheduled_at) AS at FROM (SELECT scheduled_at FROM base
                                         UNION ALL SELECT scheduled_at FROM incs) x),
  logs AS (
    SELECT c.* FROM cand c, anchor a
     WHERE c.job_type = 'log' AND c.scheduled_at > a.at AND c.scheduled_at <= p_target
    UNION ALL
    (SELECT c.* FROM cand c, anchor a
      WHERE c.job_type = 'log' AND c.scheduled_at > p_target AND c.scheduled_at > a.at
      ORDER BY c.scheduled_at LIMIT 1)),
  chain AS (
    SELECT 0 AS rank, * FROM base
    UNION ALL SELECT 1, * FROM incs
    UNION ALL SELECT 2, * FROM logs)
  SELECT (row_number() OVER (ORDER BY rank, scheduled_at))::int,
         snapshot_id, job_type, scheduled_at, node_id, size_bytes, checksum, verified, locator
    FROM chain
   ORDER BY 1;
$$;
