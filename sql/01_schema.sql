-- =====================================================================
-- SafeNest Cloud - catalog schema (PostgreSQL 15+)
-- Report sections 2.1 (ER model), 3.5 (indexes), 5.1 (fragment keys).
--
-- Names follow the Assignment-4 report exactly, so the report's SQL
-- (Q1-Q5, procedures, triggers, plans) runs unchanged:
--   client.residency_restricted, <child>.restricted (denormalised copy),
--   storage_node.site IN ('LHR','KHI','CLD'), total_slots/free_slots,
--   protected_database.size_gb/rpo_min/rto_min,
--   backup_job.status 'success'|'failed'..., restore_request.status
--   'queued'|'running'|'done'|'failed', audit_log(restore_id, old_status, ...).
--
-- Additions that the report does not draw but the system needs:
--   backup_job.job_type/request_key (idempotent retries), snapshot.locator,
--   storage_node.capacity_bytes/used_bytes/status, plan_rate, failover_event,
--   purge_request (two-person purge), replica (dependency graph),
--   telemetry_event (only used when MongoDB is not configured).
-- The script is idempotent: it can be run any number of times.
-- =====================================================================

CREATE TABLE IF NOT EXISTS client (
  client_id            BIGSERIAL PRIMARY KEY,
  name                 TEXT NOT NULL,
  contact_email        TEXT NOT NULL UNIQUE,                 -- candidate key (BCNF row of 2.1)
  region               TEXT NOT NULL CHECK (region IN ('PB','SD','INTL')),
  plan                 TEXT NOT NULL,
  sla                  TEXT NOT NULL DEFAULT 'silver',
  residency_restricted BOOLEAN NOT NULL DEFAULT FALSE,
  -- restricted clients can only be PB or SD, so no restricted fragment is ever allocated to the cloud
  CHECK (NOT residency_restricted OR region <> 'INTL')
);

CREATE TABLE IF NOT EXISTS protected_database (
  database_id BIGSERIAL PRIMARY KEY,
  client_id   BIGINT NOT NULL REFERENCES client,
  engine      TEXT NOT NULL,
  size_gb     NUMERIC(12,2) CHECK (size_gb >= 0),
  rpo_min     INT NOT NULL CHECK (rpo_min > 0),
  rto_min     INT NOT NULL CHECK (rto_min > 0),
  restricted  BOOLEAN NOT NULL DEFAULT FALSE
);

CREATE TABLE IF NOT EXISTS storage_node (
  node_id        SERIAL PRIMARY KEY,
  site           TEXT NOT NULL CHECK (site IN ('LHR','KHI','CLD')),
  total_slots    INT NOT NULL,
  free_slots     INT NOT NULL,
  capacity_bytes BIGINT NOT NULL,
  used_bytes     BIGINT NOT NULL DEFAULT 0 CHECK (used_bytes >= 0 AND used_bytes <= capacity_bytes),
  status         TEXT NOT NULL DEFAULT 'online' CHECK (status IN ('online','degraded','offline')),
  CHECK (free_slots BETWEEN 0 AND total_slots)
);

CREATE TABLE IF NOT EXISTS backup_job (
  job_id       BIGSERIAL,
  database_id  BIGINT NOT NULL REFERENCES protected_database,
  job_type     TEXT CHECK (job_type IN ('full','incremental','log')),
  status       TEXT NOT NULL CHECK (status IN
                 ('queued','running','success','failed',
                  'checksum_failed','quota_exceeded','residency_blocked')),
  request_key  UUID NOT NULL,
  scheduled_at TIMESTAMPTZ NOT NULL,
  received_at  TIMESTAMPTZ NOT NULL DEFAULT now(),   -- when the agent's report arrived (late = received - scheduled)
  finished_at  TIMESTAMPTZ,
  bytes        BIGINT,
  restricted   BOOLEAN NOT NULL DEFAULT FALSE,
  PRIMARY KEY (job_id, scheduled_at),
  UNIQUE (database_id, request_key, scheduled_at)
) PARTITION BY RANGE (scheduled_at);

-- Documented partition (December 2026) ...
CREATE TABLE IF NOT EXISTS backup_job_2026_12 PARTITION OF backup_job
  FOR VALUES FROM ('2026-12-01 00:00:00+00') TO ('2027-01-01 00:00:00+00');
-- ... and a catch-all so a very late agent retry never fails an insert.
CREATE TABLE IF NOT EXISTS backup_job_default PARTITION OF backup_job DEFAULT;

CREATE TABLE IF NOT EXISTS snapshot (
  snapshot_id  BIGSERIAL PRIMARY KEY,
  job_id       BIGINT NOT NULL,
  scheduled_at TIMESTAMPTZ NOT NULL,
  node_id      INT NOT NULL REFERENCES storage_node,
  checksum     CHAR(64) NOT NULL,
  verified     BOOLEAN NOT NULL DEFAULT FALSE,
  size_bytes   BIGINT NOT NULL CHECK (size_bytes >= 0),
  expires_at   TIMESTAMPTZ NOT NULL,
  restricted   BOOLEAN NOT NULL DEFAULT FALSE,
  locator      TEXT,
  FOREIGN KEY (job_id, scheduled_at) REFERENCES backup_job (job_id, scheduled_at),
  UNIQUE (job_id, scheduled_at, node_id)
);

CREATE TABLE IF NOT EXISTS restore_request (
  restore_id   BIGSERIAL PRIMARY KEY,
  snapshot_id  BIGINT NOT NULL REFERENCES snapshot,
  node_id      INT NOT NULL REFERENCES storage_node,
  status       TEXT NOT NULL CHECK (status IN ('queued','running','done','failed')),
  requested_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  finished_at  TIMESTAMPTZ,
  restricted   BOOLEAN NOT NULL DEFAULT FALSE
);

CREATE TABLE IF NOT EXISTS quota_billing (
  client_id   BIGINT PRIMARY KEY REFERENCES client,
  quota_bytes BIGINT NOT NULL,
  used_bytes  BIGINT NOT NULL DEFAULT 0 CHECK (used_bytes >= 0 AND used_bytes <= quota_bytes),
  amount_due  NUMERIC(12,2) NOT NULL DEFAULT 0,
  restricted  BOOLEAN NOT NULL DEFAULT FALSE
);

-- ---------------------------------------------------------------------
-- Supporting tables
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS plan_rate (            -- usage-based billing (FR4)
  plan       TEXT PRIMARY KEY,
  usd_per_gb NUMERIC(8,4) NOT NULL
);
-- the report bills a flat USD 0.02 per GB (5 GB -> 0.10); the table lets a plan override it
INSERT INTO plan_rate VALUES ('basic', 0.0200), ('standard', 0.0200), ('premium', 0.0200)
  ON CONFLICT DO NOTHING;

CREATE TABLE IF NOT EXISTS failover_event (        -- FR5
  failover_id  BIGSERIAL PRIMARY KEY,
  kind         TEXT NOT NULL CHECK (kind IN ('failover','switchover','pitr','restore_drill')),
  from_site    TEXT CHECK (from_site IN ('LHR','KHI','CLD')),
  to_site      TEXT CHECK (to_site IN ('LHR','KHI','CLD')),
  database_id  BIGINT,
  status       TEXT NOT NULL DEFAULT 'started',
  requested_by TEXT,
  started_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
  completed_at TIMESTAMPTZ,
  details      JSONB NOT NULL DEFAULT '{}'
);

-- One append-only table. The restore trigger fills restore_id/old_status/new_status
-- (the report's audit_log); every other security event fills action/object_*/details.
CREATE TABLE IF NOT EXISTS audit_log (
  audit_id    BIGSERIAL PRIMARY KEY,
  changed_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
  changed_by  TEXT NOT NULL DEFAULT 'system',
  action      TEXT NOT NULL DEFAULT 'restore_status',
  object_type TEXT NOT NULL DEFAULT 'restore',
  object_id   TEXT,
  restore_id  BIGINT,
  old_status  TEXT,
  new_status  TEXT,
  details     JSONB NOT NULL DEFAULT '{}'
);

CREATE TABLE IF NOT EXISTS purge_request (         -- two-person approval, section 12
  request_id   BIGSERIAL PRIMARY KEY,
  snapshot_id  BIGINT NOT NULL,
  reason       TEXT NOT NULL,
  requested_by TEXT NOT NULL,
  requested_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  approved_by  TEXT,
  approved_at  TIMESTAMPTZ,
  executed     BOOLEAN NOT NULL DEFAULT FALSE,
  CHECK (approved_by IS NULL OR approved_by <> requested_by)
);

CREATE TABLE IF NOT EXISTS replica (               -- relational mirror of the dependency graph
  replica_id  BIGSERIAL PRIMARY KEY,
  database_id BIGINT NOT NULL REFERENCES protected_database,
  node_id     INT NOT NULL REFERENCES storage_node,
  UNIQUE (database_id, node_id)
);

CREATE TABLE IF NOT EXISTS telemetry_event (       -- used only when MongoDB is not configured
  event_id      BIGINT PRIMARY KEY,
  client_id     BIGINT,
  database_id   BIGINT,
  type          TEXT NOT NULL,
  event_time    TIMESTAMPTZ NOT NULL,
  received_time TIMESTAMPTZ NOT NULL,
  details       JSONB NOT NULL DEFAULT '{}'
);

-- ---------------------------------------------------------------------
-- Indexes (report 3.5) - deliberately few on the write-heavy tables.
-- sql/06_optimize.sql drops them inside a transaction to measure the
-- un-tuned baseline and rolls back.
-- ---------------------------------------------------------------------
CREATE INDEX IF NOT EXISTS idx_job_db_time       ON backup_job (database_id, scheduled_at DESC);
CREATE INDEX IF NOT EXISTS idx_snap_job_verified ON snapshot (job_id, scheduled_at) WHERE verified;
CREATE INDEX IF NOT EXISTS idx_snap_expires      ON snapshot (expires_at);
-- pending restore queue: a partial B+ tree over the rows that are still waiting/running
CREATE INDEX IF NOT EXISTS idx_restore_queue     ON restore_request (requested_at)
  WHERE status IN ('queued','running');
CREATE INDEX IF NOT EXISTS idx_pdb_client        ON protected_database (client_id);
-- small tables, needed so that purging a snapshot does not scan restore history
CREATE INDEX IF NOT EXISTS idx_restore_snapshot  ON restore_request (snapshot_id);
CREATE INDEX IF NOT EXISTS idx_replica_node      ON replica (node_id);

-- ---------------------------------------------------------------------
-- Monthly partition management
-- ---------------------------------------------------------------------
CREATE OR REPLACE FUNCTION ensure_job_partition(p_ts timestamptz) RETURNS text
LANGUAGE plpgsql AS $$
DECLARE
  m  date := date_trunc('month', p_ts AT TIME ZONE 'UTC')::date;
  nm text := format('backup_job_%s', to_char(m, 'YYYY_MM'));
BEGIN
  PERFORM pg_advisory_xact_lock(hashtext('ensure_job_partition'));
  IF to_regclass(nm) IS NULL THEN
    EXECUTE format('CREATE TABLE %I PARTITION OF backup_job FOR VALUES FROM (%L) TO (%L)',
                   nm,
                   to_char(m, 'YYYY-MM-DD') || ' 00:00:00+00',
                   to_char((m + interval '1 month')::date, 'YYYY-MM-DD') || ' 00:00:00+00');
    -- the cloud publication filters on `restricted`, so UPDATE/DELETE on a
    -- partition need the full row as replica identity (see 12_replication.sql)
    EXECUTE format('ALTER TABLE %I REPLICA IDENTITY FULL', nm);
  END IF;
  RETURN nm;
END $$;

-- Detach+drop partitions older than p_before, but only if no snapshot references them.
CREATE OR REPLACE FUNCTION drop_old_job_partitions(p_before timestamptz) RETURNS SETOF text
LANGUAGE plpgsql AS $$
DECLARE
  r record; lo timestamptz; hi timestamptz;
BEGIN
  FOR r IN
    SELECT c.relname AS name
    FROM pg_inherits i
    JOIN pg_class c  ON c.oid = i.inhrelid
    JOIN pg_class p  ON p.oid = i.inhparent
    WHERE p.relname = 'backup_job' AND c.relname ~ '^backup_job_[0-9]{4}_[0-9]{2}$'
  LOOP
    lo := (substr(r.name, 12, 4) || '-' || substr(r.name, 17, 2) || '-01 00:00:00+00')::timestamptz;
    hi := lo + interval '1 month';
    IF hi <= p_before
       AND NOT EXISTS (SELECT 1 FROM snapshot WHERE scheduled_at >= lo AND scheduled_at < hi)
    THEN
      EXECUTE format('ALTER TABLE backup_job DETACH PARTITION %I', r.name);
      EXECUTE format('DROP TABLE %I', r.name);
      RETURN NEXT r.name;
    END IF;
  END LOOP;
END $$;

-- Pre-create partitions from 6 months back to 3 months ahead.
DO $$
DECLARE i int;
BEGIN
  FOR i IN -6..3 LOOP
    PERFORM ensure_job_partition(now() + make_interval(months => i));
  END LOOP;
END $$;
