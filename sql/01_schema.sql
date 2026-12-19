-- =====================================================================
-- SafeNest Cloud - catalog schema (PostgreSQL 15+)
-- Implements section 5.2 of the project documentation.
--
-- Additions to the documented schema (each is needed by another section):
--   * in_country_only copied onto replicated tables  -> section 7 (logical
--     replication row filters can only look at columns of the same table)
--   * storage_node.max_slots / status                -> sections 6.1, 7.1
--   * snapshot.locator                               -> where the artifact lives
--   * UNIQUE(job_id, scheduled_at, node_id) on snapshot -> idempotent retries
--   * failover_event, audit_log, purge_request       -> sections 3, 12, 6
--   * replica                                        -> section 5.4 (graph)
--   * telemetry_event                                -> fallback when MongoDB is absent
-- The script is idempotent: it can be run any number of times.
-- =====================================================================

CREATE TABLE IF NOT EXISTS client (
  client_id       BIGSERIAL PRIMARY KEY,
  name            TEXT NOT NULL,
  plan            TEXT NOT NULL,
  sla             TEXT NOT NULL,
  region          TEXT NOT NULL,
  in_country_only BOOLEAN NOT NULL DEFAULT FALSE
);

CREATE TABLE IF NOT EXISTS protected_database (
  database_id     BIGSERIAL PRIMARY KEY,
  client_id       BIGINT NOT NULL REFERENCES client,
  engine          TEXT NOT NULL,
  size_bytes      BIGINT CHECK (size_bytes >= 0),
  rpo_seconds     INT NOT NULL,
  rto_seconds     INT NOT NULL,
  in_country_only BOOLEAN NOT NULL DEFAULT FALSE
);

CREATE TABLE IF NOT EXISTS storage_node (
  node_id        SERIAL PRIMARY KEY,
  site           CHAR(1) NOT NULL CHECK (site IN ('A','B','C')),
  capacity_bytes BIGINT NOT NULL,
  used_bytes     BIGINT NOT NULL DEFAULT 0 CHECK (used_bytes >= 0 AND used_bytes <= capacity_bytes),
  free_slots     INT NOT NULL CHECK (free_slots >= 0),
  max_slots      INT NOT NULL DEFAULT 20,
  status         TEXT NOT NULL DEFAULT 'online' CHECK (status IN ('online','degraded','offline')),
  CHECK (free_slots <= max_slots)
);

CREATE TABLE IF NOT EXISTS backup_job (
  job_id          BIGSERIAL,
  database_id     BIGINT NOT NULL REFERENCES protected_database,
  job_type        TEXT CHECK (job_type IN ('full','incremental','log')),
  status          TEXT NOT NULL CHECK (status IN
                    ('queued','running','succeeded','failed',
                     'checksum_failed','quota_exceeded','residency_blocked')),
  request_key     UUID NOT NULL,
  scheduled_at    TIMESTAMPTZ NOT NULL,
  finished_at     TIMESTAMPTZ,
  in_country_only BOOLEAN NOT NULL DEFAULT FALSE,
  PRIMARY KEY (job_id, scheduled_at),
  UNIQUE (database_id, request_key, scheduled_at)
) PARTITION BY RANGE (scheduled_at);

-- Documented partition (December 2026) ...
CREATE TABLE IF NOT EXISTS backup_job_2026_12 PARTITION OF backup_job
  FOR VALUES FROM ('2026-12-01 00:00:00+00') TO ('2027-01-01 00:00:00+00');
-- ... and a catch-all so a very late agent retry never fails an insert.
CREATE TABLE IF NOT EXISTS backup_job_default PARTITION OF backup_job DEFAULT;

CREATE TABLE IF NOT EXISTS snapshot (
  snapshot_id     BIGSERIAL PRIMARY KEY,
  job_id          BIGINT NOT NULL,
  scheduled_at    TIMESTAMPTZ NOT NULL,
  node_id         INT NOT NULL REFERENCES storage_node,
  size_bytes      BIGINT NOT NULL CHECK (size_bytes >= 0),
  checksum        CHAR(64) NOT NULL,
  verified        BOOLEAN NOT NULL DEFAULT FALSE,
  expires_at      TIMESTAMPTZ NOT NULL,
  locator         TEXT,
  in_country_only BOOLEAN NOT NULL DEFAULT FALSE,
  FOREIGN KEY (job_id, scheduled_at) REFERENCES backup_job (job_id, scheduled_at),
  UNIQUE (job_id, scheduled_at, node_id)
);

CREATE TABLE IF NOT EXISTS restore_request (
  restore_id      BIGSERIAL PRIMARY KEY,
  snapshot_id     BIGINT NOT NULL REFERENCES snapshot,
  node_id         INT NOT NULL REFERENCES storage_node,
  status          TEXT NOT NULL CHECK (status IN ('reserved','running','completed','failed')),
  requested_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
  completed_at    TIMESTAMPTZ,
  in_country_only BOOLEAN NOT NULL DEFAULT FALSE
);

CREATE TABLE IF NOT EXISTS quota_billing (
  client_id       BIGINT PRIMARY KEY REFERENCES client,
  quota_bytes     BIGINT NOT NULL,
  used_bytes      BIGINT NOT NULL DEFAULT 0 CHECK (used_bytes >= 0 AND used_bytes <= quota_bytes),
  amount_due      NUMERIC(12,2) NOT NULL DEFAULT 0,
  in_country_only BOOLEAN NOT NULL DEFAULT FALSE
);

-- ---------------------------------------------------------------------
-- Supporting tables
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS plan_rate (            -- usage-based billing (FR4)
  plan       TEXT PRIMARY KEY,
  usd_per_gb NUMERIC(8,4) NOT NULL
);
INSERT INTO plan_rate VALUES ('basic', 0.0300), ('standard', 0.0220), ('premium', 0.0150)
  ON CONFLICT DO NOTHING;

CREATE TABLE IF NOT EXISTS failover_event (        -- FR5
  failover_id  BIGSERIAL PRIMARY KEY,
  kind         TEXT NOT NULL CHECK (kind IN ('failover','switchover','pitr','restore_drill')),
  from_site    CHAR(1) CHECK (from_site IN ('A','B','C')),
  to_site      CHAR(1) CHECK (to_site IN ('A','B','C')),
  database_id  BIGINT,
  status       TEXT NOT NULL DEFAULT 'started',
  requested_by TEXT,
  started_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
  completed_at TIMESTAMPTZ,
  details      JSONB NOT NULL DEFAULT '{}'
);

CREATE TABLE IF NOT EXISTS audit_log (             -- append-only, section 12
  audit_id    BIGSERIAL PRIMARY KEY,
  event_time  TIMESTAMPTZ NOT NULL DEFAULT now(),
  actor       TEXT NOT NULL DEFAULT 'system',
  action      TEXT NOT NULL,
  object_type TEXT NOT NULL,
  object_id   TEXT,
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

CREATE TABLE IF NOT EXISTS replica (               -- relational mirror of the graph (5.4)
  replica_id  BIGSERIAL PRIMARY KEY,
  database_id BIGINT NOT NULL REFERENCES protected_database,
  node_id     INT NOT NULL REFERENCES storage_node,
  UNIQUE (database_id, node_id)
);

CREATE TABLE IF NOT EXISTS telemetry_event (       -- used only when MongoDB is not configured
  event_id      UUID PRIMARY KEY,
  client_id     BIGINT,
  database_id   BIGINT,
  type          TEXT NOT NULL,
  event_time    TIMESTAMPTZ NOT NULL,
  received_time TIMESTAMPTZ NOT NULL,
  details       JSONB NOT NULL DEFAULT '{}'
);

-- ---------------------------------------------------------------------
-- Indexes (section 8) - deliberately few on the write-heavy tables
-- ---------------------------------------------------------------------
CREATE INDEX IF NOT EXISTS idx_job_db_time        ON backup_job (database_id, scheduled_at DESC);
CREATE INDEX IF NOT EXISTS idx_snap_job_verified  ON snapshot (job_id, scheduled_at) WHERE verified;
CREATE INDEX IF NOT EXISTS idx_snap_expires       ON snapshot (expires_at);
CREATE INDEX IF NOT EXISTS idx_restore_queue      ON restore_request (status, requested_at);
CREATE INDEX IF NOT EXISTS idx_pdb_client         ON protected_database (client_id);
-- small tables, needed so that purging a snapshot does not scan restore history
CREATE INDEX IF NOT EXISTS idx_restore_snapshot   ON restore_request (snapshot_id);
CREATE INDEX IF NOT EXISTS idx_replica_node       ON replica (node_id);

-- ---------------------------------------------------------------------
-- Monthly partition management (section 7)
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
    -- the cloud publication filters on in_country_only, so UPDATE/DELETE on a
    -- partition need the full row as replica identity (see 04_replication.sql)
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
