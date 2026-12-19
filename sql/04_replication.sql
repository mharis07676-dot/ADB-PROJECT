-- =====================================================================
-- SafeNest Cloud - cloud (site C) replication, section 7
--
-- Physical streaming replication (Lahore -> Karachi) copies the whole cluster,
-- so it cannot exclude restricted clients. The cloud site therefore receives
-- LOGICAL replication with row filters: rows of in_country_only clients are
-- never sent. Row filters may only look at columns of the same table, which
-- is why every published table carries its own in_country_only flag
-- (maintained by the triggers in 02_functions.sql).
--
-- UPDATE/DELETE on a table with a row filter need the filter columns in the
-- replica identity, hence REPLICA IDENTITY FULL.
-- Run on the primary only. Requires wal_level = logical and PostgreSQL 15+.
-- =====================================================================

ALTER TABLE client              REPLICA IDENTITY FULL;
ALTER TABLE protected_database  REPLICA IDENTITY FULL;
ALTER TABLE backup_job          REPLICA IDENTITY FULL;
ALTER TABLE snapshot            REPLICA IDENTITY FULL;
ALTER TABLE restore_request     REPLICA IDENTITY FULL;
ALTER TABLE quota_billing       REPLICA IDENTITY FULL;

-- Partitions carry their own replica identity, and the row-filter check is made
-- on the partition that is actually updated.
DO $$
DECLARE r record;
BEGIN
  FOR r IN SELECT c.relname FROM pg_inherits i
             JOIN pg_class c ON c.oid = i.inhrelid
             JOIN pg_class p ON p.oid = i.inhparent
            WHERE p.relname = 'backup_job'
  LOOP
    EXECUTE format('ALTER TABLE %I REPLICA IDENTITY FULL', r.relname);
  END LOOP;
END $$;

DO $$
BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_publication WHERE pubname = 'cloud_pub') THEN
    CREATE PUBLICATION cloud_pub FOR TABLE
      client             WHERE (NOT in_country_only),
      protected_database WHERE (NOT in_country_only),
      backup_job         WHERE (NOT in_country_only),
      snapshot           WHERE (NOT in_country_only),
      restore_request    WHERE (NOT in_country_only),
      quota_billing      WHERE (NOT in_country_only),
      storage_node                                   -- node metadata, no client data
      WITH (publish_via_partition_root = true, publish = 'insert, update, delete');
  END IF;
  -- TRUNCATE is deliberately NOT replicated: a stray (or malicious) TRUNCATE on the primary
  -- must never wipe the disaster-recovery copy at the same moment.
  ALTER PUBLICATION cloud_pub SET (publish = 'insert, update, delete');
END $$;

-- The logical-replication user must be able to read the published tables.
DO $$
BEGIN
  IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'replicator') THEN
    GRANT SELECT ON client, protected_database, backup_job, snapshot, restore_request,
                    quota_billing, storage_node TO replicator;
  END IF;
END $$;
