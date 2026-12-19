-- =====================================================================
-- SafeNest Cloud - cloud (site C) replication, report 5.2
--
-- Physical streaming replication (Lahore -> Karachi) copies the whole cluster,
-- so it cannot exclude restricted clients. The cloud site therefore receives
-- LOGICAL replication with row filters: rows of restricted clients are never
-- sent. Row filters may only look at columns of the same table, which is why
-- every published table carries its own `restricted` flag (client:
-- residency_restricted), maintained by the triggers in 03_programs.sql.
--
-- As in the report, protected_database, quota_billing and audit_log are NOT
-- published: the database list, billing and audit trail stay in-country.
--
-- UPDATE/DELETE on a table with a row filter need the filter columns in the
-- replica identity, hence REPLICA IDENTITY FULL.
-- Run on the primary only. Requires wal_level = logical and PostgreSQL 15+.
-- =====================================================================

ALTER TABLE client              REPLICA IDENTITY FULL;
ALTER TABLE backup_job          REPLICA IDENTITY FULL;
ALTER TABLE snapshot            REPLICA IDENTITY FULL;
ALTER TABLE restore_request     REPLICA IDENTITY FULL;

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
  IF NOT EXISTS (SELECT 1 FROM pg_publication WHERE pubname = 'pub_cloud') THEN
    CREATE PUBLICATION pub_cloud FOR
      TABLE client          WHERE (NOT residency_restricted),
      TABLE backup_job      WHERE (NOT restricted),
      TABLE snapshot        WHERE (NOT restricted),
      TABLE restore_request WHERE (NOT restricted),
      TABLE storage_node                                   -- node metadata, no client data
      WITH (publish_via_partition_root = true, publish = 'insert, update, delete');
  END IF;
  -- TRUNCATE is deliberately NOT replicated: a stray (or malicious) TRUNCATE on the primary
  -- must never wipe the disaster-recovery copy at the same moment.
  ALTER PUBLICATION pub_cloud SET (publish = 'insert, update, delete');
END $$;

-- The logical-replication user must be able to read the published tables.
DO $$
BEGIN
  IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'replicator') THEN
    GRANT SELECT ON client, backup_job, snapshot, restore_request, storage_node TO replicator;
  END IF;
END $$;
