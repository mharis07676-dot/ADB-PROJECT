-- =====================================================================
-- 05_tests.sql - report section 2.3 (tests of the procedures / triggers) and section 4.1 (ACID trace)
--
--   psql -f sql/05_tests.sql          (run after 02_generate.sql; everything is rolled back at the end)
--
-- Each case runs inside a SAVEPOINT, so an expected error shows its message and leaves no change.
-- The audit_log rows written by t_restore_audit are listed before the final ROLLBACK (Evidence E1).
-- =====================================================================
\set ON_ERROR_STOP off
\set VERBOSITY terse
BEGIN;
SET LOCAL session_replication_role = origin;

\echo
\echo '== T1  reserve with a verified snapshot  -> request inserted, free_slots - 1'
SELECT s.snapshot_id AS ok_snap, s.node_id AS ok_node FROM snapshot s JOIN storage_node n USING (node_id)
 WHERE s.verified AND s.expires_at > now() AND n.free_slots > 1 ORDER BY s.snapshot_id LIMIT 1 \gset
SELECT free_slots AS free_before FROM storage_node WHERE node_id = :ok_node \gset
SELECT count(*) AS requests_before FROM restore_request \gset
SAVEPOINT t1;
CALL sp_reserve_restore(:ok_snap);
SELECT :free_before AS free_before, free_slots AS free_after,
       (SELECT count(*) FROM restore_request) - :requests_before AS rows_inserted
FROM storage_node WHERE node_id = :ok_node;
SELECT restore_id AS new_restore FROM restore_request ORDER BY restore_id DESC LIMIT 1 \gset

\echo
\echo '== T2  reserve an UNVERIFIED snapshot  -> error, no change'
SELECT snapshot_id AS bad_snap, node_id AS bad_node FROM snapshot WHERE NOT verified ORDER BY snapshot_id LIMIT 1 \gset
SELECT free_slots AS free_before FROM storage_node WHERE node_id = :bad_node \gset
SAVEPOINT t2;
CALL sp_reserve_restore(:bad_snap);
ROLLBACK TO SAVEPOINT t2;
SELECT :free_before AS free_before, free_slots AS free_after FROM storage_node WHERE node_id = :bad_node;

\echo
\echo '== T3  reserve when free_slots = 0  -> error "no free restore slot", no row inserted'
SELECT s.snapshot_id AS full_snap, s.node_id AS full_node FROM snapshot s
 WHERE s.verified AND s.expires_at > now() AND s.node_id <> :ok_node ORDER BY s.snapshot_id LIMIT 1 \gset
UPDATE storage_node SET free_slots = 0 WHERE node_id = :full_node;
SELECT count(*) AS requests_before FROM restore_request \gset
SAVEPOINT t3;
CALL sp_reserve_restore(:full_snap);
ROLLBACK TO SAVEPOINT t3;
SELECT (SELECT count(*) FROM restore_request) - :requests_before AS rows_inserted;
UPDATE storage_node SET free_slots = 5 WHERE node_id = :full_node;

\echo
\echo '== T4  register a snapshot for a SUCCESSFUL job -> snapshot row, used_bytes + 5 GB, amount_due + 0.10'
SELECT j.job_id AS ok_job, j.scheduled_at AS ok_at, p.client_id AS ok_client
FROM backup_job j JOIN protected_database p USING (database_id)
WHERE j.status = 'success' AND NOT j.restricted AND NOT EXISTS
      (SELECT 1 FROM snapshot s WHERE s.job_id = j.job_id AND s.scheduled_at = j.scheduled_at)
ORDER BY j.job_id LIMIT 1 \gset
UPDATE quota_billing SET quota_bytes = used_bytes + 20000000000 WHERE client_id = :ok_client;
SELECT used_bytes AS used_before, amount_due AS due_before FROM quota_billing WHERE client_id = :ok_client \gset
SELECT nextval(pg_get_serial_sequence('snapshot','snapshot_id')) AS new_id \gset
SAVEPOINT t4;
CALL sp_register_snapshot(:new_id, :ok_job, :'ok_at', 1, repeat('a', 64), 5000000000);
SELECT (SELECT count(*) FROM snapshot WHERE snapshot_id = :new_id) AS snapshot_rows,
       used_bytes - :used_before AS used_bytes_delta, amount_due - :due_before AS amount_due_delta
FROM quota_billing WHERE client_id = :ok_client;

\echo
\echo '== T5  register for a MISSING job -> error, no change'
SAVEPOINT t5;
CALL sp_register_snapshot(-1, 999999999, now(), 1, repeat('b', 64), 1000);
ROLLBACK TO SAVEPOINT t5;
SELECT count(*) AS snapshot_rows_with_id_minus_1 FROM snapshot WHERE snapshot_id = -1;

\echo
\echo '== T5b register for a job that did NOT succeed -> error'
SELECT job_id AS failed_job, scheduled_at AS failed_at FROM backup_job WHERE status = 'failed' ORDER BY job_id LIMIT 1 \gset
SAVEPOINT t5b;
CALL sp_register_snapshot(-2, :failed_job, :'failed_at', 1, repeat('c', 64), 1000);
ROLLBACK TO SAVEPOINT t5b;

\echo
\echo '== T6  set usage above quota -> t_quota raises, update rolled back'
SELECT used_bytes AS used_before FROM quota_billing WHERE client_id = 101 \gset
SAVEPOINT t6;
UPDATE quota_billing SET used_bytes = quota_bytes + 1 WHERE client_id = 101;
ROLLBACK TO SAVEPOINT t6;
SELECT used_bytes = :used_before AS unchanged FROM quota_billing WHERE client_id = 101;

\echo
\echo '== fn_met_rto and the SLA views'
SELECT fn_met_rto(:new_restore) AS met_rto_of_new_restore_so_far;
UPDATE restore_request SET status = 'done', finished_at = requested_at + interval '4 minutes' WHERE restore_id = :new_restore;
SELECT fn_met_rto(:new_restore) AS met_rto_after_4_minutes;
SELECT count(*) AS restorable_snapshots_listed FROM v_restorable_snapshot;
SELECT count(*) AS unverified_in_restorable_view FROM v_restorable_snapshot v JOIN snapshot s USING (snapshot_id) WHERE NOT s.verified;

\echo
\echo '== E1  audit_log rows written by t_restore_audit during this session'
SELECT audit_id, restore_id, old_status, new_status, changed_by FROM audit_log ORDER BY audit_id;

ROLLBACK;
\echo
\echo 'All test changes rolled back.'
