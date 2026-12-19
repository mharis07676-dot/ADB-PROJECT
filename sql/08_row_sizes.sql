-- =====================================================================
-- 08_row_sizes.sql - measured row sizes for the distributed-query estimate (report 5.3)
--   psql -f sql/08_row_sizes.sql          (after 02_generate.sql)
-- The report assumed snapshot = 110 B and job = 80 B; these are the measured values.
-- =====================================================================
\pset pager off
SELECT 'snapshot' AS "table", count(*) AS "rows", round(avg(pg_column_size(t.*)), 1) AS avg_row_bytes,
       pg_size_pretty(pg_total_relation_size('snapshot')) AS total_size
FROM snapshot t
UNION ALL
SELECT 'backup_job', count(*), round(avg(pg_column_size(t.*)), 1), (SELECT pg_size_pretty(sum(pg_total_relation_size(inhrelid))) FROM pg_inherits WHERE inhparent = 'backup_job'::regclass)
FROM backup_job t
UNION ALL
SELECT 'restore_request', count(*), round(avg(pg_column_size(t.*)), 1), pg_size_pretty(pg_total_relation_size('restore_request'))
FROM restore_request t
UNION ALL
SELECT 'protected_database', count(*), round(avg(pg_column_size(t.*)), 1), pg_size_pretty(pg_total_relation_size('protected_database'))
FROM protected_database t
UNION ALL
SELECT 'client', count(*), round(avg(pg_column_size(t.*)), 1), pg_size_pretty(pg_total_relation_size('client')) FROM client t;

\echo 'Row (job_id, database_id) pairs returned by strategy C of the distributed query (16 B per row in the report):'
SELECT round(avg(pg_column_size(x.*)), 1) AS avg_bytes_of_a_result_row
FROM (SELECT j.database_id, j.scheduled_at FROM backup_job j LIMIT 100000) x;
