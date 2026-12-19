-- =====================================================================
-- 11_dirty_read_mysql.sql - report section 4.3 (dirty read). PostgreSQL never shows uncommitted data, so this
-- case is shown on MySQL (InnoDB). Run it in TWO terminals, step by step, or let scripts/dirty_read_mysql.py do it:
--
--   docker exec -it safenest-lab-mysql mysql -uroot -psafenest safenest
-- =====================================================================
CREATE TABLE IF NOT EXISTS storage_node (node_id INT PRIMARY KEY, free_slots INT NOT NULL);
REPLACE INTO storage_node VALUES (7, 12);

-- session A                                         -- session B
START TRANSACTION;
UPDATE storage_node SET free_slots = 11
 WHERE node_id = 7;                                  SET SESSION TRANSACTION ISOLATION LEVEL READ UNCOMMITTED;
                                                     START TRANSACTION;
                                                     SELECT free_slots FROM storage_node WHERE node_id = 7;
                                                     -- => 11   (DIRTY READ: A has not committed)
ROLLBACK;
                                                     SELECT free_slots FROM storage_node WHERE node_id = 7;
                                                     -- => 12   (the 11 B acted on never existed)
                                                     COMMIT;
-- the same test at READ COMMITTED (the PostgreSQL default) returns 12 both times.
