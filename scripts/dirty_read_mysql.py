"""Dirty read demonstration on MySQL (report 4.3 / sql/11_dirty_read_mysql.sql).

    python -m scripts.dirty_read_mysql           # needs docker-compose.lab.yml (mysql on localhost:13306)
"""
import time

import pymysql


def connect():
    for _ in range(60):
        try:
            return pymysql.connect(host="127.0.0.1", port=13306, user="root", password="safenest",
                                   database="safenest", autocommit=False)
        except pymysql.err.OperationalError:
            time.sleep(2)
    raise SystemExit("MySQL is not reachable on localhost:13306 (start docker-compose.lab.yml)")


def one(c, sql):
    with c.cursor() as cur:
        cur.execute(sql)
        return cur.fetchone()[0]


def run(level):
    a, b = connect(), connect()
    with a.cursor() as cur:
        cur.execute("CREATE TABLE IF NOT EXISTS storage_node (node_id INT PRIMARY KEY, free_slots INT NOT NULL)")
        cur.execute("REPLACE INTO storage_node VALUES (7, 12)")
    a.commit()
    with b.cursor() as cur:
        cur.execute(f"SET SESSION TRANSACTION ISOLATION LEVEL {level}")
    with a.cursor() as cur:
        cur.execute("UPDATE storage_node SET free_slots = 11 WHERE node_id = 7")      # A: uncommitted
    b.begin()
    during = one(b, "SELECT free_slots FROM storage_node WHERE node_id = 7")
    a.rollback()                                                                      # A: rolls back
    after = one(b, "SELECT free_slots FROM storage_node WHERE node_id = 7")
    b.commit(); a.close(); b.close()
    return during, after


if __name__ == "__main__":
    version = one(connect(), "SELECT VERSION()")
    print(f"MySQL {version}")
    for level in ("READ UNCOMMITTED", "READ COMMITTED"):
        during, after = run(level)
        verdict = "DIRTY READ (saw a value that was never committed)" if during != after else "no dirty read"
        print(f"  B at {level:16s}: while A was uncommitted B read {during}; after A rolled back B reads {after}  -> {verdict}")
