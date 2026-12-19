"""Concurrency anomalies, hot-row cost and deadlock (report sections 4.3 and 4.4).

    python -m scripts.concurrency                      # uses $DATABASE_URL (the lab: localhost:15433)
    python -m scripts.concurrency --seconds 10

Every case runs two (or ten) real database sessions against the storage_node table. Values are restored at the
end. PostgreSQL never exposes uncommitted data (READ UNCOMMITTED behaves as READ COMMITTED), so the actual dirty
read is demonstrated on MySQL by scripts/dirty_read_mysql.py (sql/11_dirty_read_mysql.sql).
"""
import argparse
import os
import threading
import time

import psycopg2
from psycopg2 import errors

from app import config

DSN = os.getenv("DATABASE_URL", config.DATABASE_URL)
NODE = 7


def conn(level=None):
    c = psycopg2.connect(DSN)
    if level:
        c.set_session(isolation_level=level)
    return c


def q1(c, sql, *a):
    with c.cursor() as cur:
        cur.execute(sql, a)
        return cur.fetchone()[0]


def reset(slots=10):
    with conn() as c, c.cursor() as cur:
        cur.execute("UPDATE storage_node SET free_slots = %s, total_slots = GREATEST(total_slots, %s) WHERE node_id = %s",
                    (slots, slots, NODE))


def free():
    with conn() as c:
        return q1(c, "SELECT free_slots FROM storage_node WHERE node_id = %s", NODE)


def two_sessions(level, mode):
    """Both sessions read free_slots, then write it back decremented by 1.
    mode: 'plain' read-modify-write | 'forupdate' (SELECT ... FOR UPDATE) | 'atomic' (UPDATE ... SET x = x - 1)."""
    reset(10)
    a, b = conn(level), conn(level)
    seen, out = {}, {}
    both_read = threading.Barrier(2)

    def worker(name, c):
        try:
            with c.cursor() as cur:
                if mode == "atomic":
                    cur.execute("UPDATE storage_node SET free_slots = free_slots - 1 WHERE node_id = %s", (NODE,))
                    seen[name] = "-"
                else:
                    cur.execute("SELECT free_slots FROM storage_node WHERE node_id = %s" +
                                (" FOR UPDATE" if mode == "forupdate" else ""), (NODE,))
                    v = cur.fetchone()[0]
                    seen[name] = v
                    if mode == "plain":
                        both_read.wait(5)                  # make sure both read before either writes
                    cur.execute("UPDATE storage_node SET free_slots = %s WHERE node_id = %s", (v - 1, NODE))
            c.commit()
            out[name] = "committed"
        except psycopg2.Error as e:
            c.rollback()
            out[name] = f"aborted {e.pgcode}"
        except threading.BrokenBarrierError:
            c.rollback()
            out[name] = "barrier"

    ta = threading.Thread(target=worker, args=("A", a))
    tb = threading.Thread(target=worker, args=("B", b))
    ta.start(); tb.start(); ta.join(); tb.join()
    a.close(); b.close()
    return seen, out, free()


def lost_update():
    print("\n== Lost update (both sessions read free_slots=10 and write back one less)")
    rows = []
    for label, level, mode in [("READ COMMITTED, read-then-write", "READ COMMITTED", "plain"),
                               ("READ COMMITTED, SELECT ... FOR UPDATE", "READ COMMITTED", "forupdate"),
                               ("READ COMMITTED, atomic UPDATE", "READ COMMITTED", "atomic"),
                               ("SERIALIZABLE, read-then-write", "SERIALIZABLE", "plain")]:
        seen, out, final = two_sessions(level, mode)
        print(f"  {label:42s} read {seen} -> {out} ; final free_slots = {final}")
        rows.append((label, final, out))
    reset(10)
    return rows


def non_repeatable():
    print("\n== Non-repeatable read (A reads twice, B updates and commits in between)")
    for level in ("READ COMMITTED", "REPEATABLE READ"):
        reset(10)
        a, b = conn(level), conn()
        first = q1(a, "SELECT free_slots FROM storage_node WHERE node_id = %s", NODE)
        with b.cursor() as cur:
            cur.execute("UPDATE storage_node SET free_slots = 9 WHERE node_id = %s", (NODE,))
        b.commit()
        second = q1(a, "SELECT free_slots FROM storage_node WHERE node_id = %s", NODE)
        a.rollback(); a.close(); b.close()
        print(f"  {level:16s}: A read {first} then {second}   {'(non-repeatable read)' if first != second else '(repeatable)'}")
    reset(10)


def phantom():
    print("\n== Phantom (A counts the queued restores of node 7 twice, B inserts a queued request in between)")
    with conn() as c:
        snap = q1(c, "SELECT snapshot_id FROM snapshot WHERE node_id = %s AND verified LIMIT 1", NODE)
    for level in ("READ COMMITTED", "REPEATABLE READ"):
        a, b = conn(level), conn()
        first = q1(a, "SELECT count(*) FROM restore_request WHERE node_id = %s AND status = 'queued'", NODE)
        with b.cursor() as cur:
            cur.execute("INSERT INTO restore_request (snapshot_id, node_id, status) VALUES (%s, %s, 'queued') RETURNING restore_id",
                        (snap, NODE))
            rid = cur.fetchone()[0]
        b.commit()
        second = q1(a, "SELECT count(*) FROM restore_request WHERE node_id = %s AND status = 'queued'", NODE)
        a.rollback(); a.close()
        with b.cursor() as cur:                              # clean up the inserted row (and its audit trail stays)
            cur.execute("DELETE FROM restore_request WHERE restore_id = %s", (rid,))
        b.commit(); b.close()
        print(f"  {level:16s}: A counted {first} then {second}   {'(phantom)' if first != second else '(no phantom: snapshot)'}")


def dirty_read():
    print("\n== Dirty read attempt on PostgreSQL (A has an uncommitted change; B asks at READ UNCOMMITTED)")
    reset(10)
    a, b = conn("READ COMMITTED"), conn("READ UNCOMMITTED")
    with a.cursor() as cur:
        cur.execute("UPDATE storage_node SET free_slots = 1 WHERE node_id = %s", (NODE,))
    seen = q1(b, "SELECT free_slots FROM storage_node WHERE node_id = %s", NODE)
    a.rollback(); a.close(); b.close()
    print(f"  B (READ UNCOMMITTED) saw {seen}: the uncommitted 1 is never visible, PostgreSQL treats it as READ COMMITTED")
    reset(10)


def hot_row(seconds, sessions=10):
    print(f"\n== Hot row: {sessions} sessions updating one node row for {seconds}s")
    out = []
    for level in ("READ COMMITTED", "SERIALIZABLE"):
        reset(10 ** 6)
        stop = time.time() + seconds
        stats = {"ok": 0, "aborts": 0}
        lock = threading.Lock()

        def worker():
            c = conn(level)
            ok = ab = 0
            while time.time() < stop:
                try:
                    with c.cursor() as cur:
                        if level == "SERIALIZABLE":          # read-modify-write: needs the retry loop
                            cur.execute("SELECT free_slots FROM storage_node WHERE node_id = %s", (NODE,))
                            v = cur.fetchone()[0]
                            cur.execute("UPDATE storage_node SET free_slots = %s WHERE node_id = %s", (v - 1, NODE))
                        else:                                 # atomic conditional update
                            cur.execute("UPDATE storage_node SET free_slots = free_slots - 1 WHERE node_id = %s AND free_slots > 0", (NODE,))
                    c.commit(); ok += 1
                except psycopg2.Error as e:
                    c.rollback()
                    if e.pgcode == "40001":
                        ab += 1
                    else:
                        raise
            c.close()
            with lock:
                stats["ok"] += ok; stats["aborts"] += ab
        ts = [threading.Thread(target=worker) for _ in range(sessions)]
        t0 = time.time()
        [t.start() for t in ts]; [t.join() for t in ts]
        el = time.time() - t0
        print(f"  {level:15s}: {stats['ok'] / el:8.0f} transactions/s committed, {stats['aborts']} aborts (SQLSTATE 40001), retried")
        out.append((level, round(stats["ok"] / el), stats["aborts"]))
    reset(10)
    return out


def deadlock():
    print("\n== Deadlock: T1 updates node 1 then 2, T2 updates node 2 then 1")
    res = {}
    gate = threading.Barrier(2)

    def t(name, first, second, use_gate=True):
        c = conn()
        try:
            with c.cursor() as cur:
                cur.execute("UPDATE storage_node SET free_slots = free_slots WHERE node_id = %s", (first,))
                if use_gate:
                    gate.wait(5)
                time.sleep(0.3)
                cur.execute("UPDATE storage_node SET free_slots = free_slots WHERE node_id = %s", (second,))
            c.commit(); res[name] = "committed"
        except psycopg2.Error as e:
            c.rollback(); res[name] = f"aborted {e.pgcode} ({e.__class__.__name__})"
        except threading.BrokenBarrierError:
            c.rollback(); res[name] = "barrier"
        finally:
            c.close()
    a = threading.Thread(target=t, args=("T1", 1, 2)); b = threading.Thread(target=t, args=("T2", 2, 1))
    a.start(); b.start(); a.join(); b.join()
    print(f"  opposite order : {res}")
    first = dict(res)
    res.clear()
    a = threading.Thread(target=t, args=("T1", 1, 2, False)); b = threading.Thread(target=t, args=("T2", 1, 2, False))
    a.start(); b.start(); a.join(); b.join()
    print(f"  ascending order (prevention): {res}")
    return first, dict(res)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--seconds", type=int, default=10)
    args = ap.parse_args()
    print(f"Database: {DSN.split('@')[-1]}")
    lost_update(); non_repeatable(); phantom(); dirty_read()
    hot_row(args.seconds); deadlock()


if __name__ == "__main__":
    main()
