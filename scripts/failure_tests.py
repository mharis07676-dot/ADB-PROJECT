"""Failure and partition tests of the three-site lab (report sections 5.4, 5.5 and 5.6).

    . scripts/env-ha.sh && python -m scripts.failure_tests          (docker compose -f docker-compose.ha.yml up -d)

  F1  Karachi (synchronous standby) stops  -> do Lahore's commits wait?  (CP choice, strict synchronous mode)
  F2  the cloud site is cut off            -> catalog unaffected, WAL retained for the subscriber, catch-up
  F3  the Lahore-Karachi link is cut        -> commits wait, no second primary appears, writes resume
  F4  the primary stops (failover timeline)  -> detect, promote, redirect, subscription, rebuild

Everything printed is measured on this run. The lab uses Patroni, so promotion is automatic; the report's text
describes manual pg_promote()  - see REPORT_CROSSCHECK.md.
"""
import threading
import time

import psycopg2

from app import config, db
from scripts.run_tests import _docker, _http, leader, wait_healthy

NET = "safenest_net"
PG = {"LHR": "safenest-pg-lahore", "KHI": "safenest-pg-karachi"}
ETCD = {"LHR": "safenest-etcd-lahore", "KHI": "safenest-etcd-karachi"}
CLOUD = "safenest-pg-cloud"


def other(site):
    return "KHI" if site == "LHR" else "LHR"


def local_sql(container, sql):
    r = _docker("exec", container, "psql", "-U", "safenest", "-d", "safenest", "-Atc", sql, check=False)
    return (r.stdout + r.stderr).strip()


def cloud_count(table="backup_job", where="TRUE"):
    with psycopg2.connect(config.SITE_DSNS["CLD"]) as c, c.cursor() as cur:
        cur.execute(f"SELECT count(*) FROM {table} WHERE {where}")
        return cur.fetchone()[0]


def primary_count(where):
    with db.connect() as c, c.cursor() as cur:
        cur.execute(f"SELECT count(*) FROM backup_job WHERE {where}")
        return cur.fetchone()[0]


class CommitProbe(threading.Thread):
    """Commits one UPDATE in a loop; records how long every commit took (a blocked commit shows up as a long one)."""

    def __init__(self):
        super().__init__(daemon=True)
        self.samples, self.errors, self.stop = [], 0, False

    def run(self):
        conn = None
        while not self.stop:
            try:
                if conn is None or conn.closed:
                    conn = db.connect()
                    conn.autocommit = True
                t0 = time.time()
                with conn.cursor() as cur:
                    cur.execute("UPDATE storage_node SET free_slots = free_slots WHERE node_id = 7")
                self.samples.append((t0, time.time() - t0))
            except psycopg2.Error:
                self.errors += 1
                conn = None
                time.sleep(0.2)
            time.sleep(0.25)


def f1_standby_stops():
    print("\n== F1  the synchronous standby stops; Lahore (primary) keeps trying to commit")
    L = wait_healthy()
    S = other(L)
    probe = CommitProbe(); probe.start(); time.sleep(3)
    base = [d for _, d in probe.samples]
    t_stop = time.time()
    _docker("stop", "-t", "2", PG[S])
    time.sleep(20)                                                  # the outage lasts about 20 s
    blocked = [(t, d) for t, d in probe.samples if t >= t_stop]
    t_start = time.time()
    _docker("start", PG[S])
    ok = None
    for _ in range(240):
        if _patroni_sync(L):
            ok = time.time() - t_start
            break
        time.sleep(1)
    time.sleep(3)
    probe.stop = True; probe.join()
    worst = max((d for _, d in probe.samples), default=0)
    lag = local_sql(PG[S], "SELECT 'standby in recovery=' || pg_is_in_recovery()")
    v_primary = local_sql(PG[L], "SELECT free_slots FROM storage_node WHERE node_id = 7")
    v_standby = local_sql(PG[S], "SELECT free_slots FROM storage_node WHERE node_id = 7")
    lagb = local_sql(PG[L], "SELECT COALESCE(max(pg_wal_lsn_diff(sent_lsn, replay_lsn)), 0) FROM pg_stat_replication")
    print(f"  commits before the outage: median {sorted(base)[len(base) // 2] * 1000:.0f} ms ({len(base)} samples)")
    print(f"  standby {S} stopped for ~20 s: the longest commit took {worst:.1f} s "
          f"(commits while it was down: {len(blocked)}; a commit blocks until the standby is back)")
    print(f"  standby streaming and synchronous again {ok if ok is None else round(ok, 1)} s after the restart")
    print(f"  node 7 free_slots on primary = {v_primary}, on standby = {v_standby}; replay lag = {lagb} bytes; {lag}")
    return worst > 10 and v_primary == v_standby


def _patroni_sync(site):
    import json, urllib.request
    try:
        with urllib.request.urlopen(config.PATRONI_URLS[site] + "/cluster", timeout=3) as r:
            m = json.load(r).get("members", [])
    except Exception:
        return False
    return any(x.get("role") in ("sync_standby", "replica") and x.get("state") == "streaming" and (x.get("lag") or 0) == 0 for x in m)


def f2_cloud_cut():
    print("\n== F2  the cloud site is cut off from the network for 60 s while the catalog keeps taking writes")
    L = wait_healthy()
    marker = f"f2-{int(time.time())}"
    # a database of an UNRESTRICTED client (only those rows are published)
    with db.connect() as c, c.cursor() as cur:
        cur.execute("SELECT p.database_id FROM protected_database p WHERE NOT p.restricted LIMIT 1")
        dbid = cur.fetchone()[0]
        cur.execute("SELECT confirmed_flush_lsn FROM pg_replication_slots WHERE slot_name = 'cloud_sub'")
        before_lsn = cur.fetchone()[0]
    probe = CommitProbe(); probe.start()
    _docker("network", "disconnect", NET, CLOUD)
    t0 = time.time()
    n = 0
    conn = db.connect(); conn.autocommit = True
    with conn.cursor() as cur:
        while time.time() - t0 < 60:
            cur.execute("INSERT INTO backup_job (database_id, job_type, status, request_key, scheduled_at, restricted) "
                        "VALUES (%s, 'log', 'queued', gen_random_uuid(), now(), false)", (dbid,))
            n += 1
            time.sleep(0.02)
    with conn.cursor() as cur:
        cur.execute("SELECT pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)), "
                    "pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn), active FROM pg_replication_slots "
                    "WHERE slot_name = 'cloud_sub'")
        retained, behind, active = cur.fetchone()
    probe.stop = True; probe.join()
    during = [d for t, d in probe.samples if t >= t0]
    print(f"  {n} catalog inserts in 60 s while the cloud was unreachable; commit p95 during the cut = "
          f"{sorted(during)[int(len(during) * .95) - 1] * 1000:.0f} ms, errors {probe.errors}")
    print(f"  the primary retains {retained} of WAL for slot cloud_sub (subscriber {int(behind)} bytes behind, active={active})")
    p0 = primary_count("TRUE")
    _docker("network", "connect", NET, CLOUD)
    t1 = time.time()
    caught = None
    for _ in range(180):
        try:
            if cloud_count("backup_job", "NOT restricted") == primary_count("NOT restricted"):
                caught = time.time() - t1
                break
        except psycopg2.Error:
            pass
        time.sleep(1)
    print(f"  after reconnecting the cloud caught up in {caught if caught is None else round(caught, 1)} s "
          f"(unrestricted job rows primary={primary_count('NOT restricted')}, cloud={cloud_count('backup_job', 'NOT restricted')})")
    return caught is not None and not probe.errors


def f3_link_cut():
    print("\n== F3  the Lahore-Karachi link is cut (the standby's Postgres and its etcd member become unreachable)")
    L = wait_healthy()
    S = other(L)
    probe = CommitProbe(); probe.start(); time.sleep(3)
    _docker("network", "disconnect", NET, PG[S]); _docker("network", "disconnect", NET, ETCD[S])
    t0 = time.time()
    overlap = 0
    for _ in range(60):
        if _http(config.PATRONI_URLS[L] + "/primary") == 200 and \
                _docker("exec", PG[S], "curl", "-s", "-o", "/dev/null", "-w", "%{http_code}", "http://localhost:8008/primary",
                        check=False).stdout.strip() == "200":
            overlap += 1
        time.sleep(1)
    cut_samples = [d for t, d in probe.samples if t >= t0]
    leader_during = leader()
    _docker("network", "connect", NET, ETCD[S]); _docker("network", "connect", NET, PG[S])
    t1 = time.time()
    back = None
    while time.time() - t1 < 240:
        later = [t for t, d in probe.samples if t > t1 and d < 1.0]
        if later and _patroni_sync(L):
            back = later[0] - t1
            break
        time.sleep(1)
    probe.stop = True; probe.join()
    worst = max((d for _, d in probe.samples), default=0)
    print(f"  60 s cut: simultaneous primaries observed = {overlap}; leader during the cut = {leader_during} (unchanged: {leader_during == L})")
    print(f"  the longest commit took {worst:.1f} s (commits wait for the unreachable standby); after reconnecting, "
          f"normal commits resumed {back if back is None else round(back, 1)} s later")
    return overlap == 0 and leader_during == L and back is not None


def f4_primary_stops():
    print("\n== F4  the primary stops: failover timeline")
    L = wait_healthy()
    S = other(L)
    probe = CommitProbe(); probe.start(); time.sleep(3)
    rows_before = primary_count("TRUE")
    t0 = time.time()
    _docker("kill", PG[L])
    ev = {}
    while time.time() - t0 < 240 and "promoted" not in ev:
        if "failed" not in ev and _http(config.PATRONI_URLS[L] + "/patroni", 1) is None:
            ev["failed"] = time.time() - t0                      # the old primary no longer answers: detected
        if _http(config.PATRONI_URLS[S] + "/primary") == 200:
            ev["promoted"] = time.time() - t0
        time.sleep(0.25)
    # CP design: the lone new primary must not acknowledge commits until a synchronous standby exists again
    time.sleep(3)
    t_chk = time.time()
    time.sleep(5)
    ev["blocked_alone"] = not any(t > t_chk and d < 1 for t, d in probe.samples)
    t1 = time.time()
    _docker("start", PG[L])                                      # old primary returns -> becomes the sync standby
    while time.time() - t1 < 240:
        if any(t > t1 and d < 1 for t, d in probe.samples):
            ev["writes"] = time.time() - t0
            break
        time.sleep(0.25)
    time.sleep(2)
    probe.stop = True; probe.join()
    try:
        sub = cloud_sub_state()
    except Exception as e:                                       # noqa: BLE001
        sub = f"error {e}"
    healed = wait_healthy(300)
    rebuild = time.time() - t1
    rows_after = primary_count("TRUE")
    print(f"  old primary {L} killed at t=0; Patroni saw it fail at {ev.get('failed', float('nan')):.1f} s, "
          f"{S} was promoted at {ev.get('promoted', float('nan')):.1f} s, commits blocked on the lone new primary (CP): {ev['blocked_alone']}; "
          f"writes through HAProxy resumed at {ev.get('writes', float('nan')):.1f} s (after the old primary rejoined)")
    print(f"  cloud subscription after failover: {sub}")
    print(f"  catalog rows {rows_before} before / {rows_after} after (nothing acknowledged was lost)")
    print(f"  old primary restarted and rebuilt/rejoined as standby in {rebuild:.0f} s (cluster healthy: {healed is not None}, "
          f"leader now {healed})")
    return "promoted" in ev and "writes" in ev and ev["blocked_alone"] and healed is not None and rows_after >= rows_before


def cloud_sub_state():
    with psycopg2.connect(config.SITE_DSNS["CLD"]) as c, c.cursor() as cur:
        cur.execute("SELECT subenabled, (SELECT count(*) FROM pg_stat_subscription WHERE pid IS NOT NULL) FROM pg_subscription")
        en, workers = cur.fetchone()
    return f"enabled={en}, apply workers running={workers}"


def main():
    results = {}
    for name, fn in [("F1", f1_standby_stops), ("F2", f2_cloud_cut), ("F3", f3_link_cut), ("F4", f4_primary_stops)]:
        try:
            results[name] = fn()
        except Exception as e:                                   # noqa: BLE001
            import traceback
            traceback.print_exc()
            results[name] = False
        wait_healthy(300)
    print("\n" + "  ".join(f"{k}={'PASS' if v else 'FAIL'}" for k, v in results.items()))
    raise SystemExit(0 if all(results.values()) else 1)


if __name__ == "__main__":
    main()
