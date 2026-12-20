"""Workload benchmark O1-O9 at 1x and 3x the report's peak rates (sections 1.1, 7.2 and 7.3).

    python -m scripts.benchmark                    # 30 s per load level, $DATABASE_URL
    python -m scripts.benchmark --seconds 60 --levels 1 3

Open-loop load: each operation is issued at its own fixed rate (not "as fast as possible"), so the measured
latency is what a client would see at that arrival rate. p95 is compared with the report's design target.

  op  what is executed                                       rate at 1x            p95 target
  O1  register + start a backup job                          3/s                   200 ms
  O2  ingest one telemetry event (MongoDB or JSONB fallback) 500/s                 100 ms
  O3  register a snapshot (snapshot + quota + billing)       3/s                   300 ms
  O4  reserve a restore slot                                 5/s (urgent burst)    500 ms
  O5  complete a restore (slot released)                     1/s                   300 ms
  O6  update quota / billing of one client                   3/s                   300 ms
  O7  retention purge, one batch of 10,000 (rolled back)      nightly               within 1 h
  O8  SLA report of one client                               50/day               5 s
  O9  impact of failed node 17                               on incident           2 s
O7-O9 are single executions (their "rate" is not a throughput question). The tool never leaves test data behind
except audit_log rows (append-only by design).
"""
import argparse
import datetime as dt
import hashlib
import queue
import random
import threading
import time
from concurrent.futures import ThreadPoolExecutor

from app import db, services

TARGET_MS = {"O1": 200, "O2": 100, "O3": 300, "O4": 500, "O5": 300, "O6": 300, "O7": 3_600_000, "O8": 5000, "O9": 2000}
RATE = {"O1": 3, "O2": 500, "O3": 3, "O4": 5, "O5": 1, "O6": 3}


def pct(v, p):
    v = sorted(v)
    return v[min(len(v) - 1, int(len(v) * p / 100))] if v else None


class Fixtures:
    """Pre-created data so that the measured call is only the operation itself."""

    def __init__(self):
        rows = db.all_("SELECT p.database_id FROM protected_database p JOIN client c USING (client_id) "
                       "JOIN quota_billing q USING (client_id) WHERE NOT c.residency_restricted "
                       "AND q.used_bytes < q.quota_bytes - 1000000000 ORDER BY random() LIMIT 400")
        self.dbs = [r["database_id"] for r in rows]
        self.nodes = [r["node_id"] for r in db.all_("SELECT node_id FROM storage_node WHERE site = 'LHR' AND status = 'online'")]
        self.clients = [r["client_id"] for r in db.all_("SELECT client_id FROM quota_billing "
                                                       "WHERE used_bytes < quota_bytes - 1000000000 LIMIT 300")]
        self.snaps = [r["snapshot_id"] for r in db.all_(
            "SELECT s.snapshot_id FROM snapshot s JOIN storage_node n USING (node_id) WHERE s.verified "
            "AND s.expires_at > now() AND n.free_slots >= 18 ORDER BY random() LIMIT 3000")]
        self.pending_restores = queue.Queue()
        self.lock = threading.Lock()
        self.seq = 0

    def pre_jobs(self, n):
        out = []
        for _ in range(n):
            j = services.register_job(random.choice(self.dbs), "log")
            out.append(j)
        return out


def timed(fn):
    t0 = time.perf_counter()
    try:
        fn()
        return (time.perf_counter() - t0) * 1000, None
    except Exception as e:                                    # noqa: BLE001
        return (time.perf_counter() - t0) * 1000, e.__class__.__name__


def paced(rate, seconds, fn, workers):
    """Call fn at `rate` per second for `seconds`; returns (latencies_ms, errors)."""
    lat, errs = [], {}
    lock = threading.Lock()

    def one():
        ms, err = timed(fn)
        with lock:
            lat.append(ms)
            if err:
                errs[err] = errs.get(err, 0) + 1

    t0 = time.perf_counter()
    n = 0
    with ThreadPoolExecutor(workers) as ex:
        while True:
            due = t0 + n / rate
            if due - t0 >= seconds:
                break
            wait = due - time.perf_counter()
            if wait > 0:
                time.sleep(wait)
            ex.submit(one)
            n += 1
    return lat, errs


def run_level(mult, seconds, fx):
    res = {}
    # O1
    def o1():
        j = services.register_job(random.choice(fx.dbs), "log")
        services.start_job(j["job_id"], j["scheduled_at"])
    res["O1"] = paced(RATE["O1"] * mult, seconds, o1, 16)

    # O2
    def o2():
        with fx.lock:
            fx.seq += 1
            i = fx.seq
        services.ingest_telemetry([{"client_id": random.choice(fx.clients), "database_id": random.choice(fx.dbs),
                                    "type": "agent_retry", "details": {"reason": "network_loss", "attempt": 1}}])
    res["O2"] = paced(RATE["O2"] * mult, seconds, o2, 64)

    # O3 (the job is created beforehand, only the snapshot registration is timed)
    need = int(RATE["O3"] * mult * seconds) + 5
    pre = fx.pre_jobs(need)
    it = iter(pre)
    lk = threading.Lock()

    def o3():
        with lk:
            j = next(it)
        services.ingest_snapshot(j["job_id"], j["scheduled_at"], random.choice(fx.nodes), 1_000_000,
                                 hashlib.sha256(str(random.random()).encode()).hexdigest())
    res["O3"] = paced(RATE["O3"] * mult, seconds, o3, 16)

    # O4 reserves, O5 completes what O4 reserved (each at its own rate)
    snaps = list(fx.snaps)
    random.shuffle(snaps)
    sit = iter(snaps)

    def o4():
        with lk:
            s = next(sit)
        try:
            r = services.reserve_restore(s)
            fx.pending_restores.put(r["restore_id"])
        except services.SlotUnavailable:
            pass                                               # queued by the caller; not a failure of the call
    res["O4"] = paced(RATE["O4"] * mult, seconds, o4, 16)

    def o5():
        try:
            rid = fx.pending_restores.get_nowait()
        except queue.Empty:
            return
        services.finish_restore(rid, "done")
    res["O5"] = paced(RATE["O5"] * mult, seconds, o5, 8)
    while not fx.pending_restores.empty():                     # drain: give every slot back
        services.finish_restore(fx.pending_restores.get_nowait(), "failed")

    # O6
    def o6():
        c = random.choice(fx.clients)
        with db.tx() as cur:
            cur.execute("UPDATE quota_billing SET used_bytes = used_bytes + 1000, amount_due = amount_due + 0.00 "
                        "WHERE client_id = %s", (c,))
    res["O6"] = paced(RATE["O6"] * mult, seconds, o6, 16)
    return res


def single_shots():
    out = {}
    class Rollback(Exception):
        pass

    def o7():
        try:
            with db.tx() as cur:
                cur.execute("SELECT * FROM purge_expired_snapshots(10000)")
                out["O7_row"] = dict(cur.fetchone())
                raise Rollback()
        except Rollback:
            pass
    out["O7"] = timed(o7)[0]
    cid = db.one("SELECT client_id FROM client ORDER BY random() LIMIT 1")["client_id"]
    out["O8"] = [timed(lambda: services.sla_report(cid))[0] for _ in range(5)]
    out["O9"] = [timed(lambda: services.impact("node", 17))[0] for _ in range(5)]
    out["O9_n"] = services.impact("node", 17)
    return out


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    ap.add_argument("--seconds", type=int, default=30)
    ap.add_argument("--levels", type=int, nargs="+", default=[1, 3])
    args = ap.parse_args()
    fx = Fixtures()
    print(f"database: {db.one('SELECT current_setting($$server_version$$) v, (SELECT count(*) FROM backup_job) j')}")
    print(f"telemetry backend: {services.get_store().backend}; {args.seconds} s per level; p95 in milliseconds")
    allres = {}
    for m in args.levels:
        r = run_level(m, args.seconds, fx)
        allres[m] = r
        print(f"\n--- load {m}x (O1 {RATE['O1'] * m}/s, O2 {RATE['O2'] * m}/s, O3 {RATE['O3'] * m}/s, "
              f"O4 {RATE['O4'] * m}/s, O5 {RATE['O5'] * m}/s, O6 {RATE['O6'] * m}/s)")
        print(f"{'op':3} {'calls':>6} {'p50':>8} {'p95':>8} {'max':>8} {'target':>8} {'errors':>8}  verdict")
        for op in ("O1", "O2", "O3", "O4", "O5", "O6"):
            lat, errs = r[op]
            p95 = pct(lat, 95)
            ok = p95 is not None and p95 <= TARGET_MS[op] and not errs
            print(f"{op:3} {len(lat):6d} {pct(lat, 50):8.1f} {p95:8.1f} {max(lat):8.1f} {TARGET_MS[op]:8d} "
                  f"{sum(errs.values()):8d}  {'within target' if ok else 'MISSED'} {errs or ''}")
    s = single_shots()
    print("\n--- single executions")
    print(f"O7 purge one batch of 10,000 expired snapshots: {s['O7']:.0f} ms ({s['O7_row']})  [rolled back]")
    print(f"O8 SLA report of one client: median {sorted(s['O8'])[2]:.1f} ms, max {max(s['O8']):.1f} ms (target 5000)")
    print(f"O9 impact of failed node 17: median {sorted(s['O9'])[2]:.1f} ms, max {max(s['O9']):.1f} ms (target 2000); "
          f"{s['O9_n']['databases']} databases / {s['O9_n']['clients']} clients affected")


if __name__ == "__main__":
    main()
