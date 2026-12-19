"""Peak-load simulation (section 3.2 / test 6).

Between 00:00 and 02:00 about 20,000 jobs start while a continuous log stream is
ingested. On a ransomware-alert day 300+ clients request urgent restores at the
same moment, so ingest writes, restore reads and slot reservations compete for
the same storage nodes.

What is modelled
  * jobs are created in small staggered batches over the 2-hour window (scheduler)
  * every job is started, runs and finishes; most register a snapshot, which
    locks a node row and a quota row and writes billing (the contended path)
  * 300 restores are fired together at a handful of "hot" nodes that only have
    a few slots, so they must queue; they use their own connection pool
    (restores have priority over ingest)

What is measured (reported, never assumed)
  throughput, start/snapshot/restore latency percentiles, overbooking, and the
  consistency of node usage and client quota against the snapshot table.

    python -m scripts.peak_load               # 20,000 jobs + 300 restores
    python -m scripts.peak_load --jobs 2000 --restores 100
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


def pct(values, p):
    if not values:
        return None
    v = sorted(values)
    return round(v[min(len(v) - 1, int(len(v) * p / 100))], 4)


def summarize(values):
    return {"n": len(values), "p50_s": pct(values, 50), "p95_s": pct(values, 95),
            "max_s": round(max(values), 4) if values else None}


def consistency_check():
    """Node usage and client quota must equal the sum over the snapshot table."""
    node = db.one("SELECT count(*) AS bad FROM storage_node n "
                  "LEFT JOIN (SELECT node_id, sum(size_bytes) AS s FROM snapshot GROUP BY node_id) x "
                  "USING (node_id) WHERE n.used_bytes <> COALESCE(x.s, 0)")["bad"]
    quota = db.one("SELECT count(*) AS bad FROM quota_billing q "
                   "LEFT JOIN (SELECT d.client_id, sum(s.size_bytes) AS s FROM snapshot s "
                   "  JOIN backup_job j ON j.job_id = s.job_id AND j.scheduled_at = s.scheduled_at "
                   "  JOIN protected_database d ON d.database_id = j.database_id "
                   "  GROUP BY d.client_id) x USING (client_id) "
                   "WHERE q.used_bytes <> COALESCE(x.s, 0)")["bad"]
    return {"nodes_inconsistent": node, "clients_inconsistent": quota}


def run_peak(jobs=20000, restores=300, window_seconds=7200, batch_size=250, ingest_workers=16,
             restore_workers=60, hot_nodes=10, slots_per_hot_node=3, pacing_s=0.0, seed=1,
             progress=print):
    rng = random.Random(seed)
    result = {"params": dict(jobs=jobs, restores=restores, window_seconds=window_seconds,
                             batch_size=batch_size, ingest_workers=ingest_workers,
                             restore_workers=restore_workers, hot_nodes=hot_nodes,
                             slots_per_hot_node=slots_per_hot_node)}

    # ---- prepare "hot" nodes: few slots, many verified snapshots, nobody restoring there now
    hot = db.all_(
        "SELECT s.node_id, count(*) AS n FROM snapshot s JOIN storage_node n USING (node_id) "
        "WHERE s.verified AND s.expires_at > now() AND n.status = 'online' AND n.site IN ('LHR','KHI') "
        "  AND NOT EXISTS (SELECT 1 FROM restore_request r WHERE r.node_id = s.node_id "
        "                  AND r.status IN ('queued','running')) "
        "GROUP BY s.node_id ORDER BY n DESC LIMIT %s", (hot_nodes,))
    hot_ids = [h["node_id"] for h in hot]
    if not hot_ids:
        raise RuntimeError("no suitable storage nodes - run scripts.generate_data first")
    saved = db.all_("SELECT node_id, free_slots, total_slots FROM storage_node WHERE node_id = ANY(%s)",
                    (hot_ids,))
    db.one("WITH u AS (UPDATE storage_node SET total_slots = %s, free_slots = %s "
           "WHERE node_id = ANY(%s) RETURNING 1) SELECT count(*) FROM u",
           (slots_per_hot_node, slots_per_hot_node, hot_ids))
    snaps = [r["snapshot_id"] for r in db.all_(
        "SELECT snapshot_id FROM snapshot WHERE node_id = ANY(%s) AND verified AND expires_at > now() "
        "ORDER BY random() LIMIT %s", (hot_ids, restores))]
    all_nodes = [r["node_id"] for r in db.all_(
        "SELECT node_id FROM storage_node WHERE site IN ('LHR','KHI') AND status = 'online'")]
    before = db.one("SELECT (SELECT count(*) FROM backup_job) AS jobs,"
                    " (SELECT count(*) FROM restore_request) AS restores,"
                    " (SELECT COALESCE(max(job_id), 0) FROM backup_job) AS max_job")
    progress(f"hot nodes {hot_ids} with {slots_per_hot_node} slots each; "
             f"{len(snaps)} restore targets")

    q = queue.Queue()
    lat_start, lat_snap, lat_restore, restore_wait = [], [], [], []
    stats = {"started": 0, "snapshots": 0, "rejected": 0, "no_snapshot": 0, "errors": 0,
             "restores_ok": 0, "restores_failed": 0}
    lock = threading.Lock()
    done_producing = threading.Event()

    def bump(k, n=1):
        with lock:
            stats[k] += n

    def ingest_worker():
        r = random.Random(rng.random())
        while True:
            try:
                job = q.get(timeout=0.2)
            except queue.Empty:
                if done_producing.is_set():
                    return
                continue
            try:
                t0 = time.perf_counter()
                services.start_job(job["job_id"], job["scheduled_at"])
                with lock:
                    lat_start.append(time.perf_counter() - t0)
                bump("started")
                if job["job_type"] != "log" or r.random() < 0.31:
                    csum = hashlib.sha256(f"{job['job_id']}".encode()).hexdigest()
                    t1 = time.perf_counter()
                    res = services.ingest_snapshot(job["job_id"], job["scheduled_at"],
                                                   r.choice(all_nodes), r.randint(5, 50) * 10 ** 6,
                                                   csum)
                    with lock:
                        lat_snap.append(time.perf_counter() - t1)
                    bump("snapshots" if res["snapshot_id"] else "rejected")
                else:
                    services.finish_job(job["job_id"], job["scheduled_at"])
                    bump("no_snapshot")
            except Exception as e:                       # noqa: BLE001 - counted and reported
                bump("errors")
                if stats["errors"] <= 3:
                    progress(f"  ingest error: {e.__class__.__name__}: {str(e)[:120]}")

    def restore_one(snapshot_id):
        t0 = time.perf_counter()
        try:
            r = services.reserve_restore_wait(snapshot_id, timeout=120)
            with lock:
                restore_wait.append(r["waited_s"])
            services.start_restore(r["restore_id"])
            time.sleep(random.uniform(0.05, 0.15))       # the restore itself
            services.finish_restore(r["restore_id"], "done")
            with lock:
                lat_restore.append(time.perf_counter() - t0)
            bump("restores_ok")
        except Exception as e:                           # noqa: BLE001
            bump("restores_failed")
            if stats["restores_failed"] <= 3:
                progress(f"  restore error: {e.__class__.__name__}: {str(e)[:120]}")

    t_begin = time.perf_counter()
    workers = [threading.Thread(target=ingest_worker, daemon=True) for _ in range(ingest_workers)]
    for w in workers:
        w.start()

    # scheduler: creates staggered batches (compressed time) and hands them to workers
    start = dt.datetime.now(dt.timezone.utc) - dt.timedelta(seconds=window_seconds)
    sched_result = {}

    def scheduler():
        sched_result.update(services.schedule_window(
            jobs, window_seconds=window_seconds, batch_size=batch_size, start=start,
            pacing_s=pacing_s, rng=random.Random(seed),
            on_batch=lambda rows: [q.put(r) for r in rows]))
        done_producing.set()
    sched = threading.Thread(target=scheduler, daemon=True)
    sched.start()

    # ransomware alert: all restores arrive together, a moment after ingest started
    time.sleep(min(1.0, 0.05 * 20))
    t_restore0 = time.perf_counter()
    with ThreadPoolExecutor(max_workers=restore_workers) as pool:
        list(pool.map(restore_one, snaps))
    restore_wall = time.perf_counter() - t_restore0

    sched.join()
    for w in workers:
        w.join()
    wall = time.perf_counter() - t_begin

    # ---- verify
    after = db.one("SELECT (SELECT count(*) FROM backup_job) AS jobs,"
                   " (SELECT count(*) FROM restore_request) AS restores")
    leftover = db.one("SELECT count(*) AS n FROM restore_request "
                      "WHERE status IN ('queued','running') AND node_id = ANY(%s)", (hot_ids,))["n"]
    slots = db.all_("SELECT node_id, free_slots, total_slots FROM storage_node WHERE node_id = ANY(%s)",
                    (hot_ids,))
    slots_ok = all(s["free_slots"] == s["total_slots"] for s in slots)
    unfinished = db.one("SELECT count(*) AS n FROM backup_job WHERE job_id > %s "
                        "AND status IN ('queued','running')", (before["max_job"],))["n"]
    consistency = consistency_check()

    # restore the hot nodes to their original slot configuration
    for s in saved:
        db.one("WITH u AS (UPDATE storage_node SET total_slots = %s, free_slots = %s "
               "WHERE node_id = %s RETURNING 1) SELECT count(*) FROM u",
               (s["total_slots"], s["free_slots"], s["node_id"]))

    result.update({
        "wall_seconds": round(wall, 2),
        "jobs_created": sched_result.get("created"),
        "jobs_started": stats["started"],
        "jobs_per_second": round(stats["started"] / wall, 1) if wall else None,
        "fits_in_window": wall < window_seconds,
        "snapshots_registered": stats["snapshots"],
        "snapshots_rejected": stats["rejected"],
        "log_jobs_without_snapshot": stats["no_snapshot"],
        "ingest_errors": stats["errors"],
        "job_rows_added": after["jobs"] - before["jobs"],
        "jobs_left_unfinished": unfinished,
        "start_latency": summarize(lat_start),
        "snapshot_latency": summarize(lat_snap),
        "restores_requested": len(snaps),
        "restores_served": stats["restores_ok"],
        "restores_failed": stats["restores_failed"],
        "restore_wall_seconds": round(restore_wall, 2),
        "restore_wait_for_slot": summarize(restore_wait),
        "restore_total_latency": summarize(lat_restore),
        "restores_still_active": leftover,
        "slots_all_returned": slots_ok,
        "consistency": consistency,
    })
    result["pass"] = bool(
        stats["errors"] == 0
        and stats["started"] == (sched_result.get("created") or -1)
        and unfinished == 0
        and wall < window_seconds
        and stats["restores_ok"] == len(snaps) and len(snaps) >= min(restores, 1)
        and leftover == 0 and slots_ok
        and consistency["nodes_inconsistent"] == 0 and consistency["clients_inconsistent"] == 0)
    return result


if __name__ == "__main__":
    import json
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    ap.add_argument("--jobs", type=int, default=20000)
    ap.add_argument("--restores", type=int, default=300)
    ap.add_argument("--ingest-workers", type=int, default=16)
    ap.add_argument("--restore-workers", type=int, default=60)
    ap.add_argument("--hot-nodes", type=int, default=10)
    ap.add_argument("--slots", type=int, default=3)
    a = ap.parse_args()
    res = run_peak(a.jobs, a.restores, ingest_workers=a.ingest_workers,
                   restore_workers=a.restore_workers, hot_nodes=a.hot_nodes, slots_per_hot_node=a.slots)
    print(json.dumps(res, indent=2, default=str))
    raise SystemExit(0 if res["pass"] else 1)
