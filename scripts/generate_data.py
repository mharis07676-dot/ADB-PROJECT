"""Synthetic data generator (section 3 of the documentation).

    python -m scripts.generate_data                # scale 0.1  (~640k records, about a minute)
    python -m scripts.generate_data --scale 1      # full volumes, ~6.4 million records
    python -m scripts.generate_data --group 7      # seed = group number (reproducible)

Volumes at scale 1 (section 3):
  5,000 clients | 20,000 protected databases | 1,500,000 backup jobs | 800,000 snapshots
  60,000 restore requests + failover events | 60 storage nodes
  4,000,000 telemetry/audit events (MongoDB, or PostgreSQL JSONB fallback)
  50,000 dependency-graph edges

Data-quality rules (section 3.1):
  * random seed = group number
  * the top 1% of clients produce about 40% of all jobs
  * >= 5% of records are late, duplicate or out of order (agent retries after network loss)
"""
import argparse
import datetime as dt
import io
import json
import time

import numpy as np
import psycopg2

from app import config, db
from app.graph import get_graph
from app.telemetry import get_store

RETENTION = config.RETENTION_DAYS
SPAN_DAYS = 120
TOP_SHARE = 0.40
TOP_FRACTION = 0.01
REGIONS = ["PB", "SD", "INTL"]                   # Punjab, Sindh, international (report 2.1)
SLA = {"gold": (5, 15), "silver": (60, 120), "bronze": (360, 480)}     # (RPO, RTO) in minutes
RATE_PER_GB = 0.02                                 # flat USD 0.02 / GB (report 7.1: 5 GB -> 0.10)
ENGINES = ["postgresql", "mysql", "mssql", "mongodb", "oracle"]
TELEMETRY_TYPES = ["agent_heartbeat", "backup_started", "backup_completed", "log_segment_received",
                   "agent_retry", "restore_started", "restore_completed", "checksum_failed",
                   "audit_login", "audit_config_change"]
TELEMETRY_P = [0.35, 0.12, 0.12, 0.20, 0.08, 0.02, 0.02, 0.01, 0.04, 0.04]


def ts(arr_seconds, base):
    """epoch-offset seconds (numpy int array) -> list of PostgreSQL timestamp strings."""
    a = (np.datetime64(base.replace(tzinfo=None), "s") + arr_seconds.astype("timedelta64[s]"))
    return np.char.add(np.datetime_as_string(a, unit="s"), "+00").tolist()


def tf(b):
    return np.where(b, "t", "f").tolist()


def hex_ids(rng, n, nbytes=16):
    raw = rng.bytes(n * nbytes).hex()
    w = nbytes * 2
    return [raw[i * w:(i + 1) * w] for i in range(n)]


def copy(cur, table, cols, data, chunk=200_000):
    """COPY column lists into table in chunks."""
    n = len(data[0])
    for lo in range(0, n, chunk):
        buf = io.StringIO()
        sl = [c[lo:lo + chunk] for c in data]
        buf.write("\n".join("\t".join(map(str, r)) for r in zip(*sl)))
        buf.write("\n")
        buf.seek(0)
        cur.copy_expert(f"COPY {table} ({','.join(cols)}) FROM STDIN", buf)


def log(msg, t0=[time.time()]):
    print(f"[{time.time() - t0[0]:7.1f}s] {msg}", flush=True)


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    ap.add_argument("--scale", type=float, default=0.1, help="1.0 = full documented volumes")
    ap.add_argument("--group", type=int, default=config.GROUP_NUMBER, help="random seed")
    ap.add_argument("--no-telemetry", action="store_true")
    args = ap.parse_args()

    s, seed = args.scale, args.group
    rng = np.random.default_rng(seed)
    now = dt.datetime.now(dt.timezone.utc).replace(microsecond=0)
    t_now = 0                                           # we work in seconds relative to `now`
    span = SPAN_DAYS * 86400

    n_client = max(100, int(5000 * s))
    n_db = max(n_client * 2, int(20000 * s))
    n_job = int(1_500_000 * s)
    n_node = 60
    n_restore_total = int(60_000 * s)
    n_failover = max(5, int(n_restore_total * 0.01))
    n_restore = n_restore_total - n_failover
    n_tele = int(4_000_000 * s)
    log(f"scale={s} seed={seed}: clients={n_client} databases={n_db} jobs={n_job} "
        f"restores={n_restore} failovers={n_failover} telemetry={n_tele}")

    conn = db.connect()
    conn.autocommit = True
    cur = conn.cursor()
    try:
        cur.execute("SET session_replication_role = replica")      # skip triggers/FK checks while loading
    except psycopg2.Error:
        print("WARNING: not a superuser - loading will be slower and triggers will fire")
    cur.execute("TRUNCATE telemetry_event, replica, purge_request, failover_event, restore_request,"
                " snapshot, backup_job, quota_billing, protected_database, client, storage_node,"
                " audit_log RESTART IDENTITY")
    if config.SITE_DSNS.get("CLD"):
        # TRUNCATE is not replicated (see sql/12_replication.sql), so reset the cloud copy too
        with psycopg2.connect(config.SITE_DSNS["CLD"]) as cconn, cconn.cursor() as ccur:
            ccur.execute("TRUNCATE client, protected_database, backup_job, snapshot, restore_request,"
                         " quota_billing, storage_node, replica, purge_request, failover_event,"
                         " telemetry_event CASCADE")
        log("cloud replica reset (TRUNCATE is not replicated)")
    for lo in range(-8, 4):                                       # partitions covering the data span
        cur.execute("SELECT ensure_job_partition(%s)", (now + dt.timedelta(days=30 * lo),))
    log("tables truncated, partitions ready")

    # ---------------------------------------------------------------- clients
    plan = rng.choice(["basic", "standard", "premium"], n_client, p=[0.5, 0.35, 0.15])
    sla = rng.choice(["bronze", "silver", "gold"], n_client, p=[0.5, 0.3, 0.2])
    region = rng.choice(REGIONS, n_client, p=[0.45, 0.30, 0.25])
    restricted = (region != "INTL") & (rng.random(n_client) < 0.30)   # restricted => PB or SD only
    copy(cur, "client", ["client_id", "name", "contact_email", "plan", "sla", "region",
                         "residency_restricted"],
         [list(range(1, n_client + 1)), [f"Client-{i:05d}" for i in range(1, n_client + 1)],
          [f"ops{i}@client{i:05d}.example" for i in range(1, n_client + 1)],
          plan.tolist(), sla.tolist(), region.tolist(), tf(restricted)])
    log(f"clients loaded ({int(restricted.sum())} restricted = in-country only)")

    # --------------------------------------------------------------- databases
    db_client = np.concatenate([np.arange(n_client), rng.integers(0, n_client, n_db - n_client)])
    rng.shuffle(db_client)                                        # every client owns >= 1 database
    sla_of_db = sla[db_client]
    rpo = np.array([SLA[x][0] for x in sla_of_db])
    rto = np.array([SLA[x][1] for x in sla_of_db])
    db_size = np.round(np.minimum(rng.lognormal(np.log(40), 1.1, n_db), 5000), 2)     # GB
    copy(cur, "protected_database",
         ["database_id", "client_id", "engine", "size_gb", "rpo_min", "rto_min", "restricted"],
         [list(range(1, n_db + 1)), (db_client + 1).tolist(),
          rng.choice(ENGINES, n_db, p=[0.35, 0.25, 0.15, 0.15, 0.10]).tolist(),
          db_size.tolist(), rpo.tolist(), rto.tolist(), tf(restricted[db_client])])
    log("databases loaded")

    # ----------------------- job skew: the top 1% of clients produce ~40% of jobs
    n_top = max(1, int(round(n_client * TOP_FRACTION)))
    top_clients = rng.choice(n_client, n_top, replace=False)
    is_top = np.zeros(n_client, bool)
    is_top[top_clients] = True
    client_w = np.where(is_top, TOP_SHARE / n_top, (1 - TOP_SHARE) / (n_client - n_top))
    dbs_per_client = np.bincount(db_client, minlength=n_client)
    # a top client with no database would lose its share; renormalise defensively
    db_w = client_w[db_client] / dbs_per_client[db_client]
    db_w = db_w / db_w.sum()

    # -------------------------------------------------------------- storage nodes
    site_of_node = np.array(["LHR"] * 30 + ["KHI"] * 20 + ["CLD"] * 10)
    nodes_by_site = {k: np.where(site_of_node == k)[0] for k in ("LHR", "KHI", "CLD")}

    # ------------------------------------------------------------------- jobs
    job_db = rng.choice(n_db, n_job, p=db_w)
    job_type = rng.choice(["full", "incremental", "log"], n_job, p=[0.10, 0.30, 0.60])
    # 60% of jobs start in the nightly 00:00-02:00 window, the rest anytime
    day = rng.integers(0, SPAN_DAYS + 1, n_job)
    night = rng.random(n_job) < 0.60
    off_in_day = np.where(night, rng.integers(0, 7200, n_job), rng.integers(0, 86400, n_job))
    base0 = now.replace(hour=0, minute=0, second=0) - dt.timedelta(days=SPAN_DAYS)  # span start
    sched = day * 86400 + off_in_day                           # seconds since base0
    limit = int((now - base0).total_seconds()) - 5             # nothing is scheduled in the future
    sched = np.where(sched > limit, sched - 86400, sched)
    status = rng.choice(["success", "failed", "checksum_failed", "quota_exceeded"], n_job,
                        p=[0.91, 0.07, 0.01, 0.01])
    age_s = int((now - base0).total_seconds()) - sched
    status = np.where(age_s < 1800, np.where(rng.random(n_job) < 0.5, "queued", "running"), status)
    dur = np.minimum(rng.lognormal(np.log(600), 0.9, n_job), 20000).astype(np.int64)
    finished = np.where(np.isin(status, ["queued", "running"]), -1, sched + dur)
    job_restricted = restricted[db_client[job_db]]
    request_key = hex_ids(rng, n_job)
    # bytes moved by a job (full >> incremental >> log); the snapshot of a successful job has the same size
    med = np.select([job_type == "full", job_type == "incremental"], [2.0e9, 2.0e8], 2.0e7)
    job_bytes = np.maximum(rng.lognormal(np.log(med), 0.9), 1e5).astype(np.int64)
    # received_at = scheduled_at + agent delay; ~6% are late (> LATE_SECONDS after the schedule)
    delay = np.where(rng.random(n_job) < 0.06, rng.integers(config.LATE_SECONDS * 2, 6 * 3600, n_job),
                     rng.integers(0, 5, n_job))

    order = rng.permutation(n_job)                             # out-of-order arrival
    cols_job = ["job_id", "database_id", "job_type", "status", "request_key", "scheduled_at",
                "received_at", "finished_at", "bytes", "restricted"]
    sched_s = ts(sched, base0)
    recv_s = ts(np.minimum(sched + delay, int((now - base0).total_seconds())), base0)
    fin_s = ts(np.maximum(finished, 0), base0)
    fin_s = [f if fi >= 0 else r"\N" for f, fi in zip(fin_s, finished.tolist())]
    bytes_s = [str(b) if st == "success" else r"\N" for b, st in zip(job_bytes.tolist(), status.tolist())]
    job_ids = np.arange(1, n_job + 1)
    copy(cur, "backup_job", cols_job,
         [job_ids[order].tolist(), (job_db[order] + 1).tolist(), job_type[order].tolist(),
          status[order].tolist(), [request_key[i] for i in order], [sched_s[i] for i in order],
          [recv_s[i] for i in order], [fin_s[i] for i in order], [bytes_s[i] for i in order],
          np.where(job_restricted[order], "t", "f").tolist()])
    log(f"{n_job} backup jobs loaded")

    # agent retries: >=5% duplicate requests (same request_key + scheduled_at, new job id).
    n_dup = int(n_job * 0.06)
    dup_src = rng.choice(n_job, n_dup, replace=False)
    cur.execute("CREATE TEMP TABLE stg_job (LIKE backup_job INCLUDING DEFAULTS)")
    copy(cur, "stg_job", cols_job,
         [(np.arange(n_dup) + n_job + 1).tolist(), (job_db[dup_src] + 1).tolist(),
          job_type[dup_src].tolist(), ["queued"] * n_dup, [request_key[i] for i in dup_src],
          [sched_s[i] for i in dup_src], [recv_s[i] for i in dup_src], [r"\N"] * n_dup,
          [r"\N"] * n_dup, np.where(job_restricted[dup_src], "t", "f").tolist()])
    cur.execute("INSERT INTO backup_job SELECT * FROM stg_job ON CONFLICT DO NOTHING")
    dup_inserted = cur.rowcount
    log(f"{n_dup} duplicate job submissions replayed: {n_dup - dup_inserted} rejected by the "
        f"UNIQUE constraint, {dup_inserted} inserted (should be 0)")
    cur.execute("DROP TABLE stg_job")

    # -------------------------------------------------------------- snapshots
    has_snap = (status == "success") & ((job_type != "log") | (rng.random(n_job) < 0.31))
    snap_job = np.where(has_snap)[0]                            # index into job arrays
    n_snap = len(snap_job)
    sj_type = job_type[snap_job]
    sj_db = job_db[snap_job]
    sj_client = db_client[sj_db]
    sj_restricted = restricted[sj_client]
    # node choice: restricted clients only on LHR/KHI ("restricted clients stay in Lahore and Karachi")
    site_pick = rng.choice(["LHR", "KHI", "CLD"], n_snap, p=[0.5, 0.3, 0.2])
    site_pick = np.where(sj_restricted & (site_pick == "CLD"),
                         rng.choice(["LHR", "KHI"], n_snap, p=[0.6, 0.4]), site_pick)
    snap_node = np.empty(n_snap, np.int64)
    for k in ("LHR", "KHI", "CLD"):
        m = site_pick == k
        snap_node[m] = rng.choice(nodes_by_site[k], int(m.sum()))
    snap_size = job_bytes[snap_job]
    snap_verified = rng.random(n_snap) < 0.97
    ret_days = np.select([sj_type == "full", sj_type == "incremental"], [RETENTION["full"],
                                                                         RETENTION["incremental"]],
                         RETENTION["log"])
    snap_sched = sched[snap_job]
    expires = snap_sched + ret_days * 86400
    snap_ids = np.arange(1, n_snap + 1)
    copy(cur, "snapshot",
         ["snapshot_id", "job_id", "scheduled_at", "node_id", "size_bytes", "checksum", "verified",
          "expires_at", "locator", "restricted"],
         [snap_ids.tolist(), job_ids[snap_job].tolist(), ts(snap_sched, base0),
          (snap_node + 1).tolist(), snap_size.tolist(), hex_ids(rng, n_snap, 32),
          tf(snap_verified), ts(expires, base0),
          [f"vault://node{n + 1}/snap{i}" for n, i in zip(snap_node.tolist(), snap_ids.tolist())],
          tf(sj_restricted)])
    log(f"{n_snap} snapshots loaded ({int((~snap_verified).sum())} unverified)")

    # ----------------------------------------------------------- restore requests
    ok_snaps = np.where(snap_verified)[0]
    pick = rng.choice(ok_snaps, n_restore)
    r_req = int((now - base0).total_seconds()) - rng.integers(60, 45 * 86400, n_restore)
    r_status = rng.choice(["done", "failed"], n_restore, p=[0.95, 0.05]).astype("U10")
    r_rto = rto[sj_db[pick]] * 60                  # rto_min -> seconds
    r_dur = np.maximum(rng.lognormal(np.log(r_rto * 0.5), 0.8), 20).astype(np.int64)
    r_done = r_req + r_dur
    # a few restores are active right now (they hold slots)
    max_slots = 20
    n_active = min(int(n_node * 3), max(5, int(200 * s)))
    active_idx = np.arange(n_active)
    active_nodes = snap_node[pick[active_idx]]
    # no node may hold more active restores than it has slots
    r_status[active_idx] = np.where(rng.random(n_active) < 0.5, "queued", "running")
    r_req[active_idx] = int((now - base0).total_seconds()) - rng.integers(10, 600, n_active)
    r_done_s = ts(r_done, base0)
    for i in active_idx:
        r_done_s[i] = r"\N"
    node_active = np.bincount(active_nodes, minlength=n_node)
    if node_active.max() > max_slots:
        raise SystemExit("too many active restores on one node - lower n_active")
    copy(cur, "restore_request",
         ["restore_id", "snapshot_id", "node_id", "status", "requested_at", "finished_at",
          "restricted"],
         [list(range(1, n_restore + 1)), (pick + 1).tolist(), (snap_node[pick] + 1).tolist(),
          r_status.tolist(), ts(r_req, base0), r_done_s, tf(sj_restricted[pick])])
    log(f"{n_restore} restore requests loaded ({n_active} active)")

    # ---------------------------------------------------------- failover events
    kinds = rng.choice(["failover", "switchover", "pitr", "restore_drill"], n_failover,
                       p=[0.2, 0.3, 0.4, 0.1])
    f_start = int((now - base0).total_seconds()) - rng.integers(3600, SPAN_DAYS * 86400, n_failover)
    f_from = rng.choice(["LHR", "KHI"], n_failover)
    f_to = np.where(f_from == "LHR", "KHI", "LHR")
    copy(cur, "failover_event",
         ["kind", "from_site", "to_site", "status", "requested_by", "started_at", "completed_at",
          "details"],
         [kinds.tolist(), f_from.tolist(), f_to.tolist(), ["completed"] * n_failover,
          ["seed"] * n_failover, ts(f_start, base0), ts(f_start + rng.integers(30, 280, n_failover), base0),
          [json.dumps({"synthetic": True})] * n_failover])
    log(f"{n_failover} failover events loaded")

    # ------------------------------------- storage nodes + quotas from real totals
    used_node = np.bincount(snap_node, weights=snap_size, minlength=n_node).astype(np.int64)
    capacity = np.maximum((used_node * rng.uniform(1.25, 1.6, n_node)).astype(np.int64), 10 ** 12)
    free = max_slots - node_active
    copy(cur, "storage_node",
         ["node_id", "site", "capacity_bytes", "used_bytes", "free_slots", "total_slots", "status"],
         [list(range(1, n_node + 1)), site_of_node.tolist(), capacity.tolist(), used_node.tolist(),
          free.tolist(), [max_slots] * n_node, ["online"] * n_node])

    used_client = np.bincount(sj_client, weights=snap_size, minlength=n_client).astype(np.int64)
    quota = np.maximum((used_client * 1.25).astype(np.int64), 10 ** 11)
    charge = np.bincount(sj_client, weights=np.round(snap_size / 1e9 * RATE_PER_GB, 2),
                         minlength=n_client)
    copy(cur, "quota_billing", ["client_id", "quota_bytes", "used_bytes", "amount_due",
                                "restricted"],
         [list(range(1, n_client + 1)), quota.tolist(), used_client.tolist(),
          np.round(charge, 2).tolist(), tf(restricted)])
    log("storage nodes and quotas computed from snapshot totals")

    # ------------------------------------------------------- dependency graph
    n_rep = int(25_000 * s)
    first = rng.integers(0, n_node, n_db)
    # restricted databases must not have replicas in the cloud (site C)
    for k in range(n_db):
        if restricted[db_client[k]] and site_of_node[first[k]] == "CLD":
            first[k] = rng.choice(nodes_by_site["LHR"] if rng.random() < 0.6 else nodes_by_site["KHI"])
    extra_db = rng.choice(n_db, max(0, n_rep - n_db), replace=False)
    second = rng.integers(0, n_node, len(extra_db))
    rep_rows = {(d, int(first[d])) for d in range(n_db)}
    for d, nd in zip(extra_db.tolist(), second.tolist()):
        if restricted[db_client[d]] and site_of_node[nd] == "CLD":
            nd = int(rng.choice(nodes_by_site["LHR"]))
        if (d, nd) not in rep_rows:
            rep_rows.add((d, nd))
    rep_rows = sorted(rep_rows)
    copy(cur, "replica", ["replica_id", "database_id", "node_id"],
         [list(range(1, len(rep_rows) + 1)), [d + 1 for d, _ in rep_rows], [n + 1 for _, n in rep_rows]])
    log(f"{len(rep_rows)} replicas loaded ({2 * len(rep_rows)} HAS_REPLICA/STORED_ON edges)")

    # --------------------------------------------------------- sequences + stats
    for tbl, col in [("client", "client_id"), ("protected_database", "database_id"),
                     ("backup_job", "job_id"), ("snapshot", "snapshot_id"),
                     ("restore_request", "restore_id"), ("replica", "replica_id"),
                     ("storage_node", "node_id")]:
        cur.execute(f"SELECT setval(pg_get_serial_sequence('{tbl}', '{col}'), "
                    f"(SELECT COALESCE(max({col}), 1) FROM {tbl}))")
    cur.execute("SET session_replication_role = origin")
    for tbl in ["client", "protected_database", "backup_job", "snapshot", "restore_request",
                "storage_node", "quota_billing", "replica"]:
        cur.execute(f"ANALYZE {tbl}")
    cur.execute("REFRESH MATERIALIZED VIEW mv_restore_sla_30d")
    log("sequences reset, statistics gathered, reports refreshed")

    # ----------------------------------------------------------------- telemetry
    if not args.no_telemetry and n_tele:
        load_telemetry(rng, n_tele, n_client, n_db, db_client, db_w, now, base0)

    # -------------------------------------------------------------- verification
    cur.execute("SELECT sum(c) FROM (SELECT count(*) c FROM backup_job j "
                "JOIN protected_database d USING (database_id) "
                "GROUP BY d.client_id ORDER BY 1 DESC LIMIT %s) x", (n_top,))
    top_jobs = cur.fetchone()[0]
    cur.execute("SELECT count(*) FROM backup_job")
    total_jobs = cur.fetchone()[0]
    log(f"top {TOP_FRACTION:.0%} of clients ({n_top}) produce {100 * top_jobs / total_jobs:.1f}% of jobs "
        f"(target ~{int(TOP_SHARE * 100)}%)")
    cur.execute("SELECT count(*) FROM snapshot s JOIN storage_node n USING (node_id) "
                "WHERE s.restricted AND n.site = 'CLD'")
    log(f"restricted snapshots stored in the cloud site: {cur.fetchone()[0]} (must be 0)")

    if get_graph().backend == "neo4j":
        log(f"synchronising dependency graph to Neo4j ... {get_graph().sync()} replicas")
    log("DONE")


def load_telemetry(rng, n, n_client, n_db, db_client, db_w, now, base0):
    store = get_store()
    log(f"telemetry backend: {store.backend}")
    store.clear()
    span = int((now - base0).total_seconds())
    t_ev = rng.integers(0, span, n)
    delay = rng.integers(0, 5, n)                                # normal: 0-4 s
    late = rng.random(n) < 0.06                                  # >=5% late arrivals
    delay = np.where(late, rng.integers(config.LATE_SECONDS * 2, 6 * 3600, n), delay)
    dbi = rng.choice(n_db, n, p=db_w)
    types = rng.choice(TELEMETRY_TYPES, n, p=TELEMETRY_P)
    ids = hex_ids(rng, n)
    attempt = rng.integers(1, 5, n)
    # >=5% duplicates: the same event delivered again by a retrying agent
    n_dup = int(n * 0.06)
    dup_src = rng.choice(n, n_dup, replace=False)
    order = rng.permutation(n + n_dup)                           # out-of-order delivery

    def doc(i):
        j = i if i < n else int(dup_src[i - n])
        et = base0 + dt.timedelta(seconds=int(t_ev[j]))
        rt = et + dt.timedelta(seconds=int(delay[j]))
        d = int(dbi[j])
        details = {"reason": "network_loss", "attempt": int(attempt[j])} if types[j] == "agent_retry" \
            else {}
        return {"event_id": int(ids[j][:15], 16),          # 60-bit integer id (unique key)
                "client_id": int(db_client[d]) + 1, "database_id": d + 1, "type": str(types[j]),
                "event_time": et, "received_time": rt, "details": details}

    inserted = dups = 0
    B = 10_000
    for lo in range(0, n + n_dup, B):
        ins, dup = store.insert_many([doc(int(i)) for i in order[lo:lo + B]])
        inserted += ins
        dups += dup
        if (lo // B) % 20 == 0:
            log(f"  telemetry {lo + B}/{n + n_dup}")
    st = store.stats()
    log(f"telemetry: delivered {n + n_dup}, stored {inserted}, duplicates removed by unique "
        f"event_id {dups}, late records {st['late']} ({100 * st['late'] / max(1, st['total']):.1f}%)")


if __name__ == "__main__":
    main()
