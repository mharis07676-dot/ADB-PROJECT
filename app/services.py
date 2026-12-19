"""Business operations FR1-FR8. Thin, explicit wrappers around the SQL functions
so that API, tests and the load generator all use exactly the same code path."""
import datetime as dt
import json
import random
import time
import urllib.error
import urllib.request
import uuid

import psycopg2
from psycopg2 import errors

from . import config, db
from .graph import get_graph
from .telemetry import get_store, new_event


# ----------------------------------------------------------------- errors
class SafeNestError(Exception):
    http = 400


class NotFound(SafeNestError):
    http = 404


class SlotUnavailable(SafeNestError):
    http = 409


class NotRestorable(SafeNestError):
    http = 409


class ResidencyViolation(SafeNestError):
    http = 403


class TwoPersonViolation(SafeNestError):
    http = 403


_PGCODE = {"SN001": SlotUnavailable, "SN002": NotRestorable, "SN003": ResidencyViolation,
           "SN004": TwoPersonViolation, "SN005": NotFound, "SN006": NotRestorable}


def _translate(e):
    cls = _PGCODE.get(getattr(e, "pgcode", None))
    if cls:
        msg = getattr(getattr(e, "diag", None), "message_primary", None) or str(e).splitlines()[0]
        return cls(msg)
    return e


def _call(pool, fn):
    try:
        return db.retrying(lambda: fn())
    except psycopg2.Error as e:
        raise _translate(e) from e


def now():
    return dt.datetime.now(dt.timezone.utc)


# ------------------------------------------------------------ FR1  jobs
def register_job(database_id, job_type="incremental", request_key=None, scheduled_at=None,
                 actor=None):
    """Idempotent: a retry with the same (database_id, request_key, scheduled_at)
    returns the original job and created=False."""
    request_key = request_key or str(uuid.uuid4())
    scheduled_at = scheduled_at or now()

    def go():
        with db.tx(actor=actor) as cur:
            cur.execute("SELECT * FROM register_backup_job(%s, %s, %s, %s)",
                        (database_id, job_type, request_key, scheduled_at))
            r = cur.fetchone()
        return {"job_id": r["o_job_id"], "created": r["o_created"],
                "request_key": str(request_key), "scheduled_at": scheduled_at}
    return _call("ingest", go)


def start_job(job_id, scheduled_at):
    def go():
        with db.tx() as cur:
            cur.execute("SELECT start_backup_job(%s, %s) AS ok", (job_id, scheduled_at))
            return cur.fetchone()["ok"]
    return _call("ingest", go)


def finish_job(job_id, scheduled_at, status="success"):
    """Close a job that produced no snapshot (e.g. a log job with nothing to keep)."""
    def go():
        with db.tx() as cur:
            cur.execute("UPDATE backup_job SET status = %s, finished_at = now() "
                        "WHERE job_id = %s AND scheduled_at = %s AND status IN ('queued','running')",
                        (status, job_id, scheduled_at))
            return cur.rowcount == 1
    return _call("ingest", go)


def schedule_window(count, window_seconds=7200, batch_size=250, start=None, database_ids=None,
                    pacing_s=0.0, on_batch=None, rng=None):
    """Create `count` queued jobs whose start times are staggered over a window in
    small batches (section 3.2). on_batch(rows) lets a dispatcher start them."""
    rng = rng or random.Random()
    start = start or now()
    if database_ids is None:
        database_ids = [r["database_id"] for r in
                        db.all_("SELECT database_id FROM protected_database")]
    batches = max(1, -(-count // batch_size))
    step = window_seconds / batches
    created = 0
    for b in range(batches):
        n = min(batch_size, count - b * batch_size)
        dbs = [rng.choice(database_ids) for _ in range(n)]
        types = rng.choices(["full", "incremental", "log"], weights=[10, 30, 60], k=n)
        at = start + dt.timedelta(seconds=b * step)

        def go():
            with db.tx() as cur:
                cur.execute(
                    "INSERT INTO backup_job (database_id, job_type, status, request_key, scheduled_at) "
                    "SELECT x.d, x.t, 'queued', gen_random_uuid(), %s "
                    "FROM unnest(%s::bigint[], %s::text[]) AS x(d, t) "
                    "ON CONFLICT DO NOTHING RETURNING job_id, scheduled_at, database_id, job_type",
                    (at, dbs, types))
                return cur.fetchall()
        rows = _call("ingest", go)
        created += len(rows)
        if on_batch:
            on_batch(rows)
        if pacing_s:
            time.sleep(pacing_s)
    return {"requested": count, "created": created, "batches": batches,
            "window_seconds": window_seconds}


# ------------------------------------------- FR2 / FR4  snapshots + billing
def ingest_snapshot(job_id, scheduled_at, node_id, size_bytes, checksum, computed_checksum=None,
                    retention_days=None, locator=None, actor=None):
    """Register a verified snapshot and bill for it. Returns
    {snapshot_id, status}; snapshot_id is None when rejected (status says why)."""
    computed_checksum = checksum if computed_checksum is None else computed_checksum

    def go():
        with db.tx(actor=actor) as cur:
            cur.execute("SELECT job_type FROM backup_job WHERE job_id = %s AND scheduled_at = %s",
                        (job_id, scheduled_at))
            r = cur.fetchone()
            if not r:
                raise NotFound(f"backup job {job_id} not found")
            days = retention_days if retention_days is not None \
                else config.RETENTION_DAYS.get(r["job_type"], 30)
            cur.execute("SELECT register_snapshot(%s, %s, %s, %s, %s, %s, %s, %s) AS id",
                        (job_id, scheduled_at, node_id, size_bytes, checksum, computed_checksum,
                         now() + dt.timedelta(days=days), locator))
            sid = cur.fetchone()["id"]
            cur.execute("SELECT status FROM backup_job WHERE job_id = %s AND scheduled_at = %s",
                        (job_id, scheduled_at))
            return {"snapshot_id": sid, "status": cur.fetchone()["status"]}
    return _call("ingest", go)


def verify_snapshot(snapshot_id, recomputed_checksum, actor=None):
    def go():
        with db.tx(actor=actor) as cur:
            cur.execute("SELECT verify_snapshot(%s, %s) AS ok", (snapshot_id, recomputed_checksum))
            return cur.fetchone()["ok"]
    return _call("ingest", go)


# ------------------------------------------------------- FR3  restores
def reserve_restore(snapshot_id, node_id=None, actor=None):
    """Reserve a restore slot (6.1). Uses the dedicated restore pool, so a heavy
    ingest night cannot starve urgent restores."""
    def go():
        with db.tx("restore", actor=actor) as cur:
            nid = node_id
            if nid is None:
                cur.execute("SELECT node_id FROM snapshot WHERE snapshot_id = %s", (snapshot_id,))
                r = cur.fetchone()
                if not r:
                    raise NotFound(f"snapshot {snapshot_id} not found")
                nid = r["node_id"]
            cur.execute("SELECT reserve_restore_slot(%s, %s) AS id", (nid, snapshot_id))
            return {"restore_id": cur.fetchone()["id"], "node_id": nid}
    return _call("restore", go)


def reserve_restore_wait(snapshot_id, timeout=60.0, actor=None):
    """Queue for a slot: retry (jittered) until one frees up or timeout."""
    t0 = time.monotonic()
    delay = 0.02
    while True:
        try:
            r = reserve_restore(snapshot_id, actor=actor)
            r["waited_s"] = round(time.monotonic() - t0, 4)
            return r
        except SlotUnavailable:
            if time.monotonic() - t0 > timeout:
                raise
            time.sleep(random.uniform(delay / 2, delay))
            delay = min(delay * 1.5, 0.25)


def start_restore(restore_id):
    def go():
        with db.tx("restore") as cur:
            cur.execute("SELECT start_restore(%s) AS ok", (restore_id,))
            return cur.fetchone()["ok"]
    return _call("restore", go)


def finish_restore(restore_id, outcome="done", actor=None):
    outcome = "done" if outcome == "completed" else outcome      # accept the old spelling
    def go():
        with db.tx("restore", actor=actor) as cur:
            cur.execute("SELECT release_restore_slot(%s, %s) AS ok", (restore_id, outcome))
            ok = cur.fetchone()["ok"]
            if ok:   # a PITR plan that owns this restore is finished too
                cur.execute("UPDATE failover_event SET status = %s, completed_at = now() "
                            "WHERE kind = 'pitr' AND status = 'started' "
                            "AND details->>'restore_id' = %s::text", (outcome, restore_id))
            return ok
    return _call("restore", go)


def pending_restores(limit=50):
    return db.all_("SELECT restore_id, snapshot_id, node_id, status, requested_at "
                   "FROM restore_request WHERE status IN ('queued','running') "
                   "ORDER BY requested_at LIMIT %s", (limit,), pool="restore")


# ------------------------------------------------------ FR6  retention
def purge_expired(batch=1000, actor="retention"):
    def go():
        with db.tx(actor=actor) as cur:
            cur.execute("SELECT * FROM purge_expired_snapshots(%s)", (batch,))
            r = cur.fetchone()
            return {"purged": r["o_purged"], "freed_bytes": r["o_freed"]}
    return _call("ingest", go)


def request_manual_purge(snapshot_id, requested_by, reason):
    def go():
        with db.tx(actor=requested_by) as cur:
            cur.execute("SELECT request_manual_purge(%s, %s, %s) AS id",
                        (snapshot_id, requested_by, reason))
            return {"request_id": cur.fetchone()["id"], "status": "awaiting_second_approver"}
    return _call("ingest", go)


def approve_manual_purge(request_id, approver):
    def go():
        with db.tx(actor=approver) as cur:
            cur.execute("SELECT approve_manual_purge(%s, %s) AS ok", (request_id, approver))
            return {"executed": cur.fetchone()["ok"]}
    return _call("ingest", go)


# ------------------------------------------------ FR5  PITR / failover
def restore_point(database_id, target_time):
    """Pick the recovery chain for a point-in-time restore. The choice depends on
    several rows, so it runs SERIALIZABLE and retries on serialization failure."""
    def go():
        with db.tx(isolation="SERIALIZABLE", readonly=True) as cur:
            cur.execute("SELECT * FROM recovery_chain(%s, %s)", (database_id, target_time))
            rows = cur.fetchall()
        chain = [dict(r, scheduled_at=r["scheduled_at"]) for r in rows]
        return {"database_id": database_id, "target_time": target_time, "chain": chain,
                "restorable": bool(chain) and all(r["verified"] for r in chain)
                and chain[0]["job_type"] == "full"}
    return _call("ingest", go)


def plan_pitr(database_id, target_time, target_site="KHI", requested_by="operator"):
    """Choose the chain, check residency, reserve a slot on the node that holds the
    base backup and record the event (FR5)."""
    plan = restore_point(database_id, target_time)
    if not plan["restorable"]:
        raise NotRestorable("no complete, verified recovery chain for that time")
    owner = db.one("SELECT c.residency_restricted, c.client_id FROM protected_database d "
                   "JOIN client c ON c.client_id = d.client_id WHERE d.database_id = %s",
                   (database_id,))
    if owner["residency_restricted"] and target_site == "CLD":
        raise ResidencyViolation("client data may not leave Lahore/Karachi")
    base = plan["chain"][0]
    slot = reserve_restore(base["snapshot_id"], actor=requested_by)

    def go():
        with db.tx(actor=requested_by) as cur:
            cur.execute("SELECT site FROM storage_node WHERE node_id = %s", (base["node_id"],))
            from_site = cur.fetchone()["site"]
            cur.execute("INSERT INTO failover_event (kind, from_site, to_site, database_id, status,"
                        " requested_by, details) VALUES ('pitr', %s, %s, %s, 'started', %s, %s)"
                        " RETURNING failover_id",
                        (from_site, target_site, database_id, requested_by,
                         json.dumps({"restore_id": slot["restore_id"],
                                     "target_time": str(target_time),
                                     "chain": [c["snapshot_id"] for c in plan["chain"]]})))
            return cur.fetchone()["failover_id"]
    plan["failover_id"] = _call("ingest", go)
    plan["restore_id"] = slot["restore_id"]
    return plan


def record_failover(kind, from_site, to_site, requested_by="operator", status="completed",
                    details=None, started_at=None):
    def go():
        with db.tx(actor=requested_by) as cur:
            cur.execute(
                "INSERT INTO failover_event (kind, from_site, to_site, status, requested_by,"
                " started_at, completed_at, details) VALUES (%s,%s,%s,%s,%s,%s,"
                " CASE WHEN %s = 'completed' THEN now() END, %s) RETURNING failover_id",
                (kind, from_site, to_site, status, requested_by, started_at or now(), status,
                 json.dumps(details or {})))
            return cur.fetchone()["failover_id"]
    return _call("ingest", go)


def _patroni(site, path, method="GET", body=None, timeout=4):
    url = config.PATRONI_URLS.get(site)
    if not url:
        return None
    req = urllib.request.Request(url.rstrip("/") + path, method=method,
                                 data=json.dumps(body).encode() if body else None,
                                 headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return r.status, json.loads(r.read() or b"{}")
    except urllib.error.HTTPError as e:
        try:
            return e.code, json.loads(e.read() or b"{}")
        except Exception:
            return e.code, {}
    except Exception:
        return None


def trigger_switchover(to_site="KHI", requested_by="operator"):
    """Planned switchover through Patroni's REST API (needs the HA stack)."""
    if to_site not in ("LHR", "KHI"):
        raise SafeNestError("to_site must be LHR or KHI")
    from_site = "LHR" if to_site == "KHI" else "KHI"
    leader = {"LHR": "lahore", "KHI": "karachi"}[from_site]
    cand = {"LHR": "lahore", "KHI": "karachi"}[to_site]
    started = now()
    res = _patroni(from_site, "/switchover", "POST", {"leader": leader, "candidate": cand})
    if res is None:
        raise SafeNestError("Patroni is not configured/reachable - start the HA stack "
                            "(docker compose up) to use switchover")
    status = "completed" if res[0] in (200, 202) else "failed"
    fid = record_failover("switchover", from_site, to_site, requested_by, status,
                          {"patroni_status": res[0], "response": res[1]}, started)
    return {"failover_id": fid, "status": status, "patroni": res[1]}


def cluster_status():
    """Where is the primary, who is replicating (and synchronously?), cloud lag."""
    out = {"patroni": {}, "replication": [], "cloud": None}
    for site in ("LHR", "KHI"):
        r = _patroni(site, "/patroni")
        if r:
            out["patroni"][site] = {"http": r[0], "role": r[1].get("role"),
                                    "state": r[1].get("state"), "timeline": r[1].get("timeline"),
                                    "sync_standby": r[1].get("sync_standby")}
    try:
        out["is_replica"] = db.one("SELECT pg_is_in_recovery() AS r")["r"]
        out["replication"] = db.all_(
            "SELECT application_name, client_addr::text, state, sync_state, "
            "pg_wal_lsn_diff(pg_current_wal_lsn(), replay_lsn)::bigint AS lag_bytes "
            "FROM pg_stat_replication") if not out["is_replica"] else []
        out["synchronous_standby_names"] = db.one("SHOW synchronous_standby_names")[
            "synchronous_standby_names"]
    except psycopg2.Error as e:
        out["error"] = str(e).splitlines()[0]
    if config.SITE_DSNS.get("CLD"):
        try:
            with db.connect(config.SITE_DSNS["CLD"]) as c, c.cursor() as cur:
                cur.execute("SELECT subname, subenabled FROM pg_subscription")
                subs = cur.fetchall()
                cur.execute("SELECT (SELECT count(*) FROM client), "
                            "(SELECT count(*) FROM client WHERE residency_restricted)")
                n, restricted = cur.fetchone()
            out["cloud"] = {"subscriptions": [list(s) for s in subs], "clients": n,
                            "restricted_clients_in_cloud": restricted}
        except Exception as e:
            out["cloud"] = {"error": str(e).splitlines()[0]}
    return out


# --------------------------------------------------- FR8  impact analysis
def impact(kind, key):
    g = get_graph()
    t0 = time.perf_counter()
    ids = g.databases_on_node(int(key)) if kind == "node" else g.databases_on_site(str(key))
    clients = g.clients_for(ids)
    return {"kind": kind, "key": key, "backend": g.backend, "databases": len(ids),
            "clients": len(clients), "database_ids": ids[:200],
            "query_ms": round((time.perf_counter() - t0) * 1000, 1)}


# ----------------------------------------------------- FR7  reports
def sla_report(client_id):
    rows = db.all_("SELECT * FROM client_sla_report(%s)", (client_id,))
    if not rows:
        raise NotFound(f"client {client_id} not found")
    return rows[0]


def restore_sla(limit=25):
    return db.all_("SELECT m.client_id, m.restores, m.avg_restore_time::text AS avg_restore_time,"
                   " m.met_rto, round(100.0 * m.met_rto / m.restores, 1) AS pct_met "
                   "FROM mv_restore_sla_30d m ORDER BY m.restores DESC LIMIT %s", (limit,))


def refresh_reports():
    with db.connect() as conn:
        conn.autocommit = True
        with conn.cursor() as cur:
            cur.execute("REFRESH MATERIALIZED VIEW CONCURRENTLY mv_restore_sla_30d")


def tenant_databases(client_id, limit=50):
    """What a client-facing session sees: row-level security in action."""
    with db.tx(readonly=True) as cur:
        cur.execute("SET LOCAL ROLE tenant_app")
        cur.execute("SELECT set_config('app.client_id', %s, true)", (str(client_id),))
        cur.execute("SELECT database_id, engine, size_gb, rpo_min, rto_min "
                    "FROM protected_database ORDER BY database_id LIMIT %s", (limit,))
        dbs = cur.fetchall()
        cur.execute("SELECT count(*) AS n FROM backup_job")
        jobs = cur.fetchone()["n"]
        cur.execute("SELECT count(*) AS n FROM client")
        clients = cur.fetchone()["n"]
    return {"client_id": client_id, "visible_clients": clients, "visible_jobs": jobs,
            "databases": dbs}


# ------------------------------------------------------- telemetry
def ingest_telemetry(events):
    store = get_store()
    ev = [new_event(e.get("client_id"), e.get("database_id"), e["type"], e.get("event_time"),
                    e.get("received_time"), e.get("details"), e.get("event_id")) for e in events]
    ins, dup = store.insert_many(ev)
    return {"inserted": ins, "duplicates": dup, "backend": store.backend}


def audit_trail(limit=50):
    return db.all_("SELECT audit_id, changed_at, changed_by, action, object_type, object_id, "
                   "restore_id, old_status, new_status, details "
                   "FROM audit_log ORDER BY audit_id DESC LIMIT %s", (limit,))


# ----------------------------------------------------------- overview
def overview():
    counts = db.one(
        "SELECT (SELECT count(*) FROM client) AS clients,"
        " (SELECT count(*) FROM protected_database) AS databases,"
        " (SELECT count(*) FROM backup_job) AS jobs,"
        " (SELECT count(*) FROM snapshot) AS snapshots,"
        " (SELECT count(*) FROM snapshot WHERE verified) AS verified_snapshots,"
        " (SELECT count(*) FROM restore_request) AS restores,"
        " (SELECT count(*) FROM failover_event) AS failovers,"
        " (SELECT count(*) FROM replica) AS replicas")
    nodes = db.all_("SELECT node_id, site, status, free_slots, total_slots, used_bytes, capacity_bytes "
                    "FROM storage_node ORDER BY node_id")
    jobs = {r["status"]: r["n"] for r in db.all_(
        "SELECT status, count(*) AS n FROM backup_job "
        "WHERE scheduled_at > now() - interval '24 hours' GROUP BY status")}
    sites = db.all_("SELECT site, count(*) AS nodes, sum(used_bytes) AS used, sum(capacity_bytes) AS cap,"
                    " sum(free_slots) AS free_slots FROM storage_node GROUP BY site ORDER BY site")
    store = get_store()
    return {"counts": counts, "jobs_24h": jobs, "sites": sites, "nodes": nodes,
            "telemetry_backend": store.backend, "graph_backend": get_graph().backend}
