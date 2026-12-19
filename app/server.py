"""SafeNest REST API + dashboard.

    python -m app.server            # http://localhost:8080

Every route is a thin wrapper over app/services.py (the same code the tests use).
"""
import datetime as dt
import decimal
import json
import os
import uuid

import psycopg2
from flask import Flask, jsonify, render_template, request
from flask.json.provider import DefaultJSONProvider

from . import config, db, services
from .telemetry import get_store


class Provider(DefaultJSONProvider):
    @staticmethod
    def default(o):
        if isinstance(o, (dt.datetime, dt.date)):
            return o.isoformat()
        if isinstance(o, dt.timedelta):
            return str(o)
        if isinstance(o, decimal.Decimal):
            return float(o)
        if isinstance(o, uuid.UUID):
            return str(o)
        if isinstance(o, (bytes, memoryview)):
            return bytes(o).hex()
        return DefaultJSONProvider.default(o)


app = Flask(__name__)
app.json = Provider(app)
app.json.sort_keys = False


@app.errorhandler(services.SafeNestError)
def _safenest_error(e):
    return jsonify(error=str(e), type=e.__class__.__name__), e.http


@app.errorhandler(psycopg2.Error)
def _pg_error(e):
    msg = getattr(getattr(e, "diag", None), "message_primary", None) or str(e).splitlines()[0]
    code = 503 if isinstance(e, (psycopg2.OperationalError, psycopg2.InterfaceError)) else 400
    return jsonify(error=msg, type=e.__class__.__name__, sqlstate=e.pgcode), code


def body():
    return request.get_json(silent=True) or {}


def need(d, *keys):
    miss = [k for k in keys if d.get(k) in (None, "")]
    if miss:
        raise services.SafeNestError(f"missing field(s): {', '.join(miss)}")


def ts(v):
    return dt.datetime.fromisoformat(v.replace("Z", "+00:00")) if isinstance(v, str) else v


# ------------------------------------------------------------------ pages
@app.get("/")
def index():
    return render_template("index.html")


@app.get("/api/health")
def health():
    out = {"time": dt.datetime.now(dt.timezone.utc), "group_number": config.GROUP_NUMBER}
    try:
        r = db.one("SELECT pg_is_in_recovery() AS replica, current_setting('server_version') AS v, "
                   "inet_server_addr()::text AS addr")
        out["postgres"] = {"ok": True, "read_only_replica": r["replica"], "version": r["v"],
                           "server": r["addr"]}
    except Exception as e:                                         # noqa: BLE001
        out["postgres"] = {"ok": False, "error": str(e).splitlines()[0]}
    out["telemetry_backend"] = get_store().backend
    out["graph_backend"] = services.get_graph().backend
    return jsonify(out)


@app.get("/api/overview")
def overview():
    return jsonify(services.overview())


@app.get("/api/cluster")
def cluster():
    return jsonify(services.cluster_status())


# ------------------------------------------------------------- FR1 jobs
@app.post("/api/jobs")
def post_job():
    d = body()
    need(d, "database_id")
    r = services.register_job(int(d["database_id"]), d.get("job_type", "incremental"),
                              d.get("request_key"), ts(d.get("scheduled_at")), actor=d.get("actor"))
    return jsonify(r), 201 if r["created"] else 200


@app.post("/api/jobs/start")
def start_job():
    d = body()
    need(d, "job_id", "scheduled_at")
    return jsonify(started=services.start_job(int(d["job_id"]), ts(d["scheduled_at"])))


@app.post("/api/jobs/schedule-window")
def schedule_window():
    d = body()
    return jsonify(services.schedule_window(int(d.get("count", 1000)), int(d.get("window_seconds", 7200)),
                                            int(d.get("batch_size", 250))))


# ------------------------------------------------- FR2/FR4 snapshots
@app.post("/api/snapshots")
def post_snapshot():
    d = body()
    need(d, "job_id", "scheduled_at", "node_id", "size_bytes", "checksum")
    r = services.ingest_snapshot(int(d["job_id"]), ts(d["scheduled_at"]), int(d["node_id"]),
                                 int(d["size_bytes"]), d["checksum"], d.get("computed_checksum"),
                                 d.get("retention_days"), d.get("locator"), actor=d.get("actor"))
    return jsonify(r), 201 if r["snapshot_id"] else 422


@app.post("/api/snapshots/<int:sid>/verify")
def verify_snapshot(sid):
    d = body()
    need(d, "checksum")
    ok = services.verify_snapshot(sid, d["checksum"], actor=d.get("actor"))
    return jsonify(snapshot_id=sid, verified=ok), 200 if ok else 409


@app.get("/api/snapshots/<int:sid>")
def get_snapshot(sid):
    rows = db.all_("SELECT s.*, n.site, j.job_type, j.database_id FROM snapshot s "
                   "JOIN storage_node n USING (node_id) "
                   "JOIN backup_job j ON j.job_id = s.job_id AND j.scheduled_at = s.scheduled_at "
                   "WHERE s.snapshot_id = %s", (sid,))
    if not rows:
        raise services.NotFound(f"snapshot {sid} not found")
    return jsonify(rows[0])


@app.get("/api/snapshots/sample")
def sample_snapshots():
    """A handful of restorable snapshots - handy for trying the restore form."""
    return jsonify(db.all_("SELECT s.snapshot_id, s.node_id, n.site, s.size_bytes, s.expires_at "
                           "FROM snapshot s JOIN storage_node n USING (node_id) "
                           "WHERE s.verified AND s.expires_at > now() AND n.free_slots > 0 "
                           "ORDER BY random() LIMIT 8"))


# ---------------------------------------------------------- FR3 restores
@app.post("/api/restores")
def post_restore():
    d = body()
    need(d, "snapshot_id")
    return jsonify(services.reserve_restore(int(d["snapshot_id"]), d.get("node_id"),
                                            actor=d.get("actor"))), 201


@app.post("/api/restores/<int:rid>/start")
def restore_start(rid):
    return jsonify(started=services.start_restore(rid))


@app.post("/api/restores/<int:rid>/finish")
def restore_finish(rid):
    d = body()
    return jsonify(released=services.finish_restore(rid, d.get("outcome", "done"),
                                                    actor=d.get("actor")))


@app.get("/api/restores/pending")
def restores_pending():
    return jsonify(services.pending_restores())


# ---------------------------------------------------------- FR6 retention
@app.post("/api/retention/purge")
def purge():
    return jsonify(services.purge_expired(int(body().get("batch", 10000))))


@app.post("/api/purge-requests")
def purge_request():
    d = body()
    need(d, "snapshot_id", "requested_by", "reason")
    return jsonify(services.request_manual_purge(int(d["snapshot_id"]), d["requested_by"],
                                                 d["reason"])), 201


@app.post("/api/purge-requests/<int:rid>/approve")
def purge_approve(rid):
    d = body()
    need(d, "approver")
    return jsonify(services.approve_manual_purge(rid, d["approver"]))


# ------------------------------------------------------------ FR5 PITR/failover
@app.post("/api/pitr")
def pitr():
    d = body()
    need(d, "database_id", "target_time")
    p = services.plan_pitr(int(d["database_id"]), ts(d["target_time"]), d.get("target_site", "KHI"),
                           d.get("requested_by", "operator"))
    return jsonify(p), 201


@app.get("/api/restore-point")
def restore_point():
    need(request.args, "database_id", "target_time")
    return jsonify(services.restore_point(int(request.args["database_id"]), ts(request.args["target_time"])))


@app.post("/api/failover")
def failover():
    d = body()
    return jsonify(services.trigger_switchover(d.get("to_site", "KHI"), d.get("requested_by", "operator")))


@app.get("/api/failovers")
def failovers():
    return jsonify(db.all_("SELECT * FROM failover_event ORDER BY failover_id DESC LIMIT 25"))


# ---------------------------------------------------------- FR8 impact
@app.get("/api/impact/node/<int:node_id>")
def impact_node(node_id):
    return jsonify(services.impact("node", node_id))


@app.get("/api/impact/site/<site>")
def impact_site(site):
    if site not in config.SITES:
        raise services.SafeNestError("site must be LHR, KHI or CLD")
    return jsonify(services.impact("site", site))


# ----------------------------------------------------------- FR7 reports
@app.get("/api/reports/sla/<int:client_id>")
def report_sla(client_id):
    return jsonify(services.sla_report(client_id))


@app.get("/api/reports/restore-sla")
def report_restore_sla():
    return jsonify(services.restore_sla(int(request.args.get("limit", 25))))


@app.post("/api/reports/refresh")
def report_refresh():
    services.refresh_reports()
    return jsonify(refreshed=True)


@app.get("/api/tenant/<int:client_id>/databases")
def tenant(client_id):
    return jsonify(services.tenant_databases(client_id))


# ------------------------------------------------------------ telemetry/audit
@app.post("/api/telemetry")
def post_telemetry():
    d = body()
    events = d.get("events") or [d]
    for e in events:
        need(e, "type")
    return jsonify(services.ingest_telemetry(events)), 202


@app.get("/api/telemetry/stats")
def telemetry_stats():
    return jsonify(get_store().stats())


@app.get("/api/telemetry/recent")
def telemetry_recent():
    cid = request.args.get("client_id")
    return jsonify(get_store().recent(int(cid) if cid else None, int(request.args.get("limit", 20))))


@app.get("/api/audit")
def audit():
    return jsonify(services.audit_trail(int(request.args.get("limit", 50))))


def prepare():
    """Make sure next months' partitions exist (a scheduler would do this nightly)."""
    try:
        with db.tx() as cur:
            for m in range(0, 4):
                cur.execute("SELECT ensure_job_partition(now() + make_interval(months => %s))", (m,))
    except Exception as e:                                         # noqa: BLE001
        print(f"[startup] could not pre-create partitions: {str(e).splitlines()[0]}")


if __name__ == "__main__":
    prepare()
    app.run(host="0.0.0.0", port=int(os.getenv("PORT", "8080")), threaded=True)
