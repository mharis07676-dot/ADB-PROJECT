"""End-to-end scenario of report section 7.1 on the three-site lab.

    . scripts/env-ha.sh && python -m scripts.e2e_scenario        (docker compose -f docker-compose.ha.yml up -d)

1 PostgreSQL  job created, then marked success        4 PostgreSQL  CALL sp_reserve_restore takes a slot
2 MongoDB     agent upload events ingested            5 PostgreSQL  restore done, slot released, audit written
3 PostgreSQL  CALL sp_register_snapshot (+quota/bill) 6 Karachi/Cloud rows visible according to the residency rule
                                                      7 PostgreSQL  v_client_sla shows the restore
Everything printed is read back from the databases after the step ran.
"""
import time
import uuid

import psycopg2
import psycopg2.extras

from app import config, db, services

SITE = {"LHR": "postgresql://safenest:safenest@localhost:5433/safenest?sslmode=require",
        "KHI": "postgresql://safenest:safenest@localhost:5434/safenest?sslmode=require",
        "CLD": config.SITE_DSNS.get("CLD") or "postgresql://safenest:safenest@localhost:5435/safenest"}


def q(sql, *a, dsn=None):
    with (psycopg2.connect(dsn) if dsn else db.connect()) as c, c.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
        cur.execute(sql, a)
        return cur.fetchall() if cur.description else []


def make_client(restricted):
    tag = uuid.uuid4().hex[:8]
    with db.tx() as cur:
        cur.execute("INSERT INTO client (name, contact_email, region, plan, sla, residency_restricted) "
                    "VALUES (%s, %s, 'PB', 'standard', 'gold', %s) RETURNING client_id",
                    (f"E2E-{'restricted' if restricted else 'open'}-{tag}", f"e2e-{tag}@test.example", restricted))
        cid = cur.fetchone()["client_id"]
        cur.execute("INSERT INTO quota_billing (client_id, quota_bytes, restricted) VALUES (%s, 50000000000, %s)", (cid, restricted))
        cur.execute("INSERT INTO protected_database (client_id, engine, size_gb, rpo_min, rto_min, restricted) "
                    "VALUES (%s, 'postgresql', 20, 5, 15, %s) RETURNING database_id", (cid, restricted))
        return cid, cur.fetchone()["database_id"]


def main():
    cid, dbid = make_client(False)
    rcid, rdbid = make_client(True)
    node = q("SELECT node_id FROM storage_node WHERE site = 'LHR' AND free_slots = total_slots ORDER BY node_id LIMIT 1")[0]["node_id"]
    print(f"client {cid} (unrestricted, database {dbid}) and client {rcid} (restricted, database {rdbid}); node {node}")

    print("\n[1] PostgreSQL: job created, then marked success")
    j = services.register_job(dbid, "full")
    services.start_job(j["job_id"], j["scheduled_at"])
    services.finish_job(j["job_id"], j["scheduled_at"], "success")
    row = q("SELECT job_id, status, restricted FROM backup_job WHERE job_id = %s", j["job_id"])[0]
    print(f"    job_id {row['job_id']}, status {row['status']}, restricted={row['restricted']}")

    print("\n[2] MongoDB: agent upload events ingested")
    eids = []
    for i in range(4):
        r = services.ingest_telemetry([{"client_id": cid, "database_id": dbid, "type": "log_segment_received",
                                        "details": {"job_id": j["job_id"], "part": i + 1}}])
        eids.append(r)
    print(f"    4 events ingested into {r['backend']} (duplicates rejected: {sum(x['duplicates'] for x in eids)})")

    print("\n[3] PostgreSQL: CALL sp_register_snapshot")
    before = q("SELECT used_bytes, amount_due FROM quota_billing WHERE client_id = %s", cid)[0]
    sid = q("SELECT nextval(pg_get_serial_sequence('snapshot','snapshot_id')) AS i")[0]["i"]
    with db.tx() as cur:
        cur.execute("CALL sp_register_snapshot(%s, %s, %s, %s, %s, %s)",
                    (sid, j["job_id"], j["scheduled_at"], node, "e" * 64, 5_000_000_000))
    after = q("SELECT used_bytes, amount_due FROM quota_billing WHERE client_id = %s", cid)[0]
    print(f"    snapshot_id {sid}; used_bytes +{after['used_bytes'] - before['used_bytes']:,}; "
          f"amount_due +{after['amount_due'] - before['amount_due']}")

    print("\n[4] PostgreSQL: CALL sp_reserve_restore")
    free0 = q("SELECT free_slots FROM storage_node WHERE node_id = %s", node)[0]["free_slots"]
    with db.tx() as cur:
        cur.execute("CALL sp_reserve_restore(%s)", (sid,))
    rid = q("SELECT max(restore_id) AS r FROM restore_request WHERE snapshot_id = %s", sid)[0]["r"]
    free1 = q("SELECT free_slots FROM storage_node WHERE node_id = %s", node)[0]["free_slots"]
    print(f"    restore_id {rid}; node {node} free_slots {free0} -> {free1}")

    print("\n[5] PostgreSQL: restore done, slot released, audit written (one transaction)")
    time.sleep(1)
    with db.tx() as cur:
        cur.execute("UPDATE restore_request SET requested_at = now() - interval '4 minutes' WHERE restore_id = %s", (rid,))
        cur.execute("SELECT release_restore_slot(%s, 'done')", (rid,))
    st = q("SELECT status, finished_at IS NOT NULL AS has_finish FROM restore_request WHERE restore_id = %s", rid)[0]
    free2 = q("SELECT free_slots FROM storage_node WHERE node_id = %s", node)[0]["free_slots"]
    audit = q("SELECT old_status, new_status FROM audit_log WHERE restore_id = %s ORDER BY audit_id", rid)
    print(f"    restore {rid} = {st['status']} (finished_at set: {st['has_finish']}); free_slots {free1} -> {free2}; "
          f"{len(audit)} audit_log rows: {[(a['old_status'], a['new_status']) for a in audit]}")

    print("\n[6] Karachi / Cloud: rows visible according to the residency rule")
    # a restricted client's own snapshot (on a Lahore node) for comparison
    rj = services.register_job(rdbid, "full")
    services.ingest_snapshot(rj["job_id"], rj["scheduled_at"], node, 1000, "f" * 64)
    time.sleep(4)                                           # asynchronous cloud copy
    for label, c_id in (("unrestricted", cid), ("restricted  ", rcid)):
        out = {}
        for s, dsn in SITE.items():
            try:
                out[s] = q("SELECT count(*) AS client FROM client WHERE client_id = %s", c_id, dsn=dsn)[0]["client"]
            except psycopg2.Error as e:
                out[s] = f"n/a ({e.__class__.__name__})"
        print(f"    {label} client {c_id}: client row on LHR={out['LHR']} KHI={out['KHI']} CLD={out['CLD']}")
    for label, jid in (("unrestricted", j["job_id"]), ("restricted  ", rj["job_id"])):
        out = {s: q("SELECT count(*) AS n FROM backup_job WHERE job_id = %s", jid, dsn=dsn)[0]["n"] for s, dsn in SITE.items()}
        print(f"    {label} job {jid}: LHR={out['LHR']} KHI={out['KHI']} CLD={out['CLD']}")

    print("\n[7] PostgreSQL: v_client_sla shows the restore")
    v = q("SELECT restores, avg_duration::text AS avg_duration, met_rto, missed_rto FROM v_client_sla WHERE client_id = %s", cid)[0]
    print(f"    restores={v['restores']}, met_rto={'true' if v['met_rto'] == 1 else 'false'}, average duration {v['avg_duration']}")


if __name__ == "__main__":
    main()
