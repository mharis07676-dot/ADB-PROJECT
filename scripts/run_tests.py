"""Testing plan (section 13) - runs every test and records the measured result.

    python -m scripts.run_tests                 # everything that can run on this setup
    python -m scripts.run_tests --quick         # smaller peak-load test
    python -m scripts.run_tests --only 1,2,5    # selected tests (numbers from the table below)
    python -m scripts.run_tests --skip-ha       # no Docker/Patroni manipulation

 #  Test                              Expected result
 1  Two sessions reserve the last slot  Only one succeeds
 2  Retry the same backup request       No duplicate job
 3  Stop the Lahore primary             Karachi promoted in under 5 minutes   (HA stack)
 4  Isolate one site                    No split-brain                        (HA stack)
 5  Corrupt a backup file               Checksum fails; not restorable
 6  20,000 job peak with 300 restores   Jobs start in window; restores served
 7  Point-in-time restore               Data matches chosen time
 8  Restricted client replication       No rows or copies in cloud            (cloud cross-check needs HA stack)

Results are written to TEST_RESULTS.md. Tests 3 and 4 need the three-site stack
(docker compose up) and are reported as SKIPPED otherwise - never as passed.
"""
import argparse
import datetime as dt
import hashlib
import json
import os
import subprocess
import tempfile
import threading
import time
import traceback
import urllib.request
import uuid
from concurrent.futures import ThreadPoolExecutor

import psycopg2

from app import backup_sim as sim
from app import config, db, services

PASS, FAIL, SKIP = "PASS", "FAIL", "SKIPPED"
RESULTS = []


# ---------------------------------------------------------------- fixtures
def new_client(restricted=False, quota=20 * 10 ** 9, plan="standard"):
    with db.tx() as cur:
        tag = uuid.uuid4().hex[:8]
        cur.execute("INSERT INTO client (name, contact_email, plan, sla, region, residency_restricted) "
                    "VALUES (%s, %s, %s, 'gold', %s, %s) RETURNING client_id",
                    (f"ZZ-TEST-{tag}", f"zz-{tag}@test.example", plan, "PB", restricted))
        cid = cur.fetchone()["client_id"]
        cur.execute("INSERT INTO quota_billing (client_id, quota_bytes, restricted) VALUES (%s, %s, %s)",
                    (cid, quota, restricted))
    return cid


def new_database(client_id):
    return db.one("INSERT INTO protected_database (client_id, engine, size_gb, rpo_min, rto_min, restricted)"
                  " SELECT client_id, 'postgresql', 1, 5, 15, residency_restricted FROM client "
                  "WHERE client_id = %s RETURNING database_id", (client_id,))["database_id"]


def node_in(sites, exclude_active=True):
    q = ("SELECT node_id FROM storage_node n WHERE n.status = 'online' AND n.site = ANY(%s) "
         + ("AND NOT EXISTS (SELECT 1 FROM restore_request r WHERE r.node_id = n.node_id "
            "AND r.status IN ('queued','running')) " if exclude_active else "")
         + "ORDER BY node_id LIMIT 1")
    sites = [sites] if isinstance(sites, str) else list(sites)
    return db.one(q, (sites,))["node_id"]


def register(database_id, jtype, when, node_id, size, checksum, locator=None, retention_days=None,
             computed=None):
    job = services.register_job(database_id, jtype, scheduled_at=when)
    res = services.ingest_snapshot(job["job_id"], job["scheduled_at"], node_id, size, checksum,
                                   computed_checksum=computed, locator=locator,
                                   retention_days=retention_days)
    return job, res


def fake_sha(s):
    return hashlib.sha256(str(s).encode()).hexdigest()


# ------------------------------------------------------------------- tests
def t1_last_slot():
    row = db.one("SELECT s.snapshot_id, s.node_id, n.free_slots, n.total_slots FROM snapshot s "
                 "JOIN storage_node n USING (node_id) WHERE s.verified AND s.expires_at > now() "
                 "AND n.status = 'online' AND NOT EXISTS (SELECT 1 FROM restore_request r WHERE "
                 "r.node_id = n.node_id AND r.status IN ('queued','running')) LIMIT 1")
    node, snap, orig = row["node_id"], row["snapshot_id"], (row["free_slots"], row["total_slots"])
    rounds, racers, bad = 25, 8, []
    try:
        for rnd in range(rounds):
            db.one("WITH u AS (UPDATE storage_node SET free_slots = 1 WHERE node_id = %s RETURNING 1)"
                   " SELECT count(*) FROM u", (node,))
            barrier = threading.Barrier(racers)

            def racer(_):
                barrier.wait()
                try:
                    return services.reserve_restore(snap)["restore_id"]
                except services.SlotUnavailable:
                    return None

            with ThreadPoolExecutor(racers) as ex:
                out = list(ex.map(racer, range(racers)))
            winners = [x for x in out if x]
            free = db.one("SELECT free_slots FROM storage_node WHERE node_id = %s", (node,))["free_slots"]
            if len(winners) != 1 or free != 0:
                bad.append((rnd, len(winners), free))
            for w in winners:
                services.finish_restore(w, "failed")
    finally:
        db.one("WITH u AS (UPDATE storage_node SET total_slots = %s, free_slots = %s WHERE node_id = %s"
               " RETURNING 1) SELECT count(*) FROM u", (orig[1], orig[0], node))
    ok = not bad
    return (PASS if ok else FAIL,
            f"{rounds} rounds x {racers} simultaneous sessions on a node with 1 free slot: exactly one "
            f"winner and free_slots=0 in {rounds - len(bad)}/{rounds} rounds"
            + (f"; violations: {bad[:3]}" if bad else ""))


def t2_retry():
    cid = new_client()
    dbid = new_database(cid)
    key, when = str(uuid.uuid4()), dt.datetime.now(dt.timezone.utc)
    first = services.register_job(dbid, "full", key, when)
    second = services.register_job(dbid, "full", key, when)

    def attempt(_):
        return services.register_job(dbid, "full", key, when)
    with ThreadPoolExecutor(20) as ex:
        burst = list(ex.map(attempt, range(40)))
    n = db.one("SELECT count(*) AS n FROM backup_job WHERE database_id = %s AND request_key = %s",
               (dbid, key))["n"]
    created = sum(1 for r in [first, second] + burst if r["created"])
    same_id = all(r["job_id"] == first["job_id"] for r in [second] + burst)
    ok = n == 1 and created == 1 and same_id
    return (PASS if ok else FAIL,
            f"42 submissions of one request (2 sequential + 40 concurrent): {n} job row, "
            f"{created} reported created, all returned job_id {first['job_id']}: {same_id}")


def t5_corrupt():
    cid = new_client()
    dbid = new_database(cid)
    node = node_in("LHR")
    with tempfile.TemporaryDirectory() as d:
        vault = sim.Vault(d)
        s = sim.SimDatabase(5)
        s.write(0, 1000, 60)
        path, sha = vault.full("full.bak", s, 1000)
        job, res = register(dbid, "full", sim.at(1000), node, os.path.getsize(path), sha, path)
        sid = res["snapshot_id"]
        pre = services.reserve_restore(sid)                         # healthy copy is restorable
        services.finish_restore(pre["restore_id"], "failed")
        sim.Vault.corrupt(path)
        recomputed = vault.checksum(path)
        still_ok = services.verify_snapshot(sid, recomputed)
        verified = db.one("SELECT verified FROM snapshot WHERE snapshot_id = %s", (sid,))["verified"]
        try:
            services.reserve_restore(sid)
            offered = True
        except services.NotRestorable:
            offered = False
        audit = db.one("SELECT count(*) AS n FROM audit_log WHERE action = 'checksum_failed' "
                       "AND object_id = %s", (str(sid),))["n"]
        # and a corrupted upload is never registered at all
        job2 = services.register_job(dbid, "incremental", scheduled_at=sim.at(1100))
        up = services.ingest_snapshot(job2["job_id"], job2["scheduled_at"], node, 100, sha,
                                      computed_checksum=recomputed)
        try:
            vault.read_verified(path, sha)
            read_blocked = False
        except sim.ChecksumError:
            read_blocked = True
    ok = (not still_ok and not verified and not offered and audit == 1
          and up["snapshot_id"] is None and up["status"] == "checksum_failed" and read_blocked)
    return (PASS if ok else FAIL,
            f"flipped 1 byte: checksum re-check={still_ok}, verified flag={verified}, restore offered="
            f"{offered}, audit event(s)={audit}; corrupted upload rejected (job status "
            f"'{up['status']}'); vault refuses to read it={read_blocked}")


def t6_peak(quick):
    from scripts import peak_load
    jobs, restores = (2000, 100) if quick else (20000, 300)
    r = peak_load.run_peak(jobs=jobs, restores=restores, progress=lambda m: None)
    rw, sl = r["restore_wait_for_slot"], r["snapshot_latency"]
    txt = (f"{r['jobs_started']}/{r['jobs_created']} jobs started in {r['wall_seconds']}s "
           f"({r['jobs_per_second']} jobs/s; window = 7200s) while {r['restores_served']}/"
           f"{r['restores_requested']} urgent restores were served on {r['params']['hot_nodes']} hot nodes "
           f"x {r['params']['slots_per_hot_node']} slots; slot wait p50/p95 = {rw['p50_s']}/{rw['p95_s']}s, "
           f"snapshot registration p50/p95 = {sl['p50_s']}/{sl['p95_s']}s; ingest errors "
           f"{r['ingest_errors']}; node/quota inconsistencies "
           f"{r['consistency']['nodes_inconsistent']}/{r['consistency']['clients_inconsistent']}; "
           f"all slots returned: {r['slots_all_returned']}")
    return (PASS if r["pass"] else FAIL), txt


def t7_pitr():
    cid = new_client()
    dbid = new_database(cid)
    node = node_in("LHR")
    s = sim.SimDatabase(7)
    s.write(0, 3000, 400)
    with tempfile.TemporaryDirectory() as d:
        vault = sim.Vault(d)
        arts = {}

        def put(kind, t, path_sha):
            path, sha = path_sha
            register(dbid, kind, sim.at(t), node, os.path.getsize(path), sha, path)
            arts[(kind, t)] = path
        put("full", 1000, vault.full("f1000", s, 1000))
        put("incremental", 2000, vault.incremental("i2000", s, 1000, 2000))
        for t in range(1100, 3100, 100):
            put("log", t, vault.log(f"l{t}", s, t - 100, t))
        checks, bad = 0, []
        for target in (1000, 1337, 1999, 2000, 2550, 2999):
            plan = services.restore_point(dbid, sim.at(target))
            got = sim.restore(vault, plan["chain"], target)
            checks += 1
            if not plan["restorable"] or got != s.state_at(target):
                bad.append(target)
        before = services.restore_point(dbid, sim.at(500))           # earlier than any full backup
        # break one link: the chain must stop being restorable and restore must refuse it
        victim = arts[("log", 2600)]
        sim.Vault.corrupt(victim)
        plan = services.restore_point(dbid, sim.at(2550))
        chain_ok_before = plan["restorable"]
        sid = next(c["snapshot_id"] for c in plan["chain"] if c["locator"] == victim)
        services.verify_snapshot(sid, vault.checksum(victim))
        after = services.restore_point(dbid, sim.at(2550))
        try:
            sim.restore(vault, plan["chain"], 2550)
            refused = False
        except sim.ChecksumError:
            refused = True
        pitr = None
        ok_plan = services.plan_pitr(dbid, sim.at(1500), target_site="KHI", requested_by="test")
        pitr = ok_plan["failover_id"]
        services.finish_restore(ok_plan["restore_id"], "done")
        ev = db.one("SELECT kind, from_site, to_site, status FROM failover_event WHERE failover_id = %s",
                    (pitr,))
    ok = (not bad and not before["restorable"] and chain_ok_before and not after["restorable"]
          and refused and ev["kind"] == "pitr")
    return (PASS if ok else FAIL,
            f"restored {checks} target times (incl. mid-incremental and mid-log) from full+incremental+log "
            f"chains: state identical to ground truth for {checks - len(bad)}/{checks}"
            f"{' (wrong: ' + str(bad) + ')' if bad else ''}; target before first backup -> not restorable: "
            f"{not before['restorable']}; corrupted log link -> chain not restorable: "
            f"{not after['restorable']}, restore refused: {refused}; PITR event recorded "
            f"({ev['kind']} {ev['from_site']}->{ev['to_site']})")


def t8_restricted():
    notes = []
    cid_r, cid_n = new_client(restricted=True), new_client(restricted=False)
    db_r, db_n = new_database(cid_r), new_database(cid_n)
    cloud_node, lah_node = node_in("CLD", False), node_in("LHR")
    # the catalog itself must refuse to place a restricted client's backup in the cloud
    _, blocked = register(db_r, "full", dt.datetime.now(dt.timezone.utc), cloud_node, 1000, fake_sha(1))
    _, allowed = register(db_n, "full", dt.datetime.now(dt.timezone.utc), cloud_node, 1000, fake_sha(2))
    _, local = register(db_r, "full", dt.datetime.now(dt.timezone.utc), lah_node, 1000, fake_sha(3))
    stored_in_c = db.one("SELECT count(*) AS n FROM snapshot s JOIN storage_node n USING (node_id) "
                         "WHERE s.restricted AND n.site = 'CLD'")["n"]
    local_ok = (blocked["snapshot_id"] is None and blocked["status"] == "residency_blocked"
                and allowed["snapshot_id"] and local["snapshot_id"] and stored_in_c == 0)
    notes.append(f"catalog: restricted->cloud node blocked ({blocked['status']}), permitted->cloud allowed, "
                 f"restricted snapshots on site-C nodes = {stored_in_c}")
    if not config.SITE_DSNS.get("CLD"):
        return (PASS if local_ok else FAIL), "; ".join(notes) + \
            "; CLOUD REPLICA NOT CHECKED (no SITE_C_DSN: start the three-site stack to verify replication)"

    # ---- cloud cross-check over logical replication
    def cloud(sql, params=None):
        with db.connect(config.SITE_DSNS["CLD"]) as c, c.cursor() as cur:
            cur.execute(sql, params)
            return cur.fetchall()

    def wait(pred, timeout=60):
        t0 = time.time()
        while time.time() - t0 < timeout:
            try:
                if pred():
                    return True
            except psycopg2.Error:
                pass
            time.sleep(1)
        return False
    # the report publishes only these four (+ storage_node); protected_database, quota_billing and
    # audit_log are not in the publication at all - they must simply not exist as rows in the cloud
    tables = {"client": "residency_restricted", "backup_job": "restricted", "snapshot": "restricted",
              "restore_request": "restricted"}
    synced = wait(lambda: cloud("SELECT count(*) FROM client WHERE client_id = %s", (cid_n,))[0][0] == 1)
    leaks = {t: cloud(f"SELECT count(*) FROM {t} WHERE {col}")[0][0] for t, col in tables.items()}
    for t in ("protected_database", "quota_billing"):
        leaks[t] = cloud(f"SELECT count(*) FROM {t}")[0][0]            # never replicated: must be empty
    no_restricted_client = cloud("SELECT count(*) FROM client WHERE client_id = %s", (cid_r,))[0][0] == 0
    no_restricted_snap = cloud("SELECT count(*) FROM snapshot WHERE snapshot_id = %s",
                               (local["snapshot_id"],))[0][0] == 0
    permitted_snap = wait(lambda: cloud("SELECT count(*) FROM snapshot WHERE snapshot_id = %s",
                                        (allowed["snapshot_id"],))[0][0] == 1)
    # flip a permitted client to restricted: its rows must disappear from the cloud
    with db.tx() as cur:
        cur.execute("UPDATE client SET residency_restricted = TRUE WHERE client_id = %s", (cid_n,))
    removed = wait(lambda: cloud("SELECT (SELECT count(*) FROM client WHERE client_id = %s) + "
                                 "(SELECT count(*) FROM snapshot WHERE snapshot_id = %s)",
                                 (cid_n, allowed["snapshot_id"]))[0][0] == 0)
    total_leak = sum(leaks.values())
    # leave the catalog as found: the temporary client is permitted again
    with db.tx() as cur:
        cur.execute("UPDATE client SET residency_restricted = FALSE WHERE client_id = %s", (cid_n,))
    notes.append(f"cloud replica: permitted client replicated={synced}, restricted rows in cloud tables="
                 f"{total_leak}, restricted client present={not no_restricted_client}, restricted snapshot "
                 f"present={not no_restricted_snap}, permitted snapshot replicated={permitted_snap}, rows "
                 f"removed from cloud after the client became restricted={removed}")
    ok = local_ok and synced and total_leak == 0 and no_restricted_client and no_restricted_snap \
        and permitted_snap and removed
    return (PASS if ok else FAIL), "; ".join(notes)


# ------------------------------------------------ HA tests (need Docker + Patroni)
def _http(url, timeout=2):
    try:
        with urllib.request.urlopen(url, timeout=timeout) as r:
            return r.status
    except urllib.error.HTTPError as e:
        return e.code
    except Exception:
        return None


def _docker(*args, check=True):
    return subprocess.run(["docker", *args], capture_output=True, text=True, check=check)


def ha_available():
    a, b = config.PATRONI_URLS.get("LHR"), config.PATRONI_URLS.get("KHI")
    if not (a and b):
        return False
    return _http(a + "/patroni") is not None or _http(b + "/patroni") is not None


def leader():
    """('LHR'|'KHI'|None) according to Patroni's REST API (200 on /primary = leader)."""
    for site in ("LHR", "KHI"):
        if _http(config.PATRONI_URLS[site] + "/primary") == 200:
            return site
    return None


def wait_healthy(timeout=240):
    """Leader elected and the other node streaming synchronously."""
    t0 = time.time()
    while time.time() - t0 < timeout:
        L = leader()
        if L and _patroni_has_sync_standby(L):
            try:
                with db.connect() as c, c.cursor() as cur:
                    cur.execute("SELECT count(*) FROM pg_stat_replication WHERE sync_state = 'sync'")
                    if cur.fetchone()[0] >= 1:
                        return L
            except psycopg2.Error:
                pass
        time.sleep(2)
    return None


def _patroni_has_sync_standby(site):
    """Patroni itself (not only PostgreSQL) must see a streaming synchronous standby: only then
    is that standby an eligible failover candidate in strict synchronous mode."""
    try:
        with urllib.request.urlopen(config.PATRONI_URLS[site] + "/cluster", timeout=3) as r:
            members = json.load(r).get("members", [])
    except Exception:
        return False
    return any(m.get("role") in ("sync_standby", "replica") and m.get("state") == "streaming"
               and (m.get("lag") or 0) == 0 for m in members)


class Writer(threading.Thread):
    """Continuously commits rows through HAProxy; remembers which commits were acknowledged."""

    def __init__(self):
        super().__init__(daemon=True)
        self.acked, self.errors, self.stop = [], 0, False
        self.run_id = uuid.uuid4().hex[:8]

    def run(self):
        i, conn = 0, None
        while not self.stop:
            try:
                if conn is None or conn.closed:
                    conn = db.connect()
                    conn.autocommit = True
                i += 1
                with conn.cursor() as cur:
                    cur.execute("INSERT INTO ha_probe (run_id, seq) VALUES (%s, %s)", (self.run_id, i))
                self.acked.append(i)                              # commit acknowledged to us
            except psycopg2.Error:
                self.errors += 1
                conn = None
                time.sleep(0.2)
            time.sleep(0.02)


def t3_stop_primary():
    start = wait_healthy()
    if not start:
        return FAIL, "cluster not healthy (no leader with a synchronous standby) before the test"
    with db.connect() as c, c.cursor() as cur:
        cur.execute("CREATE TABLE IF NOT EXISTS ha_probe (id bigserial PRIMARY KEY, run_id text, seq int,"
                    " ts timestamptz DEFAULT now())")
        c.commit()
    names = {"LHR": "safenest-pg-lahore", "KHI": "safenest-pg-karachi"}
    victim, survivor = start, "KHI" if start == "LHR" else "LHR"
    w = Writer()
    w.start()
    time.sleep(3)
    pre = len(w.acked)
    t0 = time.time()
    _docker("kill", names[victim])                                    # crash, no clean shutdown
    promoted_at, first_write, blocked_alone = None, None, None
    while time.time() - t0 < 120 and promoted_at is None:
        if _http(config.PATRONI_URLS[survivor] + "/primary") == 200:
            promoted_at = time.time() - t0
        time.sleep(0.5)
    if promoted_at is not None:
        # CP design: the lone new primary must NOT acknowledge commits (its synchronous standby is gone).
        time.sleep(4)
        n0 = len(w.acked)
        time.sleep(3)
        blocked_alone = len(w.acked) == n0
    # bring the crashed site back; it rejoins as the synchronous standby and releases the blocked commits
    _docker("start", names[victim])
    t1 = time.time()
    n0 = len(w.acked)
    while time.time() - t1 < 240:
        if len(w.acked) > n0:
            first_write = time.time() - t0
            break
        time.sleep(0.5)
    w.stop = True
    w.join(timeout=30)
    time.sleep(1)
    with db.connect() as c, c.cursor() as cur:
        cur.execute("SELECT pg_is_in_recovery()")
        in_rec = cur.fetchone()[0]
        cur.execute("SELECT seq FROM ha_probe WHERE run_id = %s", (w.run_id,))
        present = {r[0] for r in cur.fetchall()}
    lost = [x for x in w.acked if x not in present]
    rejoined = wait_healthy(240)
    ok = (promoted_at is not None and promoted_at < 120 and first_write is not None and not in_rec
          and not lost and rejoined == survivor and blocked_alone is True)
    return (PASS if ok else FAIL,
            f"killed {names[victim]} (site {victim}); {survivor} became primary after "
            f"{promoted_at:.1f}s, commits blocked while the new primary had no "
            f"synchronous standby (CP): {blocked_alone}; writes through HAProxy resumed {first_write if first_write is None else round(first_write, 1)}s "
            f"after the crash, once the old primary rejoined; "
            f"{pre} commits acknowledged before the crash, {len(w.acked)} in total, acknowledged commits "
            f"missing on the new primary = {len(lost)} (RPO 0); crashed site rejoined as standby: "
            f"{rejoined == survivor}") if promoted_at is not None else (FAIL, "no promotion within 120s")


def t4_isolate():
    start = wait_healthy()
    if not start:
        return FAIL, "cluster not healthy before the test"
    other = "KHI" if start == "LHR" else "LHR"
    pg = {"LHR": "safenest-pg-lahore", "KHI": "safenest-pg-karachi"}
    etcd = {"LHR": "safenest-etcd-lahore", "KHI": "safenest-etcd-karachi"}
    net = "safenest_net"
    w = Writer()
    w.start()
    time.sleep(2)

    def isolated_is_primary():
        r = _docker("exec", pg[start], "curl", "-s", "-o", "/dev/null", "-w", "%{http_code}",
                    "http://localhost:8008/primary", check=False)
        return r.stdout.strip() == "200"

    _docker("network", "disconnect", net, pg[start])
    _docker("network", "disconnect", net, etcd[start])
    t0 = time.time()
    overlap, samples, majority_primary_at = 0, 0, None
    while time.time() - t0 < 75:
        a = _http(config.PATRONI_URLS[other] + "/primary") == 200
        b = isolated_is_primary()
        samples += 1
        if a and b:
            overlap += 1
        if a and majority_primary_at is None:
            majority_primary_at = time.time() - t0
        time.sleep(0.5)
    # isolated side: read-only lookups work, writes are refused
    def local_sql(sql):
        r = _docker("exec", pg[start], "psql", "-U", "safenest", "-d", "safenest", "-Atc", sql, check=False)
        return r.returncode, (r.stdout + r.stderr).strip()
    rc_read, out_read = local_sql("SELECT count(*) FROM client")
    rc_rec, out_rec = local_sql("SELECT pg_is_in_recovery()")
    rc_write, out_write = local_sql("INSERT INTO ha_probe (run_id, seq) VALUES ('isolated', 1)")
    isolated_ro = rc_read == 0 and out_rec.endswith("t") and rc_write != 0
    w.stop = True
    w.join(timeout=20)
    # heal
    _docker("network", "connect", net, etcd[start])
    _docker("network", "connect", net, pg[start])
    healed = wait_healthy(300)
    with db.connect() as c, c.cursor() as cur:
        cur.execute("SELECT count(*) FROM ha_probe WHERE run_id = %s", (w.run_id,))
        n = cur.fetchone()[0]
        cur.execute("SELECT count(*) FROM ha_probe WHERE run_id = 'isolated'")
        leaked = cur.fetchone()[0]
    ok = (overlap == 0 and majority_primary_at is not None and isolated_ro and healed is not None
          and leaked == 0 and n >= len(w.acked))
    return (PASS if ok else FAIL,
            f"isolated site {start} ({pg[start]} + {etcd[start]}); {samples} samples of both nodes' primary "
            f"status over 75s: simultaneous primaries = {overlap}; majority side ({other}) primary after "
            f"{None if majority_primary_at is None else round(majority_primary_at, 1)}s; isolated side "
            f"read OK={rc_read == 0}, in recovery={out_rec.endswith('t')}, write refused={rc_write != 0}; "
            f"after healing: cluster healthy={healed is not None}, rows written during partition "
            f"preserved ({n}/{len(w.acked)} acked), rows from the isolated side={leaked}")


# ------------------------------------------------------- additional checks
def x_security():
    out = []
    ok = True
    # row-level security
    c1, c2 = new_client(), new_client()
    d1, d2 = new_database(c1), new_database(c2)
    services.register_job(d1, "full")
    services.register_job(d2, "full")
    a, b = services.tenant_databases(c1), services.tenant_databases(c2)
    with db.tx(readonly=True) as cur:
        cur.execute("SET LOCAL ROLE tenant_app")
        cur.execute("SELECT count(*) AS n FROM client")
        unset = cur.fetchone()["n"]
    rls = (a["visible_clients"] == 1 and b["visible_clients"] == 1 and a["visible_jobs"] == 1
           and [x["database_id"] for x in a["databases"]] == [d1]
           and [x["database_id"] for x in b["databases"]] == [d2] and unset == 0)
    out.append(f"row-level security: tenant sees only its own rows (clients={a['visible_clients']}, "
               f"jobs={a['visible_jobs']}; unconfigured session sees {unset} clients): {rls}")
    # append-only audit log
    refused = 0
    for stmt in ("UPDATE audit_log SET changed_by = 'x'", "DELETE FROM audit_log", "TRUNCATE audit_log"):
        try:
            with db.tx() as cur:
                cur.execute(stmt)
        except psycopg2.Error:
            refused += 1
    out.append(f"audit_log append-only: {refused}/3 tampering statements refused")
    # two-person purge
    cid = new_client()
    dbid = new_database(cid)
    _, res = register(dbid, "full", dt.datetime.now(dt.timezone.utc), node_in("LHR", False), 5000, fake_sha("p"))
    req = services.request_manual_purge(res["snapshot_id"], "alice", "customer request")
    try:
        services.approve_manual_purge(req["request_id"], "alice")
        self_ok = True
    except services.TwoPersonViolation:
        self_ok = False
    still = db.one("SELECT count(*) AS n FROM snapshot WHERE snapshot_id = %s", (res["snapshot_id"],))["n"]
    done = services.approve_manual_purge(req["request_id"], "bob")["executed"]
    gone = db.one("SELECT count(*) AS n FROM snapshot WHERE snapshot_id = %s", (res["snapshot_id"],))["n"] == 0
    used = db.one("SELECT used_bytes FROM quota_billing WHERE client_id = %s", (cid,))["used_bytes"]
    audit = db.one("SELECT count(*) AS n FROM audit_log WHERE object_id = %s AND action IN "
                   "('manual_purge_requested','manual_purge_executed','snapshot_deleted')",
                   (str(res["snapshot_id"]),))["n"]
    two = (not self_ok) and still == 1 and done and gone and used == 0 and audit == 3
    out.append(f"two-person purge: self-approval refused={not self_ok}, second approver executed={done}, "
               f"quota released (used={used}), audit events={audit}/3: {two}")
    return (PASS if rls and refused == 3 and two else FAIL), "; ".join(out)


def x_billing_quota():
    cid = new_client(quota=12 * 10 ** 9, plan="standard")
    dbid = new_database(cid)
    node = node_in("LHR", False)
    now = dt.datetime.now(dt.timezone.utc)
    n0 = db.one("SELECT used_bytes FROM storage_node WHERE node_id = %s", (node,))["used_bytes"]
    for i in range(2):                                              # 2 x 5 GB inside the quota
        register(dbid, "full", now - dt.timedelta(minutes=i), node, 5 * 10 ** 9, fake_sha(f"b{i}"))
    q = db.one("SELECT used_bytes, amount_due FROM quota_billing WHERE client_id = %s", (cid,))
    expected = 2 * round(5 * 0.02, 2)               # flat USD 0.02 / GB
    n1 = db.one("SELECT used_bytes FROM storage_node WHERE node_id = %s", (node,))["used_bytes"]
    _, over = register(dbid, "full", now - dt.timedelta(minutes=5), node, 5 * 10 ** 9, fake_sha("over"))
    q2 = db.one("SELECT used_bytes, amount_due FROM quota_billing WHERE client_id = %s", (cid,))
    n2 = db.one("SELECT used_bytes FROM storage_node WHERE node_id = %s", (node,))["used_bytes"]
    ok = (q["used_bytes"] == 10 * 10 ** 9 and float(q["amount_due"]) == expected and n1 - n0 == 10 * 10 ** 9
          and over["snapshot_id"] is None and over["status"] == "quota_exceeded"
          and q2 == q and n2 == n1)
    return (PASS if ok else FAIL,
            f"2 x 5 GB registered: quota used {q['used_bytes']:,} B, amount due {q['amount_due']} "
            f"(expected {expected}); a third 5 GB snapshot exceeds the 12 GB quota -> "
            f"'{over['status']}', and neither quota ({q2['used_bytes']:,}) nor node usage changed "
            f"(all-or-nothing)")


def x_retention():
    cid = new_client()
    dbid = new_database(cid)
    node = node_in("LHR", False)
    now = dt.datetime.now(dt.timezone.utc)
    day = dt.timedelta(days=1)
    # full 100d ago (expired), incremental 40d (expired), incremental 5d (live), logs 20d (expired) / 1d (live)
    _, f = register(dbid, "full", now - 100 * day, node, 1000, fake_sha("f"), retention_days=90 - 100)
    _, i1 = register(dbid, "incremental", now - 40 * day, node, 1000, fake_sha("i1"), retention_days=-10)
    _, i2 = register(dbid, "incremental", now - 5 * day, node, 1000, fake_sha("i2"), retention_days=25)
    _, l1 = register(dbid, "log", now - 20 * day, node, 1000, fake_sha("l1"), retention_days=-6)
    _, l2 = register(dbid, "log", now - 1 * day, node, 1000, fake_sha("l2"), retention_days=13)
    ids = {"full": f["snapshot_id"], "inc_old": i1["snapshot_id"], "inc_live": i2["snapshot_id"],
           "log_old": l1["snapshot_id"], "log_live": l2["snapshot_id"]}

    def alive():
        rows = db.all_("SELECT snapshot_id FROM snapshot WHERE snapshot_id = ANY(%s)", (list(ids.values()),))
        have = {r["snapshot_id"] for r in rows}
        return {k for k, v in ids.items() if v in have}
    while services.purge_expired(5000)["purged"] > 0:               # drain everything purgeable globally
        pass
    step1 = alive()
    # now the live dependents expire as well -> the whole chain may go
    with db.tx() as cur:
        cur.execute("UPDATE snapshot SET expires_at = now() - interval '1 minute' WHERE snapshot_id = ANY(%s)",
                    ([ids["inc_live"], ids["log_live"]],))
    while services.purge_expired(5000)["purged"] > 0:
        pass
    step2 = alive()
    used = db.one("SELECT used_bytes FROM quota_billing WHERE client_id = %s", (cid,))["used_bytes"]
    ok = step1 == {"full", "inc_old", "inc_live", "log_live"} and step2 == set() and used == 0
    return (PASS if ok else FAIL,
            f"expired full/incremental kept while a later unexpired incremental depends on them, expired log "
            f"purged independently -> survivors {sorted(step1)}; after the dependents expire everything is "
            f"purged -> survivors {sorted(step2)}; client quota released (used={used})")


def x_partitions():
    name = db.one("SELECT ensure_job_partition('2020-01-15'::timestamptz) AS n")["n"]
    with db.tx() as cur:                                            # DDL: needs a read-write tx
        cur.execute("SELECT drop_old_job_partitions('2020-03-01'::timestamptz) AS n")
        dropped = [r["n"] for r in cur.fetchall()]
    # a partition that holds snapshots must survive even when it is "old enough"
    held = db.one("SELECT to_char(min(scheduled_at AT TIME ZONE 'UTC'), 'YYYY_MM') AS m FROM snapshot")["m"]
    with db.tx() as cur:
        cur.execute("SELECT drop_old_job_partitions(now()) AS n")   # realistic cutoff: past months only
        later = [r["n"] for r in cur.fetchall()]
    still_there = db.one("SELECT to_regclass(%s) AS r", (f"backup_job_{held}",))["r"] is not None
    ok = dropped == [name] and still_there and f"backup_job_{held}" not in later \
        and db.one("SELECT to_regclass(%s) AS r", (name,))["r"] is None
    return (PASS if ok else FAIL,
            f"created partition {name} for an old month and dropped it again (nothing referenced it): "
            f"{dropped}; with the cutoff at now() only empty past partitions were dropped ({len(later)}), "
            f"partition backup_job_{held} that holds snapshots was kept: {still_there}")


TESTS = [
    (1, "Two sessions reserve the last slot", "Only one succeeds", lambda a: t1_last_slot()),
    (2, "Retry the same backup request", "No duplicate job", lambda a: t2_retry()),
    (3, "Stop the Lahore primary", "Karachi promoted in under 5 minutes", lambda a: t3_stop_primary()),
    (4, "Isolate one site", "No split-brain", lambda a: t4_isolate()),
    (5, "Corrupt a backup file", "Checksum fails; not restorable", lambda a: t5_corrupt()),
    (6, "20,000 job peak with 300 restores", "Jobs start in window; restores are served",
     lambda a: t6_peak(a.quick)),
    (7, "Point-in-time restore", "Data matches chosen time", lambda a: t7_pitr()),
    (8, "Restricted client replication", "No rows or copies in cloud", lambda a: t8_restricted()),
]
EXTRA = [
    ("X1", "Security: RLS, append-only audit, two-person purge", x_security),
    ("X2", "Billing accuracy and all-or-nothing quota", x_billing_quota),
    ("X3", "Retention keeps dependency chains", x_retention),
    ("X4", "Monthly partitions created / dropped safely", x_partitions),
]


def run_one(label, name, expected, fn, args, ha=False):
    print(f"\n[{label}] {name} ...", flush=True)
    t0 = time.time()
    if ha and (args.skip_ha or not ha_available()):
        status, actual = SKIP, ("three-site stack not detected (set PATRONI_A_URL/PATRONI_B_URL; "
                                "see README: docker compose up)" if not args.skip_ha else "--skip-ha given")
    else:
        try:
            status, actual = fn()
        except Exception as e:                                      # noqa: BLE001
            status, actual = FAIL, f"exception {e.__class__.__name__}: {e}\n{traceback.format_exc()[-600:]}"
    secs = time.time() - t0
    print(f"    {status} ({secs:.1f}s): {actual}", flush=True)
    RESULTS.append((label, name, expected, actual, status, secs))


def write_report(path):
    now = dt.datetime.now().strftime("%Y-%m-%d %H:%M")
    lines = [f"# SafeNest test results\n", f"Run: {now}  |  group/seed {config.GROUP_NUMBER}  |  "
             f"database `{db.one('SELECT current_setting($$server_version$$) AS v')['v']}`  |  "
             f"telemetry: {services.get_store().backend}  |  graph: {services.get_graph().backend}\n",
             "\n## Testing plan (documentation section 13)\n",
             "| # | Test | Expected result | Actual result (measured) | Result |", "|---|---|---|---|---|"]
    for label, name, exp, act, st, secs in RESULTS:
        if str(label).startswith("X"):
            continue
        lines.append(f"| {label} | {name} | {exp} | {act.replace('|', '/')} | **{st}** |")
    lines += ["\n## Additional checks\n", "| # | Check | Actual result | Result |", "|---|---|---|---|"]
    for label, name, exp, act, st, secs in RESULTS:
        if str(label).startswith("X"):
            lines.append(f"| {label} | {name} | {act.replace('|', '/')} | **{st}** |")
    with open(path, "w", encoding="utf-8") as f:
        f.write("\n".join(lines) + "\n")


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    ap.add_argument("--only", default="", help="comma separated test numbers, e.g. 1,2,5 (X = extras)")
    ap.add_argument("--quick", action="store_true", help="smaller peak-load test")
    ap.add_argument("--skip-ha", action="store_true")
    ap.add_argument("--report", default=os.path.join(os.path.dirname(os.path.dirname(__file__)),
                                                     "TEST_RESULTS.md"))
    args = ap.parse_args()
    only = {x.strip().upper() for x in args.only.split(",") if x.strip()}
    for n, name, exp, fn in [(t[0], t[1], t[2], t[3]) for t in TESTS]:
        if only and str(n) not in only:
            continue
        run_one(n, name, exp, lambda fn=fn: fn(args), args, ha=n in (3, 4))
    for label, name, fn in EXTRA:
        if only and label not in only and "X" not in only:
            continue
        run_one(label, name, "", fn, args)
    write_report(args.report)
    bad = [r for r in RESULTS if r[4] == FAIL]
    print(f"\n{sum(r[4] == PASS for r in RESULTS)} passed, {len(bad)} failed, "
          f"{sum(r[4] == SKIP for r in RESULTS)} skipped -> {args.report}")
    raise SystemExit(1 if bad else 0)


if __name__ == "__main__":
    main()
