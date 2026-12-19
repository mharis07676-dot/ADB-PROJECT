# SafeNest Cloud - Database Disaster Recovery and Backup System

Implementation of the *SafeNest Cloud (Pvt.) Ltd.* project documentation (Advanced Databases, CSC 470).
It is a catalog database that tracks backup jobs, snapshots, restores, retention, billing and
failover for client databases, plus the three-site high-availability architecture around it
(Lahore primary, Karachi synchronous standby, cloud site), a REST API with a dashboard, a data
generator, a peak-load driver and the test plan from section 13.

## Three ways to run it

| Mode | What you get | Needs |
|---|---|---|
| **A. Local Python** | Catalog + API + dashboard on any PostgreSQL 15+ you already have | Python 3.10+, PostgreSQL 15+ (superuser) |
| **B. Quick start (Docker)** | PostgreSQL 16 + MongoDB + API/dashboard, one site | Docker Desktop |
| **C. Three-site HA lab (Docker)** | Patroni + 3-node etcd + HAProxy, Lahore / Karachi / Cloud, row-filtered logical replica | Docker Desktop, ~4 GB RAM |

### B. Quick start (recommended first run)

```powershell
docker compose up -d --build
docker compose exec app python -m scripts.generate_data --scale 0.1      # ~640k records
start http://localhost:8080                                              # dashboard
docker compose exec app python -m scripts.run_tests --skip-ha            # tests 1,2,5,6,7,8 + extras
```

PostgreSQL is published on host port **15432** (not 5432/55432: Windows reserves some port ranges).
Optional Neo4j dependency graph: `docker compose --profile graph up -d` and set `NEO4J_URI=bolt://neo4j:7687`
for the app. Without it the graph is a relational table (`replica`); without MongoDB telemetry
falls back to PostgreSQL JSONB. Both back-ends have the same interface.

### C. Three-site HA lab

```powershell
docker compose -f docker-compose.ha.yml up -d --build     # takes about 1.5 minutes to settle
. .\scripts\env-ha.ps1                                    # (bash: source scripts/env-ha.sh)
python -m scripts.generate_data --scale 0.05 --no-telemetry
python -m scripts.run_tests                               # all tests, including 3 and 4
```

| Service | Host port | Notes |
|---|---|---|
| HAProxy -> current primary | 5000 | TLS required (`sslmode=require`); this is what the app uses |
| HAProxy -> standbys | 5001 | read-only |
| HAProxy stats | 7000 | |
| Lahore (Patroni) / Karachi (Patroni) | 5433 / 5434, REST 8008 / 8009 | |
| Cloud replica (plain PostgreSQL) | 5435 | logical subscription, row-filtered |
| Dashboard / API | 8080 | |

Tear down with `docker compose -f docker-compose.ha.yml down -v`.

### A. Local Python

```powershell
pip install -r requirements.txt
$env:DATABASE_URL = "postgresql://user:pass@localhost:5432/safenest"
python -m scripts.init_db            # applies sql/01..05 (idempotent)
python -m scripts.generate_data --scale 0.1
python -m app.server                 # http://localhost:8080
python -m scripts.run_tests --skip-ha
```

The role needs superuser rights for the generator (it loads with `session_replication_role = replica`).

## Where the documentation is implemented

| Documentation | Implementation |
|---|---|
| Section 3 - synthetic data (seed = group number, top 1% of clients = ~40% of jobs, >=5% duplicate/late/out-of-order records) | `scripts/generate_data.py` |
| Section 3.2 / test 6 - 20,000 jobs in the window with 300 urgent restores | `scripts/peak_load.py` |
| Section 5.2 - relational schema, partitioned `backup_job`, the 5 indexes | `sql/01_schema.sql` |
| Section 5.4 - dependency graph (client -> database -> replica -> node) | `app/graph.py` (Neo4j or relational) |
| Telemetry store with unique event id | `app/telemetry.py` (MongoDB or JSONB) |
| FR1 backup jobs, idempotent via `UNIQUE(database_id, request_key, scheduled_at)` | `register_backup_job` in `sql/02_functions.sql`, `services.register_job` |
| FR2/FR4 snapshots, checksum, quota, billing | `register_snapshot`, `verify_snapshot` |
| FR3 / 6.1 restore slots (reservation CTE, no overbooking) | `reserve_restore_slot`, `release_restore_slot` |
| FR5 point-in-time restore, failover events | `recovery_chain`, `services.restore_point` / `plan_pitr` / `record_failover` |
| FR6 / section 9 retention that respects dependency chains, two-person manual purge | `purge_expired_snapshots`, `request_manual_purge`, `approve_manual_purge` |
| FR7 / section 8 reports (30-day restore SLA, RPO compliance, client SLA) | `sql/05_reports.sql` |
| FR8 impact analysis | `services.impact` |
| Section 7 - Patroni, etcd quorum, synchronous replication (RPO 0), row-filtered replica | `docker/`, `docker-compose.ha.yml`, `sql/04_replication.sql` |
| Section 12 - security: TLS, row-level security, append-only audit | `sql/03_security.sql`, `docker/entrypoint-pg.sh` |
| Section 13 - test plan (tests 1-8) + extras | `scripts/run_tests.py` -> `TEST_RESULTS.md` |

Lock order used everywhere: `storage_node` -> `quota_billing` -> job/snapshot/restore rows, so the
concurrent paths cannot deadlock.

## Design decisions worth knowing

* **Residency.** `in_country_only` is copied to every client-owned table by BEFORE INSERT triggers, so
  a publication row filter (which may only see its own table's columns) can exclude those rows from
  the cloud site. A restricted client's snapshot can never be registered on a cloud node
  (`residency_blocked`).
* **TRUNCATE is not replicated** to the cloud copy: a stray truncate on the primary must not erase the
  disaster-recovery copy at the same moment. The generator resets the cloud copy itself.
* **Cloud subscription slot** is a *permanent logical slot owned by Patroni* (`slots:` in
  `docker/patroni-*.yml`). Without that entry Patroni drops it as unknown; with it, Patroni copies the
  slot to the standby so the subscription survives a failover. `docker/resubscribe_cloud.sh` rebuilds
  the cloud copy from scratch if the slot is ever lost.
* **`synchronous_mode_strict`**: if Karachi is unreachable Lahore pauses writes rather than going
  asynchronous (RPO 0 over availability).
* **Retention** never removes a full/incremental that a surviving incremental still needs; snapshots
  referenced by restore history are kept; the audit log is append-only (UPDATE/DELETE/TRUNCATE refused).

## Test results

`TEST_RESULTS.md` is rewritten by every run of `scripts/run_tests.py` with the measured values.
Last full run on a freshly built three-site lab (`docker-compose.ha.yml`, data at `--scale 0.05`): **12 passed, 0 failed, 0 skipped.**

| # | Test | Result (measured) |
|---|---|---|
| 1 | Two sessions reserve the last slot | exactly one winner in 25/25 rounds of 8 racers |
| 2 | Retry of the same backup request | 42 submissions -> 1 row |
| 3 | Stop the Lahore primary | Karachi primary after ~23 s, first write through HAProxy after ~25 s, 0 acknowledged commits lost (RPO 0), old primary rejoined as standby |
| 4 | Isolate one site | 0 simultaneous primaries; majority side promoted after ~24 s; isolated side read-only; nothing lost after healing |
| 5 | Corrupt a backup file | detected by checksum, never offered for restore, audit event written |
| 6 | 20,000 jobs + 300 restores | 20,000/20,000 jobs (~530 jobs/s through HAProxy + synchronous replication, ~800/s on the single-site stack), 300/300 restores, 0 errors, slot wait p95 ~1.5 s, no node/quota inconsistency |
| 7 | Point-in-time restore | 6/6 target times identical to ground truth; broken chain refused |
| 8 | Restricted client replication | 0 restricted rows in the cloud replica; rows disappear when a client becomes restricted |
| X1-X4 | RLS + append-only audit + two-person purge; billing + quota; retention chains; partitions | all passed |

The single-site quick start (with MongoDB) passes everything except tests 3, 4 and the cloud part of 8, which need the lab.

## Limitations (honest list)

* Backup files, "managed keys"/KMS and immutable object storage are **simulated** (`app/backup_sim.py`) or
  described, not integrated with a real object store or KMS.
* MongoDB runs without TLS/auth in the lab; PostgreSQL uses self-signed certificates generated at start-up.
* The three "sites" are containers on one machine; network partitions are simulated by disconnecting
  containers from the Docker network, so latency between sites is not realistic.
* Patroni/etcd are not hardened for production (passwords are lab defaults).
* **Neo4j is untested**: the Neo4j back-end (`app/graph.py`) is written against the same interface as the
  relational one but was never run; the default graph is the relational `replica` table.
* If a client *becomes* restricted, snapshots it already has on a cloud node are removed from the cloud
  *replica* automatically, but the backup files themselves must be migrated; `v_residency_violations` lists them.
* The data generator is deterministic for a given `--group`/seed but was only run at scale 0.02-0.1, not the
  full `--scale 1` (~4 M telemetry events); the 20,000-job peak test runs at full size.
* Snapshots referenced by restore history are never purged (foreign key), by design.
