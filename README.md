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
python -m scripts.init_db            # applies sql/01, 03, 04, 12, 13 (idempotent)
python -m scripts.generate_data --scale 0.1
python -m app.server                 # http://localhost:8080
python -m scripts.run_tests --skip-ha
```

The role needs superuser rights for the generator (it loads with `session_replication_role = replica`).

## Where the report is implemented

The project follows *SafeNest_Assignment4_Report_filled.pdf* (Advanced Databases, Assignment 4).
Install files (`scripts/init_db.py` applies them in this order): `01_schema`, `03_programs`, `04_security`,
`12_replication`, `13_reports`. The other `sql/NN_*.sql` files are the report's lab scripts and are run by hand.

| Report section | Implementation |
|---|---|
| Schema, partitioned `backup_job`, indexes, flat USD 0.02/GB plan | `sql/01_schema.sql` |
| Data generator (seeded, top 1% of clients = ~40% of jobs, >=5% late/duplicate) | `sql/02_generate.sql` (psql, `-v scale=1 -v group=1`), `scripts/generate_data.py` (Python, also telemetry) |
| Programs: `sp_reserve_restore`, `sp_register_snapshot`, `fn_met_rto`, quota + residency triggers, purge | `sql/03_programs.sql` |
| 2.3 test cases with exact error messages (SQLSTATE SN001-SN006) | `sql/05_tests.sql` |
| Security: row-level security, append-only audit, restore audit trigger | `sql/04_security.sql` |
| Query optimisation, before/after, stale-statistics demo | `sql/06_optimize.sql` |
| B-tree vs hash, rejected index, page counts | `sql/07_index_study.sql` |
| Row sizes (measured with `pg_column_size`) | `sql/08_row_sizes.sql` |
| Fragmentation (lhr / khi / cld), completeness, disjointness, reconstruction | `sql/09_fragmentation.sql` |
| Distributed query, strategies A/B/C | `sql/10_distributed_query.sql` (postgres_fdw loopback) |
| Concurrency: lost update, non-repeatable read, phantom, deadlock, hot row | `scripts/concurrency.py` |
| Dirty read (MySQL READ UNCOMMITTED) | `scripts/dirty_read_mysql.py`, `sql/11_dirty_read_mysql.sql` |
| MongoDB telemetry (4M events, replica set, W/R majority) | `scripts/telemetry.js`, `app/telemetry.py` |
| Backup, WAL archive, point-in-time recovery | `scripts/backup_restore.sh` |
| Cloud row-filtered publication | `sql/12_replication.sql`, `docker/cloud_subscribe.sh` |
| Reports / views (restorable snapshots, client SLA, 30-day restore SLA) | `sql/13_reports.sql` |
| Patroni + 3-node etcd + HAProxy | `docker/`, `docker-compose.ha.yml` |
| HA / failure tests F1-F4 | `scripts/failure_tests.py` |
| Benchmark (1x / 3x load, p95 against the targets) | `scripts/benchmark.py` |
| Test plan 1-8 + extras | `scripts/run_tests.py` -> `TEST_RESULTS.md` |
| End-to-end scenario (job -> snapshot -> restore -> audit -> residency) | `scripts/e2e_scenario.py` |
| REST API and dashboard | `app/server.py`, `app/services.py`, `app/templates/index.html` |
| Dependency graph | `app/graph.py` (relational `replica` table; Neo4j optional and untested) |

Where a measured value differs from a number printed in the report, see **REPORT_CROSSCHECK.md**.
Raw output of every lab run is in `evidence/`.

### Lab scripts (single-node lab)

```powershell
docker compose -f docker-compose.lab.yml up -d            # pg-lab :15433, 3-member MongoDB rs0, MySQL
docker exec safenest-pg-lab psql -U postgres -d safenest -v scale=1 -v group=1 -f /sql/02_generate.sql
docker exec safenest-pg-lab psql -U postgres -d safenest -f /sql/05_tests.sql      # also 06 .. 10
python -m scripts.concurrency ; python -m scripts.dirty_read_mysql
bash scripts/backup_restore.sh                            # base backup + PITR into a second server
python -m scripts.benchmark                               # needs a generated database
```

(Git Bash: `export MSYS_NO_PATHCONV=1` first, otherwise `/sql/...` is rewritten.)

Lock order used everywhere: `storage_node` -> `quota_billing` -> job/snapshot/restore rows, so the
concurrent paths cannot deadlock.

## Design decisions worth knowing

* **Residency.** `residency_restricted` is copied to every client-owned table (`restricted`) by BEFORE INSERT triggers, so
  a publication row filter (which may only see its own table's columns) can exclude those rows from
  the cloud site. A restricted client's snapshot can never be registered on a cloud node
  (`residency_blocked`).
* **TRUNCATE is not replicated** to the cloud copy: a stray truncate on the primary must not erase the
  disaster-recovery copy at the same moment. The generator resets the cloud copy itself.
* **Cloud subscription slot** is a *permanent logical slot owned by Patroni* (`slots:` in
  `docker/patroni-*.yml`). Without that entry Patroni drops it as unknown; with it, Patroni copies the
  slot to the standby so the subscription survives a failover. `docker/resubscribe_cloud.sh` rebuilds
  the cloud copy from scratch if the slot is ever lost.
* **Synchronous replication is configured statically, not through Patroni's synchronous mode.**
  `synchronous_standby_names = 'FIRST 1 (lahore, karachi)'` with Patroni `synchronous_mode: false`.
  Patroni's strict mode falls back to `'*'` when its standby is gone, and `'*'` also matches the cloud
  site's *logical* walsender, so commits stopped blocking when Karachi was down (found by failure test F1).
  Consequence (CP): if the standby is down the primary does not acknowledge commits; after a failover the
  new primary waits for the old one to rejoin before it acknowledges writes (about 35 s in the lab).
* **Retention** never removes a full/incremental that a surviving incremental still needs; snapshots
  referenced by restore history are kept; the audit log is append-only (UPDATE/DELETE/TRUNCATE refused).

## Test results

`TEST_RESULTS.md` is rewritten by every run of `scripts/run_tests.py`. Last run on a freshly built three-site lab
(`docker-compose.ha.yml`, data at `--scale 0.05`, `--quick`): **12 passed, 0 failed, 0 skipped** (`evidence/E8_run_tests_ha.txt`).

| # | Test | Result (measured) |
|---|---|---|
| 1 | Two sessions reserve the last slot | exactly one winner in 25/25 rounds of 8 racers |
| 2 | Retry of the same backup request | 42 submissions -> 1 row |
| 3 | Stop the primary | the standby is promoted after 21.7 s; commits wait while it has no synchronous standby; 0 acknowledged commits lost (RPO 0); the old primary rejoins as standby |
| 4 | Isolate one site | 0 simultaneous primaries; majority side promoted after 20.6 s; isolated side read-only; nothing lost after healing |
| 5 | Corrupt a backup file | detected by checksum, never offered for restore, audit event written |
| 6 | 20,000 jobs + 300 restores | 20,000/20,000 jobs in 42 s (474 jobs/s through HAProxy + synchronous replication), 300/300 restores, 0 errors, slot wait p95 1.5 s, 0 inconsistencies (`evidence/E8b_peak_full.md`) |
| 7 | Point-in-time restore | 6/6 target times identical to ground truth; broken chain refused |
| 8 | Restricted client replication | 0 restricted rows in the cloud replica |
| X1-X4 | RLS + audit + two-person purge; billing + quota; retention chains; partitions | all passed |

Failure tests (`evidence/E5d_failure_tests.txt`): F1 standby stops -> commits block (22.5 s, 0 acknowledged meanwhile);
F2 cloud cut 60 s -> 2,293 inserts, commit p95 8 ms, cloud caught up in 6 s; F3 link cut -> no second primary;
F4 primary killed -> detected 1.3 s, promoted 20.5 s, cloud subscription survived, old primary rejoined in 11 s.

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
* The end-to-end scenario and the HA tests ran with telemetry in PostgreSQL JSONB; the 4M-event MongoDB run
  (`evidence/E6_telemetry.txt`) used the separate three-member lab replica set.
* Absolute timings come from one Windows laptop with Docker; the host suspended during one benchmark run and
  corrupted its outliers (the clean rerun is `evidence/E7_benchmark_lab.txt`).
* Snapshots referenced by restore history are never purged (foreign key), by design.
