# Report vs. measured values

The report (*SafeNest_Assignment4_Report_filled.pdf*) states that "all measurements reported must come from
the team's own runs". Everything below was measured by running the scripts in this repository (raw output in
`evidence/`). Where a number printed in the report is **not reproduced**, it is listed here instead of being
copied into the code. Before submitting, replace the report's numbers with the ones from your own run, or
keep both and say which machine produced which.

Lab: one Windows 11 laptop, Docker Desktop, PostgreSQL 16.16, Patroni 4.1.6, MongoDB (3-member replica set),
MySQL 8. Data: `sql/02_generate.sql -v scale=1 -v group=1` (deterministic).

## 1. What matches

| Item | Evidence |
|---|---|
| Schema, 5,000 clients / 20,000 databases / 1.5 M jobs / 800,000 snapshots / 60,000 restores | E0 |
| Top 1% of clients own 40.1% of the jobs; 6.0% late records | E0 |
| 2.3 test cases give the report's exact error messages; E1 leaves 2 audit rows; everything rolls back | E1 |
| Fragments lhr / khi / cld: complete (800,000 = 327,510 + 251,640 + 220,850), disjoint, reconstructable, 0 restricted rows in `cld` | E5b |
| Strategy C (pushed-down joins) moves least data: A 278 MB, B 738 kB, C 527 kB | E5c |
| Lost update, non-repeatable read, phantom, deadlock `40P01` reproduced; SERIALIZABLE aborts `40001`; no deadlock with ascending lock order | E3 |
| Dirty read reproduced in MySQL at READ UNCOMMITTED, not at READ COMMITTED; PostgreSQL never shows dirty data | E3b |
| Point-in-time recovery recovers the target state; base backup 6-9 s | E4 |
| MongoDB: unique event id rejects duplicates (E11000), index on (client_id, event_time) used (Q3 6 ms) | E6 |
| 12/12 tests on the three-site lab; no split-brain; RPO 0; cloud holds no restricted rows | E8 |
| Failure tests F1-F4 | E5d |
| 20,000-job peak with 300 restores, 0 inconsistencies | E8b |

## 2. Deliberate deviations from the report's text

| Report says | This project / measurement | Why |
|---|---|---|
| Promotion in the lab is manual (`pg_promote`) and PostgreSQL 16 does not carry logical slots across a failover | Automatic failover through Patroni; the cloud slot `cloud_sub` is a permanent slot declared in Patroni `slots:`, copied to the standby; the cloud subscription survived the failover in F4 | Patroni 4.x handles slot failover; the project documentation required automatic failover |
| Patroni strict synchronous mode gives CP behaviour | **Does not**, with a logical subscriber. Strict mode falls back to `synchronous_standby_names='*'`, which also matches the cloud site's logical walsender, so commits kept succeeding with Karachi down (F1 failed in the first run). Fixed with `synchronous_mode: false` and a static `FIRST 1 (lahore, karachi)`; F1 now blocks commits | Real finding from our own run; worth a sentence in the report |
| After promotion writes continue | With the CP setting the new primary waits for the old one to rejoin (writes resumed 34-36 s after the crash). Test 3, test 4 and F4 assert this | Consequence of the line above |
| `sp_register_snapshot` verifies the checksum | The procedure records `verified = true` supplied by the caller; checksum verification is done by the application (`app/services.py`) before the call | Keeps the procedure free of file access |
| No graph store | Dependency graph is the relational `replica` table; a Neo4j back-end exists but was never run | Optional |
| `sla` column not in the reconstruction | Added to `client_ops` so that the fragments reconstruct the base table losslessly (E5b) | Reconstruction check failed without it |

## 3. Numbers in the report that were not reproduced

| Report | Measured here | Note |
|---|---|---|
| Total relational rows 2,390,060 | about 2,415,5xx | Generator is deterministic; the cause of the difference was not investigated |
| Query P2 (after tuning) | Before 633 ms; strategy 1 649 ms (no gain); strategy 2 7.7 ms | Only the second strategy helps P2 |
| P1 / P3 / P4 / P5 | 81 -> 36 / 1.9 -> 1.0 / 2.9 -> 0.01 / 34 -> 3.9 ms | P3's baseline is already fast because the unique key `(database_id, request_key, scheduled_at)` is usable |
| Stale statistics: 118 ms -> 21 ms after ANALYZE | Stale estimate 1 row, Index Scan 10 ms; after ANALYZE estimate 95,137 rows, Seq Scan 12 ms | Plan changes as the report says; the timings do not |
| Index `(status, bytes)` rejected because it helps only ~6% | "Large successful jobs" goes 40.7 ms -> 0.5 ms (98.8% faster); the index is 48 MB; inserting 100,000 rows gets 39.5% slower (468 -> 653 ms) | The data does not support "negligible benefit"; either keep the decision on write-cost grounds or change it |
| Row sizes 110 / 80 / 16 bytes | snapshot 162 B, `backup_job` 107.6 B, result pair 40 B | `pg_column_size` on the real rows (E5a) |
| Index height / fan-out (hand estimate) | `bt_metap` level 2 for the monthly partition indexes; fan-out about 262, 5,726 leaf pages for the snapshot checksum index | |
| Hash index lookup faster | B-tree hit 5 buffers vs hash 2-3, both about 0.004-0.03 ms; hash 26 MB vs B-tree 73 MB | |
| Query Q1 612.4 ms on the 4 M event collection | Q1 1,736 ms, Q2 5,023 ms (E6) | Not reproduced; cause not investigated |
| Generation 4 min 38 s | 32 s (SQL generator); the 4M MongoDB load took 1,683 s (2,377 events/s) | |
| Commit blocked 94 s when the standby is down | Depends on the outage length, not a constant; 22.5 s for a 20 s outage (F1), 74.8 s for the 60 s link cut (F3) | |
| RTO 3 min 12 s, RPO 8 s | Automatic failover: detected 1.3 s, promoted 20.5-21.7 s; RPO 0 (no acknowledged commit lost) | The report's figures describe a manual failover |
| Insert 1,842 / 2,566 ms | Not reproduced (the benchmark measures O1-O9, see the benchmark row) | |
| Benchmark targets | p95 at 1x / 3x load (ms): O1 31.8 / 21.6 (target 200), O2 **152.5 / 119.1 (target 100, missed in this run; an earlier run measured 22 / 92)**, O3 16.4 / 35.7 (300), O4 43.2 / 13.6 (500), O5 13.8 / 32.9 (300), O6 31.3 / 29.3 (300) | E7. O2 missed its target in the final run; run-to-run noise on a laptop is large |
| Purge speed | A purge of a 10,000-snapshot batch took 10.4 s; cost is dominated by a fixed full pass of about 19 s, so large batches are efficient (1,000 / 10,000 / 100,000 took 19.6 / 24.1 / 34.4 s) | |

## 4. Measurement caveats

* The host machine suspended during one benchmark run (the checkpoint log showed a 39,942 s write phase);
  the resulting outliers were discarded and the benchmark was rerun (E7).
* P5 uses the dates 2026-10-01 .. 2026-10-08 so that it hits populated partitions.
* Restricted-client snapshots on cloud nodes: 0 in the generated data (checked in E0 and E5b).
* Not verified: Neo4j back-end; MongoDB inside the HA compose stack (the app falls back to PostgreSQL JSONB
  when `MONGO_URI` is empty, which is how the HA tests ran; MongoDB was tested separately on the lab replica set).
