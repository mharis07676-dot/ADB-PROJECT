# SafeNest test results

Run: 2026-12-16 18:22  |  group/seed 1  |  database `16.16 (Debian 16.16-1.pgdg13+1)`  |  telemetry: postgresql-jsonb  |  graph: postgresql


## Testing plan (documentation section 13)

| # | Test | Expected result | Actual result (measured) | Result |
|---|---|---|---|---|
| 1 | Two sessions reserve the last slot | Only one succeeds | 25 rounds x 8 simultaneous sessions on a node with 1 free slot: exactly one winner and free_slots=0 in 25/25 rounds | **PASS** |
| 2 | Retry the same backup request | No duplicate job | 42 submissions of one request (2 sequential + 40 concurrent): 1 job row, 1 reported created, all returned job_id 75001: True | **PASS** |
| 3 | Stop the Lahore primary | Karachi promoted in under 5 minutes | killed safenest-pg-lahore (site A); B became primary after 22.8s, first successful write through HAProxy after 25.3s (limit 300s); 111 commits acknowledged before the crash, 121 in total, acknowledged commits missing on the new primary = 0 (RPO 0); crashed site rejoined as standby: True | **PASS** |
| 4 | Isolate one site | No split-brain | isolated site B (safenest-pg-karachi + safenest-etcd-karachi); 121 samples of both nodes' primary status over 75s: simultaneous primaries = 0; majority side (A) primary after 23.8s; isolated side read OK=True, in recovery=True, write refused=True; after healing: cluster healthy=True, rows written during partition preserved (2033/2033 acked), rows from the isolated side=0 | **PASS** |
| 5 | Corrupt a backup file | Checksum fails; not restorable | flipped 1 byte: checksum re-check=False, verified flag=False, restore offered=False, audit event(s)=1; corrupted upload rejected (job status 'checksum_failed'); vault refuses to read it=True | **PASS** |
| 6 | 20,000 job peak with 300 restores | Jobs start in window; restores are served | 20000/20000 jobs started in 37.52s (533.1 jobs/s; window = 7200s) while 300/300 urgent restores were served on 10 hot nodes x 3 slots; slot wait p50/p95 = 0.1981/1.5566s, snapshot registration p50/p95 = 0.0185/0.0284s; ingest errors 0; node/quota inconsistencies 0/0; all slots returned: True | **PASS** |
| 7 | Point-in-time restore | Data matches chosen time | restored 6 target times (incl. mid-incremental and mid-log) from full+incremental+log chains: state identical to ground truth for 6/6; target before first backup -> not restorable: True; corrupted log link -> chain not restorable: True, restore refused: True; PITR event recorded (pitr A->B) | **PASS** |
| 8 | Restricted client replication | No rows or copies in cloud | catalog: restricted->cloud node blocked (residency_blocked), permitted->cloud allowed, restricted snapshots on site-C nodes = 0; cloud replica: permitted client replicated=True, restricted rows in cloud tables=0, restricted client present=False, restricted snapshot present=False, permitted snapshot replicated=True, rows removed from cloud after the client became restricted=True | **PASS** |

## Additional checks

| # | Check | Actual result | Result |
|---|---|---|---|
| X1 | Security: RLS, append-only audit, two-person purge | row-level security: tenant sees only its own rows (clients=1, jobs=1; unconfigured session sees 0 clients): True; audit_log append-only: 3/3 tampering statements refused; two-person purge: self-approval refused=True, second approver executed=True, quota released (used=0), audit events=3/3: True | **PASS** |
| X2 | Billing accuracy and all-or-nothing quota | 2 x 5 GB registered: quota used 10,000,000,000 B, amount due 0.22 (expected 0.22); a third 5 GB snapshot exceeds the 12 GB quota -> 'quota_exceeded', and neither quota (10,000,000,000) nor node usage changed (all-or-nothing) | **PASS** |
| X3 | Retention keeps dependency chains | expired full/incremental kept while a later unexpired incremental depends on them, expired log purged independently -> survivors ['full', 'inc_live', 'inc_old', 'log_live']; after the dependents expire everything is purged -> survivors []; client quota released (used=0) | **PASS** |
| X4 | Monthly partitions created / dropped safely | created partition backup_job_2020_01 for an old month and dropped it again (nothing referenced it): ['backup_job_2020_01']; with the cutoff at now() only empty past partitions were dropped (4), partition backup_job_2026_08 that holds snapshots was kept: True | **PASS** |
