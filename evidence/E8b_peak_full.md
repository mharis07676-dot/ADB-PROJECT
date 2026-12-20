# SafeNest test results

Run: 2026-12-20 15:58  |  group/seed 1  |  database `16.16 (Debian 16.16-1.pgdg13+1)`  |  telemetry: postgresql-jsonb  |  graph: postgresql


## Testing plan (documentation section 13)

| # | Test | Expected result | Actual result (measured) | Result |
|---|---|---|---|---|
| 6 | 20,000 job peak with 300 restores | Jobs start in window; restores are served | 20000/20000 jobs started in 42.15s (474.5 jobs/s; window = 7200s) while 300/300 urgent restores were served on 10 hot nodes x 3 slots; slot wait p50/p95 = 0.2274/1.5137s, snapshot registration p50/p95 = 0.0207/0.0335s; ingest errors 0; node/quota inconsistencies 0/0; all slots returned: True | **PASS** |

## Additional checks

| # | Check | Actual result | Result |
|---|---|---|---|
