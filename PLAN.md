# Plan: full run, job queue backends (lab B8)

Status: **cut-down full run approved 9 Dec 2026** (`node lab/run.mjs full --cutdown`: 153 cells, 3 repeats of ceiling, ceiling-w256, drain-w16, drain-w64, kill, crash; 1 of the rest). Each cell waits until the host's 1-minute load is under 8. Pilot findings: `results/pilot-report.md`.

## Question
For a normal job queue, is PostgreSQL `FOR UPDATE SKIP LOCKED` enough, or do you need Redis streams or Kafka? Where does Postgres stop being enough, in jobs per second on this hardware?

## What the full run changes from the pilot
1. **Scale.** Backlogs of 1,000,000 jobs (pilot 50,000); 300 s steady and slow streams (60 s); ten bursts (three); 30 s ceiling steps (10 s).
2. **Repeats.** 3 for every cell, with contestant order rotated each repeat. **5 for kill and crash**, because each run only catches 4–13 jobs in flight.
3. **Two new Postgres variants**, so "Postgres is slower" can be separated from "Postgres had half the CPU" and "the claim was one row at a time":
   - `pg18-4cpu`: one Postgres with 4 CPUs and 4 GB, queue and results together. That is the same total CPU as Redis plus app DB.
   - `pg18-batch`: claims up to 10 jobs per query (`LIMIT 10`), a common production setting.
   Both are small changes to `stack.mjs`, `pg.mjs` and `run.mjs`. Each gets the quick self-test before the run.
4. **Redis and Kafka ceilings.** In the pilot their workers, not the brokers, were the limit. `ceiling-w256` stays, and a `ceiling-p2` cell adds a second producer, to show whether more client capacity moves the plateau. If it does not, the post says their ceiling here is "at least" the measured figure.
5. **The `slow` cells for redis, kafka and pg18-tx run again.** Host load reached 22 from another lab during the pilot.

## Matrix (per repeat)
| contestant | scenarios |
|---|---|
| pg18, redis, kafka | steady, burst, slow, drain-w1/w4/w16/w64, ceiling, ceiling-w256, ceiling-p2 (new), kill, crash, restart (14) |
| pg19 | the same, without ceiling-w256 (12) |
| pg18-tx | steady, slow, drain-w16, ceiling, kill, crash (6) |
| pg18-notify | steady, burst, ceiling (3) |
| pg18-4cpu (new) | steady, drain-w16, drain-w64, ceiling, ceiling-w256 (5) |
| pg18-batch (new) | drain-w16, drain-w64, ceiling, ceiling-w256 (4) |
| valkey | steady, ceiling, crash (3) |
| redis-default, pg18-draft | crash; kill (1 each) |

That is 77 cells per repeat, 13 of them kill or crash. Over 3 repeats, plus 2 extra repeats of those 13 cells (26), the total is **257 cells**.

## Wall time
From pilot cell times scaled to full durations:

| cell type | minutes each |
|---|---|
| steady, slow | about 5.5 |
| burst | 3.8 |
| ceiling, ceiling-w256 | 4–5 |
| drain, 1M jobs | 2.5–6 (Postgres at 1 worker is the slowest, about 5.5) |
| kill, crash, restart | 1.6 |

- **One repeat:** about 4 hours. **Three repeats plus the extra failure repeats:** about **13 hours**, not counting time waiting for the load lock.
- **Cheaper option if that is too long, about 7 hours:** 3 repeats of `ceiling`, `ceiling-w256`, `drain-w16`, `drain-w64`, `kill` and `crash` (the numbers the post's answer rests on), and 1 repeat of everything else.

The runner is resumable (`node lab/run.mjs full`, finished cells are skipped). It can stop between cells and continue later, so it can run in blocks around the B6 soak.

## Disk
- **Peak per cell is about 6 GB:** a 1M-job Postgres queue is about 330 MB of table and indexes, plus results and executions, plus up to 4 GB of WAL (`max_wal_size`). Kafka and Redis cells peak under 1 GB.
- One cell runs at a time, and its volumes are removed when it ends. Worker and producer ledgers are deleted after each audit (about 100 MB per 1M-job cell).
- Kept results are under 50 MB. Need about **10 GB free**; the host has about 128 GB free.

## Load and coordination
- Each cell runs 1–2 server containers (2 CPUs / 2 GB each; 4 CPUs / 4 GB for `pg18-4cpu`) and 4–9 small client containers.
- The runner waits for `/Users/jimmynguyen/git/me/.lab-load.lock`, writes `queue-backends-lab (B8) started …` while running, and removes it at the end. Every cell records host load and other running containers, and a stall watch flags laptop sleep. Run under `caffeinate -i`.
- rust-port-lab containers do not use the lock. Cells with host load above 8 get flagged in the report and rerun if they change a conclusion.

## After the full run
1. `node lab/report.mjs full` gives `results/full/SUMMARY.md`. Then `RESULTS.md` with medians and spread across repeats.
2. Update the hand-over note and `blog/docs/lab-series-handoff.md` section 4 (only when asked).
3. The post draft goes to `blog/raw-content/` (only when asked; the existing draft `stop-using-redis.md` is not touched).

## Not in scope
- Power-loss durability (needs a VM and a hard power-off).
- Multi-broker Kafka and Redis replication.
- Kafka share groups: no Node client supports them yet.
- pgmq and River/Graphile schemas: not added. Their claim queries are variants of the lease and batch patterns tested here. Adding pgmq means a third-party extension build, which can be a follow-up if the post needs it.
