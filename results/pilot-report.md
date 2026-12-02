# Pilot report: job queue backends (lab B8)

Pilot run 1–2 December 2026. One repeat per cell, short durations (60 s streams, 50,000-job backlogs, 10 s ceiling steps). Every number here comes from `results/pilot/runs.jsonl`; the tables are in `results/pilot/SUMMARY.md`. **Pilot numbers are single runs and indicative only.** The full run (see `PLAN.md`) is what the post should quote.

## Setup

- Host: MacBook, 10 cores, 24 GB. Docker Desktop VM: 8 CPUs, 7.65 GB.
- Every server container: 2 CPUs, 2 GB. Postgres contestants use one container for the queue and the results. Redis, Valkey and Kafka contestants use two: the broker, plus Postgres 18.7 for results.
- Images: `postgres:18.7`, `postgres:19.0` (GA), `redis:8.12.0`, `valkey/valkey:9.2.0`, `apache/kafka:4.4.0`. Clients: Node 22.23.4, `pg` 8.23.1, `redis` 6.3.1, `@confluentinc/kafka-javascript` 1.11.0 (librdkafka 2.16.0).
- Producers and workers are separate containers on the Docker network. Each kill is `docker kill` (SIGKILL).
- **Kafka is one broker.** Replication factor 1, no failover. This tests Kafka as a single-box job queue, which is not how it is designed to run.

## Self-test (before any timed run)

`npm run selftest`: **28 of 28 checks pass** (`results/selftest/selftest.json`).
- On hand-written ledgers, the audit finds lost, wrong and phantom results exactly, and classifies duplicates as failure-explained, timeout or unexplained.
- On pg18, pg18-tx, redis and kafka:
  - A worker that silently drops 1% of jobs is caught job by job (20 dropped = the same 20 lost).
  - A worker that runs 1% of jobs twice is flagged as 20 unexplained duplicates.
  - A worker that writes wrong results for 1% of jobs is caught.
  - A correct worker shows zero loss and zero duplicates.
  - SIGKILL mid-job loses nothing.

## Pilot results

### Correctness: every cell audited job by job
- **No configured-for-durability backend lost a job:** across all 61 cells, including SIGKILL of workers, SIGKILL of the broker or database, and graceful restarts. No unexplained duplicates anywhere.
- **The two expected exceptions lost jobs.**
  - **`pg18-draft`, the blog draft's claim** (`status = 'running'`, no timeout). Each of the two worker kills left 2 jobs stuck forever: 4 lost of 5,999. The draft's SQL needs a lease or a sweeper; as written it does not recover from a crashed worker.
  - **`redis-default`, Redis with the image's default persistence** (RDB snapshots, no AOF). The crash lost 3,996 of 5,999 jobs. The stream and the consumer group were both gone after restart, so every later `XREADGROUP` failed with `NOGROUP`. The queue was dead until someone recreated the group, and everything enqueued after the crash was lost too.

### How long until a crashed worker's job runs again
| contestant | kill: jobs in flight | redelivered after (p50 / max) | duplicates |
|---|---|---|---|
| pg18 (30 s lease) | 7 | 29.9 s / 30.0 s | 0 |
| pg19 (30 s lease) | 6 | 30.0 s / 30.0 s | 0 |
| pg18-tx (lock held for the job) | 6 | done within 52 ms | 0 |
| redis (XAUTOCLAIM, 30 s idle) | 4 | 30.3 s / 31.1 s | 0 |
| kafka (session timeout 45 s) | 4 | 37.1 s / 91.2 s | 116 jobs, all explained by the kill |

The delay is a setting in every case (lease length, claim idle time, session timeout), except for `pg18-tx`. There the server rolls back the dead connection's transaction at once. Kafka is the only one that also re-ran work: 116 jobs that other workers had already finished were redelivered after the rebalance, because their offsets were not yet committed (auto-commit every 5 s).

### Broker or database crash (SIGKILL, start again at once)
| | down for | in flight | lost | notes |
|---|---|---|---|---|
| pg18 / pg19 | 0.45 s | 9 | 0 | Claimed jobs waited for their 30 s lease; 35–52 enqueue calls failed and were retried |
| pg18-tx | 0.52 s | 9 | 0 | In-flight jobs back within 0.6 s |
| redis / valkey (AOF) | 0.27–0.35 s | 8 | 0 | The client queued commands across the outage; no enqueue errors |
| kafka | 11.6 s | 13 | 0 | JVM start plus log recovery; librdkafka buffered sends, no enqueue errors |

This kills the process, not the machine. Page cache survives, so it says nothing about power loss: Redis `everysec` and single-broker Kafka can lose up to about a second on power loss, while Postgres fsyncs every commit.

### Latency at a normal load (500 jobs/s, 16 workers, 5 ms jobs)
| | e2e p50 | e2e p99 | broker CPU |
|---|---|---|---|
| pg18 / pg19 (100 ms poll) | 18 ms | 66 ms | 23–25% |
| pg18-notify (LISTEN/NOTIFY) | 5.8 ms | 17.6 ms | 52% |
| redis / valkey | 5.2–5.3 ms | 17–18 ms | 6–7% (+9% app DB) |
| kafka | 14.7 ms | 83 ms | 20% (+7% app DB) |

The draft's claim that NOTIFY wakes workers "instantly" holds. It brings Postgres to Redis's latency, but costs twice the server CPU of polling.

### Slow consumers (2% of jobs take 3 s)
Postgres and Redis finish every other job on time (p50 28 ms and 6 ms). With Kafka, a slow job blocks every job behind it in its partition: p50 2.6 s, p99 10 s, and completion fell behind the offered 100/s. That Kafka cell ran while another lab pushed host load to 22, so the size of the effect needs the full run. The direction is the known partition head-of-line behaviour.

### Where Postgres stops being enough (work = 0, one 2-CPU server)
| | highest sustained step | plateau | limited by |
|---|---|---|---|
| pg18 / pg19 / pg18-tx | 4,000 jobs/s | 5,200–6,700 jobs/s | the server's 2 CPUs (p90 206–209%) |
| pg18-notify | 2,000 jobs/s | 2,500–2,700 jobs/s | the server CPU (NOTIFY costs) |
| pg18 with 256 workers | 2,000 jobs/s | 1,000–2,600 jobs/s | more workers made it slower |
| redis / valkey | 8,000 jobs/s | 11,000–14,800 jobs/s | not the broker (Redis CPU 22–51%) |
| kafka | 8,000 jobs/s | 11,000–12,400 jobs/s | not the broker (CPU 53–67%) |

- A "sustained" step means enqueue and completion both stay within 5% of the offered load, with e2e p99 under 1 s.
- On this hardware, one 2-CPU Postgres doing both queue and results tops out near **5,000–6,000 jobs/s**. Its comfortable range is up to about **4,000 jobs/s**. Its first symptom is enqueue latency, not lost jobs.
- Adding workers past 64 made Postgres worse: 256 workers reached 1,000–2,600 jobs/s, as idle polls and skip-locked scans compete for the same 2 CPUs.
- Redis and Kafka plateau at 2–2.5 times the Postgres rate, but neither broker was saturated. Their limit in this setup is elsewhere: workers doing three serial round trips each, and the results insert on the separate app database. The pilot cannot give their true broker ceiling. That needs more client capacity (see plan).
- 18.7 against 19.0: no difference beyond single-run noise anywhere (steady 18 against 17 ms p50; drain 11.1k against 10.9k/s at 16 workers).

### Backlog drain (50,000 jobs, work = 0)
| | 1 worker | 4 | 16 | 64 | queue size after preload |
|---|---|---|---|---|---|
| pg18 | 3,344/s | 6,686/s | 11,081/s | 9,598/s | 16 MiB table + indexes; data dir 71 → 128 MiB after drain (WAL, dead tuples) |
| pg19 | 3,337/s | 6,699/s | 10,925/s | 9,718/s | same |
| redis | 5,022/s | 9,132/s | 14,090/s | 15,533/s | 9.6 MiB stream; data dir 12 → 31 MiB (AOF) |
| kafka | 5,953/s | 10,963/s | 9,840/s | 9,699/s | 11 MiB; data dir unchanged after drain (kept 7 days by retention) |

Drain at 16 workers is faster than steady-state completion at the ceiling, because nothing else competes with it.

## Claims in `blog/raw-content/stop-using-redis.md` this lab tests
1. *"SKIP LOCKED lets multiple workers safely claim jobs without stepping on each other."* **Holds.** There were zero unexplained duplicates in every Postgres cell, up to 256 concurrent workers.
2. *The draft's claim SQL* (`status = 'running'`). **Incomplete.** A crashed worker's job is never retried: 4 jobs stuck in the pilot. It needs a lease (`run_at` pushed forward) or a transaction held for the job.
3. *"Workers LISTEN and wake up instantly."* **Holds for latency** (p50 18 → 5.8 ms). It costs about twice the server CPU and roughly halves the throughput ceiling (2,000 against 4,000 jobs/s sustained).
4. *"Redis should be an answer to a measured requirement."* **Measured here:** the requirement starts at about 4,000–6,000 jobs/s on a 2-CPU Postgres, or when sub-10 ms latency is needed without NOTIFY's CPU cost. Below that, Postgres matched every correctness result, with one container fewer.
5. *Postgres 18 AIO "changes the comfort level".* **Not tested and not relevant here.** Queue operations are index scans and single-row writes, which AIO does not cover. Version 19.0 against 18.7 made no difference.

The draft's UUIDv7, skip scan and cache claims are outside this lab.

## Operational cost (what each needs in this lab)
| | Postgres | Redis / Valkey streams | Kafka |
|---|---|---|---|
| Extra containers | 0 (uses the app DB) | 1 | 1 (JVM, 1 GB heap; 1.7–2.0 GiB used) |
| Config lines | 0 queue-specific (8 shared Postgres settings) | 4 (AOF on, fsync, no eviction); **the defaults lost jobs** | 13 env lines + topic creation |
| Queue code lines (`lab/backends/*.mjs`) | 89 (three claim styles + NOTIFY) | 69 | 34 |
| Crashed worker recovery | lease expiry (in the claim SQL) or transaction rollback | your own `XAUTOCLAIM` loop | rebalance (45 s session timeout), re-runs uncommitted work |
| Retries with backoff | `update jobs set run_at = now() + backoff` | not built in: needs a sorted set and a mover | not built in: retry topics |
| Delayed jobs | insert with a future `run_at` | not in streams: sorted set + mover | not built in |
| Dead-letter | `attempts` column, move after N | `XPENDING` delivery count, `XADD` to a dead stream | produce to a DLQ topic yourself |
| Enqueue in the same transaction as app data | yes | no (needs an outbox) | no (needs an outbox) |
| Monitoring | `count(*)`, oldest `run_at`, dead tuples/autovacuum on `jobs` | `XLEN`, `XPENDING`, dead consumers to delete, AOF size | consumer lag per partition, rebalances, disk under retention |
| Parallelism limit | connections | connections | partition count (64 here) |

Kafka 4.4 has share groups (KIP-932: per-message acknowledgement, queue semantics), but the Node client used here has no share consumer, so a Node app cannot use them yet.

## Harness problems found and fixed during the pilot
The first pass (records kept in `results/pilot/runs-v1-before-fixes.jsonl`, `SUMMARY-v1-before-fixes.md`) had four harness faults; the affected 30 cells were rerun after fixing them:
1. **Kill in-flight detection.** Jobs that finished in the ~70 ms between the kill command and the process dying were counted as in flight. The fix: a job is in flight if the killed worker took it and never acknowledged it, timed from when `docker kill` returned. The self-test was updated and passes.
2. **Drain timing.** Kafka's group join happened before the "workers ready" mark and gave a negative rate. Drain is now timed from first to last completion.
3. **`pg18-notify`.** My first version woke every idle loop on each notification (a thundering herd). It reached only about 400 jobs/s with 191% CPU. It now wakes one loop per notification. The herd version is a real mistake people make, but it was my bug, not a Postgres limit.
4. **node-redis 6** returns `XREADGROUP` as an object keyed by stream. My first parse failed silently and every job went through the 30 s reclaim path. This was caught in development, before the pilot.

## Limits of the pilot
- One repeat per cell. Durations and backlogs are short (the full run uses 1,000,000 jobs and 300 s streams).
- Host load reached 22 during `redis/kafka/pg18-tx` slow cells from rust-port-lab containers (that lab does not take the lock). Otherwise the 1-minute load average was 1–8. No laptop-sleep stalls were detected.
- The Redis and Kafka ceilings are client- and results-bound, so they are lower bounds.
- Postgres gets 2 CPUs in total while the others get 4 (broker plus app DB). That is the honest "add a box" comparison, but the plan adds a 4-CPU Postgres to separate "Postgres is slower" from "Postgres had half the CPU".
- Process crashes only; no power-loss test.
