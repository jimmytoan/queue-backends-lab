# Results: cut-down full run

Run: 2026-12-09 17:38 to 2026-12-10 00:25 UTC. 153 cells: 3 repeats of `ceiling`, `ceiling-w256`, `drain-w16`, `drain-w64`, `kill` and `crash`; 1 repeat of everything else. Every table in [`results/full/SUMMARY.md`](results/full/SUMMARY.md) comes from [`results/full/runs.jsonl`](results/full/runs.jsonl); this page picks out what answers the question. Setup, contestants and workload are in [README.md](README.md); the plan and what was cut are in [PLAN.md](PLAN.md).

**Hardware and limits.** Apple M5 laptop, 10 cores, 24 GB; Docker Desktop VM with 8 CPUs and 8 GB. Each server container gets 2 CPUs and 2 GB; `pg18-4cpu` gets 4 CPUs and 4 GB, the same total as Redis or Kafka plus their results Postgres. Producers and workers are separate containers.

**Run quality.** 147 cells passed and 6 failed, all as expected: `pg18-draft` kill ×3 and `redis-default` crash ×3 are the two configurations that are meant to show loss. No cell had an event-loop stall. Every cell started with the 1-minute host load under 8. One cell, `kafka__ceiling-w256__r1`, ended at 8.19; its numbers match its two repeats. Across repeats, throughput varied by under 3% in every repeated cell, so single values below are medians of 3 where three were run.

## The answer in one paragraph

On 2 CPUs, a PostgreSQL `SKIP LOCKED` queue with 64 workers keeps up with **4,000 jobs/s at a p99 under 100 ms**, and tops out at **6,300–7,000 jobs/s** at 200% CPU. That is the point where Postgres stops being enough on this box. Redis streams and a single Kafka broker sustain **8,000 jobs/s** and peak at **12,000–14,500**, and their brokers are mostly idle: the limit is the client and the results database. With a second producer, Redis sustained 16,000 jobs/s. You can move the Postgres line:

- Claiming 10 jobs per query drains a backlog at **18,000 jobs/s**, faster than Redis (15,300) or Kafka (13,500) with 16 workers.
- Doubling the CPUs gives about 1.3–1.5× more.

Far more workers moves it the wrong way: with 256 connections polling, Postgres sustained only 2,000 jobs/s. None of the durable setups lost a single job in any failure test. Two setups did: the blog draft's claim pattern, and Redis on its image defaults.

## Throughput ceiling (no work per job, rising offered load)

A step counts as sustained when enqueued and completed rates are both at least 95% of the offered rate and the end-to-end p99 is under 1 s. The steps double (…4k, 8k, 16k…), so "peak completed/s" is the finer measure.

| contestant | workers | sustained jobs/s (3 runs) | peak completed jobs/s (3 runs) | server CPU at peak (of limit) |
|---|---|---|---|---|
| pg18 | 64 | 4k, 4k, 4k | 7,036 / 6,312 / 6,707 | ~200% of 200% |
| pg19 | 64 | 4k, 4k, 4k | 6,814 / 6,891 / 6,444 | ~200% of 200% |
| pg18-tx | 64 | 4k, 4k, 4k | 6,595 / 6,474 / 6,154 | ~200% of 200% |
| pg18-batch (claim 10) | 64 | 4k, 4k, 4k | 8,645 / 9,135 / 8,481 | ~200% of 200% |
| pg18-4cpu | 64 | 4k, 8k, 4k | 8,370 / 8,410 / 8,089 | ~400% of 400% |
| pg18-notify | 64 | 2k, 2k, 2k | 2,444 / 2,347 / 2,425 | ~200% of 200% |
| redis | 64 | 8k, 8k, 8k | 14,553 / 14,457 / 14,361 | broker 33% p90; results DB is the bottleneck |
| valkey | 64 | 8k, 8k, 8k | 14,381 / 14,187 / 14,295 | as Redis |
| kafka (1 broker) | 64 | 8k, 8k, 8k | 12,340 / 12,108 / 12,176 | broker 78% p90 |
| pg18 | 256 | 2k, 2k, 2k | 1,999 / 1,997 / 2,494 | 200%: connection overhead |
| pg18-4cpu | 256 | 4k, 4k, 4k | 4,003 / 4,922 / 3,990 | 400% |
| pg18-batch | 256 | 2k, 4k, 4k | 3,875 / 3,981 / 3,986 | 200% |
| redis | 256 | 8k, 8k, 8k | 14,594 / 14,381 / 14,828 | |
| kafka | 256 | 8k, 8k, 8k | 12,374 / 12,529 / 12,247 | |
| redis, 2 producers | 256 | 16k (1 run) | 17,509 | broker 81% p90 |
| kafka, 2 producers | 256 | 8k (1 run) | 15,344 | broker 92% p90 |
| pg18, 2 producers | 256 | none (1 run) | 1,163 | 200% from the first step |

What this shows:

- **Postgres is CPU-bound on its own server.** Queue, claim, delete and the result insert all land on the same 2 CPUs. Redis and Kafka spread the same work over two servers: the broker plus the results Postgres.
- **More workers hurt Postgres.** With 256 workers the polling and lock contention eat the CPU. Every cell sustained 2k–4k jobs/s, down from 4k. With 256 workers and two producers, `pg18` fell behind from the first step at 2,000 jobs/s. That was one run and the step started cold, so read it as "256 connections on 2 CPUs is a bad idea", not as an exact number.
- **The 64-worker Redis and Kafka cells were limited by the single producer.** A second producer lifted Redis to 16k sustained. Kafka's peak also rose, but its sustained step stayed at 8k.
- **LISTEN/NOTIFY costs throughput.** It roughly doubles server CPU per job and halves the ceiling, to 2k.
- **PostgreSQL 18.7 and 19.0 perform the same**, within run-to-run noise.

## Backlog drain (1M jobs preloaded, no work per job)

Median of 3 runs for w16 and w64; 1 run for w1 and w4. Per-run spread was under 3%.

| contestant | bulk enqueue jobs/s | 1 worker | 4 workers | 16 workers | 64 workers | data dir after preload | after drain |
|---|---|---|---|---|---|---|---|
| pg18 | 54,800 | 3,164 | 6,718 | 8,466 | 7,041 | 806 MiB | 1,835 MiB |
| pg19 | 54,860 | 3,197 | 6,731 | 8,548 | 7,053 | 806 MiB | 1,834 MiB |
| pg18-tx | 55,100 | – | – | 8,705 | – | 806 MiB | 1,402 MiB |
| pg18-4cpu | 54,860 | – | – | 11,482 | 12,636 | 806 MiB | 1,839 MiB |
| **pg18-batch** | 54,890 | – | – | **18,140** | 15,513 | 806 MiB | 2,005 MiB |
| redis | 50,600 | 5,098 | 9,673 | 15,270 | 16,359 | 87 MiB (AOF) | 34 MiB |
| kafka | 47,000 | 6,142 | 12,334 | 13,452 | 16,812 | 197 MiB | 198 MiB (retention) |

- With one claim per query, Postgres peaks at 16 workers and gets slower at 64.
- Batch claiming is the single biggest Postgres lever: 2.1× at 16 workers, on the same 2 CPUs.
- In the Redis and Kafka drains, the results Postgres is the busy server, at 105–119% CPU at 64 workers. The broker sits at 3–38%.
- **Disk:** a Postgres queue more than doubles its data directory while draining 1M jobs, from dead tuples and WAL, and it does not give the space back until VACUUM and checkpoints catch up. Redis shrinks back, and Kafka keeps everything until retention removes it.

## Latency at normal load

| scenario | pg18 (poll 100 ms) | pg18-notify | redis | valkey | kafka |
|---|---|---|---|---|---|
| steady 500 jobs/s, e2e p50 / p99 | 17 / 65 ms | 5.9 / 18 ms | 5.5 / 16.5 ms | 5.5 / 16.6 ms | 15.5 / 34 ms |
| burst ×10, e2e p50 / p99 | 16 / 76 ms | 6.1 / 25 ms | 5.3 / 16.5 ms | – | 30 / 82 ms |
| slow consumers (2% take 3 s), e2e p50 / p99 | 27 ms / 3.0 s | – | 6.4 ms / 3.0 s | – | **2.6 s / 11.8 s** |
| server memory max (steady) | 253 MiB | 177 MiB | 61 MiB | 21 MiB | 2,034 MiB |

- The Postgres latency is mostly the 100 ms idle poll. NOTIFY brings it down to Redis level, at twice the CPU.
- Kafka's slow-consumer result is head-of-line blocking: a 3 s job holds back every message behind it in its partition. The `kafka-javascript` client cannot use share groups (KIP-932), the queue-style consumer that avoids this.

## Failures: job-by-job ledger

Kill means SIGKILL on two workers mid-job, at 20 s and 40 s. Crash means SIGKILL on the broker or Postgres at 20 s, then start it again. Restart means a graceful restart. 16 workers at 100 jobs/s with ~100 ms of work, 5,999 jobs per run.

| contestant | kill: lost (3 runs) | kill: duplicates | kill: in-flight job redone after | crash: lost (3 runs) | crash: server down | crash: in-flight job redone after | restart: lost |
|---|---|---|---|---|---|---|---|
| pg18 (30 s lease) | 0, 0, 0 | 0 | ~29.9 s | 0, 0, 0 | ~450 ms | ~30 s | 0 |
| pg19 | 0, 0, 0 | 0 | ~29.9 s | 0, 0, 0 | ~450 ms | ~30 s | 0 |
| pg18-tx (lock held for the job) | 0, 0, 0 | 0 | **under 50 ms** | 0, 0, 0 | ~440 ms | **~540 ms** | – |
| redis (AOF everysec) | 0, 0, 0 | 0 | 30–32 s (XAUTOCLAIM) | 0, 0, 0 | ~260 ms | none needed: finished after reconnect, ~100 ms | 0 (1 explained duplicate) |
| valkey | – | – | – | 0, 0, 0 | ~230 ms | none needed, ~110 ms | – |
| kafka (1 broker) | 0, 0, 0 | **58, 118, 117** (all explained) | 35–126 s p50, up to 143 s | 0, 0, 0 | **~11.8 s** | none needed, ~100 ms | 0 (down 2.6 s) |
| **pg18-draft** (status "running", no timeout) | **4, 6, 5** | 0 | never | – | – | – | – |
| **redis-default** (no AOF) | – | – | – | **3,996, 3,996, 3,995** | ~240 ms | – | – |

- **No durable configuration lost a job** in 33 failure runs. Every duplicate was explained by a failure; none was unexplained.
- **The blog draft's claim pattern strands jobs.** Every job a killed worker held stays "running" forever: 4–6 per run, the exact in-flight count. It needs a lease (visibility timeout) like `pg18`, or the transaction-held lock of `pg18-tx`.
- **`pg18-tx` recovers fastest.** The lock dies with the connection, so another worker takes the job within milliseconds. The price is one open transaction per in-flight job, which is fine for short jobs and bad for long ones.
- **Redis on its image defaults loses the queue on a crash.** With no AOF, the stream and its consumer group are gone after a restart. Workers then get `NOGROUP` errors, and everything produced after the crash is lost. Turn on AOF.
- **Kafka redelivers slowly after a worker dies, and redelivers more than it needs to.** Redelivery waits for the session timeout and a rebalance. Auto-commit then replays every message after the last committed offset, not just the in-flight ones: up to 118 extra executions per run, all absorbed by the idempotent result insert. A single-broker restart takes ~12 s after a crash and 2.6 s when graceful.
- **During a Postgres crash, producers saw 32–74 failed enqueues per run.** All of them were retried with the same id and none was lost. Redis producers saw 0–21.

## Operational cost

From `lab/opscost.mjs` and the containers above:

| | Postgres queue | Redis streams | Kafka |
|---|---|---|---|
| backend code (lines) | 89 | 69 | 34 |
| config lines | 8 | 4 | 14 |
| extra servers next to the app's Postgres | 0 | 1 | 1 (3 for real replication) |
| server memory at 500 jobs/s | 143–253 MiB | 61 MiB | ~2 GiB (1 GiB heap) |
| things to get right | a lease or held lock, VACUUM and bloat, connection count | AOF on, reclaim loop, group creation | partitions ≥ workers, rebalances, head-of-line blocking, commit strategy |
| the transactional enqueue (job and business row in one commit) | yes | no | no |

## Where Postgres stops being enough

On a 2-CPU database server, with the queue on the same server as the application's results:

- **Up to ~4,000 jobs/s sustained** (~6,500 peak), a `SKIP LOCKED` table is enough. It loses nothing, recovers in 30 s (lease) or under a second (held lock), and needs no extra server. Most apps' job queues run far below this.
- **From 4,000 to ~9,000 jobs/s**, Postgres still works if you claim in batches, add CPU, and keep the worker count near 16–64. Watch the data directory: dead tuples from the drain more than doubled it here.
- **Past ~9,000 jobs/s**, or with hundreds of worker connections, Redis streams (with AOF) or Kafka are the right tools. Both kept going up to 12,000–17,500 jobs/s with the broker far from saturated. Kafka only makes sense if you also want what Kafka is for: replay, retention, several consumer groups. As a plain job queue it was slower to recover, produced more duplicates, and blocked behind slow jobs.

## Caveats

- One laptop, Docker Desktop, shared with other work; the load gate kept the 1-minute load under 8 at every cell start.
- Single repeats for steady, burst, slow, restart, the w1/w4 drains and the two-producer ceilings.
- The work per job is a sleep; real jobs that use CPU in the worker would lower every ceiling equally.
- One Kafka broker, replication factor 1; a real cluster has other failure behaviour and costs more.
- pgmq and River/Graphile-style schemas were not added (see PLAN.md).
