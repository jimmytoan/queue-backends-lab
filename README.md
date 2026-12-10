# Job queue backends lab: PostgreSQL SKIP LOCKED against Redis streams against Kafka

**Question.** For a normal background-job queue, do you need Redis or Kafka, or is PostgreSQL `FOR UPDATE SKIP LOCKED` enough? And if Postgres stops being enough, at how many jobs per second on this hardware?

**Write-up:** [I stopped auto-adding Redis in 2026 because PostgreSQL 18 moved the goalposts](https://jimmytoan.com/technology/stop-using-redis-postgresql-18), section "I measured it". The full answer with every table is in [RESULTS.md](RESULTS.md).

Every backend runs the same job workload. Every job is checked against a ledger, so "no jobs lost" is shown job by job, not assumed.

## Contestants

| name | what | containers |
|---|---|---|
| `pg18` | PostgreSQL 18.7, `jobs` table, `FOR UPDATE SKIP LOCKED`, 30 s lease, 100 ms idle poll | 1 (queue and results in one server) |
| `pg19` | the same on PostgreSQL 19.0 | 1 |
| `pg18-tx` | the row lock is held for the whole job inside one transaction; a crash rolls back at once | 1 |
| `pg18-notify` | as `pg18`, with idle workers woken by `LISTEN/NOTIFY` | 1 |
| `pg18-draft` | the claim from the blog draft `stop-using-redis.md`: status "running" with no timeout | 1 |
| `redis` | Redis 8.12.0 streams, consumer group, `XREADGROUP`/`XACKDEL`/`XAUTOCLAIM` (30 s), AOF fsync every second | 2 (Redis and Postgres 18.7 for results) |
| `redis-default` | the same with the image's default persistence (RDB snapshots, no AOF); crash test only | 2 |
| `valkey` | Valkey 9.2.0, the same code (`XACK` + `XDEL` where `XACKDEL` is missing) | 2 |
| `kafka` | Kafka 4.4.0, one KRaft broker, 64 partitions, consumer group, auto-commit after each message | 2 |

Every server container is limited to 2 CPUs and 2 GB. Redis, Valkey and Kafka add a second 2-CPU container, because they sit next to the Postgres that the app already has; that is the honest cost of adding them.

**One Kafka broker is not how Kafka is meant to run.** With replication factor 1 there is no failover, and `acks=all` means one copy. The numbers here say what Kafka does as a single-box job queue, not what a three-broker cluster does.

## Workload

- A producer enqueues jobs with a ~200-byte JSON payload ("send this email"), one call per job, at a scheduled rate.
- Workers do simulated work (sleep: none, fast = log-normal median 5 ms, slow = 2% of jobs take 3 s, medium = median 100 ms) and write a result row to Postgres. The result insert is idempotent (`ON CONFLICT DO NOTHING`); every execution is also logged so duplicates stay visible.
- Delivery is at least once everywhere.
- Producers and workers run as their own containers (`qlab-client`), so killing a worker is `docker kill` (SIGKILL).

Scenarios: `steady`, `burst`, `slow`, `drain-w1/4/16/64` (preloaded backlog, 1, 4, 16, 64 workers), `ceiling` (offered load doubles each step), `kill` (SIGKILL two workers mid-job), `crash` (SIGKILL the broker or Postgres and start it again), `restart` (graceful restart).

## The ledger

`lab/ledger.mjs` reads the producer ledger (each acknowledged enqueue), the worker ledgers (each delivery and acknowledgement, written with one `write(2)` per line so SIGKILL cannot lose a line) and the `results` and `executions` tables. It reports lost jobs, wrong results, phantom results, and duplicate executions classified as explained by a failure, explained by a timeout redelivery, or unexplained.

`npm run selftest` proves the ledger works: hand-written ledgers with known faults, then real runs where workers deliberately drop, duplicate or corrupt 1% of jobs, which the ledger must find job by job, and a SIGKILL run that must lose nothing.

## Running

```bash
docker build -t qlab-client:1 -f docker/Dockerfile.client .
```

```bash
npm run selftest
```

```bash
caffeinate -i npm run pilot
```

```bash
npm run report -- pilot
```

`run.mjs` is resumable (cells with an ok record in `results/<run>/runs.jsonl` are skipped), waits for the shared load lock `/Users/jimmynguyen/git/me/.lab-load.lock`, writes its own entry while it runs, and removes every `qlab-` container and volume after each cell.

## Layout

- `lab/backends/{pg,redis,kafka}.mjs` queue code per backend (producer and consumer)
- `lab/worker.mjs`, `lab/producer.mjs` client processes
- `lab/scenario.mjs` one cell: start stack, preload, workers, producer, failures, wait, audit
- `lab/ledger.mjs` the audit; `lab/selftest.mjs` its proof
- `lab/report.mjs` builds `results/<run>/SUMMARY.md`
- `conf/` every line of backend configuration used
