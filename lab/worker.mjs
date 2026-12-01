// Worker process (one container each). Config comes as JSON in QCFG.
// For every job: log the delivery, do the simulated work, then write the result row and an execution row
// in one statement (for the Postgres queue the same statement also deletes the job). Results are idempotent
// (ON CONFLICT DO NOTHING on job_id); executions are append-only so duplicates stay visible to the ledger.
//
// Fault modes exist only for the self-test, to prove the ledger catches them:
//   lossy    acknowledges 1% of jobs (id % 100 == 7) without writing a result
//   dup      runs the result statement twice for 1% of jobs (id % 100 == 13), with no failure to explain it
//   corrupt  writes a wrong result for 1% of jobs (id % 100 == 21)
import pg from 'pg';
import { Ledger, workMs, expectedResult } from './job.mjs';

const cfg = JSON.parse(process.env.QCFG);
const backend = await import(`./backends/${cfg.kind}.mjs`);
const ledger = new Ledger(`/ledger/w-${cfg.name}.log`);
const out = obj => process.stdout.write(JSON.stringify(obj) + '\n');
const nowMs = () => performance.timeOrigin + performance.now();
const sleep = ms => new Promise(res => setTimeout(res, ms));

let done = 0, errors = 0, lastError = '';
const appPool = cfg.kind === 'pg' ? null : new pg.Pool({ connectionString: cfg.appUrl, max: cfg.concurrency + 2 });
appPool?.on('error', () => {});

const ctx = {
    name: cfg.name, appPool,
    note: obj => out({ type: 'note', ...obj }),
    error(e) { errors++; lastError = String(e?.message || e).slice(0, 200); },
    async handle(job, runSql, { deleteId } = {}) {
        ledger.line('D', job.id, nowMs().toFixed(1));
        const w = workMs(job.id, cfg.work);
        if (w > 0) await sleep(w);
        const doneMs = nowMs();
        const id = job.id;
        if (cfg.fault === 'lossy' && id % 100 === 7) {
            ledger.line('X', id, doneMs.toFixed(1));
            if (deleteId != null) await runSql('delete from jobs where id = $1', [deleteId]);
            return;
        }
        const result = cfg.fault === 'corrupt' && id % 100 === 21 ? 'corrupt' : expectedResult(job);
        const text = `with ${deleteId != null ? 'd as (delete from jobs where id = $6), ' : ''}`
            + `r as (insert into results (job_id, result, worker, enq_ms, done_ms) values ($1, $2, $3, $4, $5) on conflict (job_id) do nothing) `
            + `insert into executions (job_id, worker, at_ms) values ($1, $3, $5)`;
        const values = [id, result, cfg.name, job.enq_ms, doneMs];
        if (deleteId != null) values.push(deleteId);
        await runSql(text, values);
        if (cfg.fault === 'dup' && id % 100 === 13) { ledger.line('Y', id, doneMs.toFixed(1)); await runSql(text, values); }
    },
    done(job) { ledger.line('K', job.id, nowMs().toFixed(1)); done++; },
};

const handle = await backend.consumers(cfg, ctx);
out({ type: 'ready', name: cfg.name });
const tick = setInterval(() => out({ type: 'progress', done, errors, lastError }), 500);

let stopping = false;
async function shutdown() {
    if (stopping) return; stopping = true;
    await Promise.race([handle.stop(), sleep(15000)]);
    clearInterval(tick);
    out({ type: 'progress', done, errors, lastError, final: true });
    ledger.close();
    try { await appPool?.end(); } catch { /* */ }
    process.exit(0);
}
process.on('SIGTERM', shutdown);
process.on('SIGINT', shutdown);
