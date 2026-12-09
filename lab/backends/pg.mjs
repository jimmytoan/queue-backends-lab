// PostgreSQL queue: one `jobs` table, workers claim with FOR UPDATE SKIP LOCKED.
// Two worker styles, both common in the wild:
//   lease  claim in its own short transaction by pushing run_at 30 s into the future (a visibility timeout),
//          then delete the job in the same statement that writes the result. A crashed worker's job comes
//          back when the lease runs out. This is the blog draft's claim plus the timeout the draft leaves out.
//   tx     hold the row lock for the whole job inside one transaction. A crashed worker's transaction is
//          rolled back by the server, so the job is available again at once. Costs one open transaction
//          (and one connection) per running job.
// Idle workers either poll every 100 ms or wait for LISTEN/NOTIFY (with a 1 s fallback poll).
import pg from 'pg';

export const LEASE_SECONDS = 30;
export const SCHEMA = `
create table if not exists jobs (
  id bigserial primary key,
  job_id bigint not null,
  payload jsonb not null,
  run_at timestamptz not null default now(),
  attempts int not null default 0
);
create index if not exists jobs_run_at on jobs (run_at);`;

const CLAIM_LEASE = `update jobs set run_at = now() + interval '${LEASE_SECONDS} seconds', attempts = attempts + 1
  where id = (select id from jobs where run_at <= now() order by run_at limit 1 for update skip locked)
  returning id, payload`;
// The blog draft's literal pattern: claimed jobs are marked running with no timeout. Here that is run_at =
// 'infinity'; nothing ever makes the job claimable again.
const CLAIM_DRAFT = `update jobs set run_at = 'infinity', attempts = attempts + 1
  where id = (select id from jobs where run_at <= now() order by run_at limit 1 for update skip locked)
  returning id, payload`;
// Batch lease: one query claims up to n jobs (a common production setting).
const claimBatch = n => `update jobs set run_at = now() + interval '${LEASE_SECONDS} seconds', attempts = attempts + 1
  where id in (select id from jobs where run_at <= now() order by run_at limit ${Number(n)} for update skip locked)
  returning id, payload`;
const CLAIM_TX = `select id, payload from jobs where run_at <= now() order by run_at limit 1 for update skip locked`;

export async function producer(cfg) {
    const pool = new pg.Pool({ connectionString: cfg.queueUrl, max: cfg.producerConns || 32 });
    pool.on('error', () => {});
    const one = cfg.variant.wake === 'notify'
        ? `with j as (insert into jobs (job_id, payload) values ($1, $2) returning 1) select pg_notify('jobs', '') from j`
        : `insert into jobs (job_id, payload) values ($1, $2)`;
    return {
        enqueue: p => pool.query(one, [p.id, p]),
        enqueueBatch: ps => pool.query(`insert into jobs (job_id, payload) select * from unnest($1::bigint[], $2::jsonb[])`,
            [ps.map(p => p.id), ps.map(p => JSON.stringify(p))]),
        close: () => pool.end(),
    };
}

export async function consumers(cfg, ctx) {
    let stopping = false;
    const waiters = new Set();
    const wakeAll = () => { for (const w of waiters) w(); waiters.clear(); };
    // One notification per job, so wake one idle loop per notification (waking all of them is a thundering herd).
    const wakeOne = () => { const w = waiters.values().next().value; if (w) { waiters.delete(w); w(); } };
    let listener = null;
    async function listen() {
        try {
            listener = new pg.Client({ connectionString: cfg.queueUrl });
            listener.on('error', () => { listener = null; setTimeout(listen, 500); });
            listener.on('notification', wakeOne);
            await listener.connect(); await listener.query('listen jobs');
        } catch { listener = null; if (!stopping) setTimeout(listen, 500); }
    }
    if (cfg.variant.wake === 'notify') await listen();
    const idle = () => cfg.variant.wake === 'notify'
        ? new Promise(res => { const t = setTimeout(res, 1000); waiters.add(() => { clearTimeout(t); res(); }); })
        : new Promise(res => setTimeout(res, 100));

    async function once(c) {
        if (cfg.variant.mode === 'tx') {
            await c.query('begin');
            const r = await c.query(CLAIM_TX);
            if (!r.rowCount) { await c.query('commit'); return false; }
            const { id, payload } = r.rows[0];
            await ctx.handle(payload, (text, values) => c.query(text, values), { deleteId: id });
            await c.query('commit');
            ctx.done(payload);
            return true;
        }
        const r = await c.query(cfg.variant.mode === 'draft' ? CLAIM_DRAFT : cfg.variant.batch ? claimBatch(cfg.variant.batch) : CLAIM_LEASE);
        if (!r.rowCount) return false;
        // A batch is leased together; each job is still completed (result + delete) on its own.
        for (const { id, payload } of r.rows) {
            await ctx.handle(payload, (text, values) => c.query(text, values), { deleteId: id });
            ctx.done(payload);
        }
        return true;
    }
    async function loop() {
        let c = null;
        while (!stopping) {
            try {
                if (!c) { c = new pg.Client({ connectionString: cfg.queueUrl }); c.on('error', () => {}); await c.connect(); }
                if (!(await once(c))) await idle();
            } catch (e) {
                ctx.error(e);
                try { await c?.end(); } catch { /* broken */ }
                c = null;
                await new Promise(res => setTimeout(res, 500));
            }
        }
        try { await c?.end(); } catch { /* broken */ }
    }
    const loops = Array.from({ length: cfg.concurrency }, loop);
    return { async stop() { stopping = true; wakeAll(); await Promise.all(loops); try { await listener?.end(); } catch { /* */ } } };
}

/** Rows still in the queue, and their size on disk (table plus indexes). */
export async function depth(client) {
    const r = await client.query(`select count(*)::int n, pg_total_relation_size('jobs')::bigint bytes from jobs`);
    return { queued: r.rows[0].n, queueBytes: Number(r.rows[0].bytes) };
}
