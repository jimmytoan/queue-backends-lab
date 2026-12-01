// Redis (or Valkey) streams with a consumer group.
//   enqueue  XADD jobs * p <json>
//   consume  XREADGROUP GROUP workers <consumer> COUNT 1 BLOCK 1000 STREAMS jobs >
//   ack      XACKDEL (Redis 8.2+) so acknowledged entries are also removed from the stream;
//            XACK + XDEL in one MULTI where XACKDEL does not exist (Valkey).
//   recover  every 5 s each consumer runs XAUTOCLAIM for entries idle longer than 30 s, which is how
//            a dead consumer's pending jobs get redelivered. Streams have no built-in timeout.
import { createClient } from 'redis';

export const CLAIM_IDLE_MS = 30000;
export const CLAIM_EVERY_MS = 5000;

export async function producer(cfg) {
    const c = createClient({ url: cfg.queueUrl });
    c.on('error', () => {});
    await c.connect();
    return {
        enqueue: p => c.sendCommand(['XADD', 'jobs', '*', 'p', JSON.stringify(p)]),
        enqueueBatch: ps => Promise.all(ps.map(p => c.sendCommand(['XADD', 'jobs', '*', 'p', JSON.stringify(p)]))),
        close: () => c.quit(),
    };
}

/** Entries are [id, [field, value, ...]]. */
const parseEntry = e => ({ sid: e[0], job: JSON.parse(e[1][1]) });

export async function consumers(cfg, ctx) {
    let stopping = false;
    const probe = createClient({ url: cfg.queueUrl }); probe.on('error', () => {});
    await probe.connect();
    const hasAckDel = (await probe.sendCommand(['COMMAND', 'INFO', 'XACKDEL']))?.[0] != null;
    await probe.quit();
    ctx.note({ ackCommand: hasAckDel ? 'XACKDEL' : 'XACK+XDEL' });

    async function ack(c, sid) {
        if (hasAckDel) return c.sendCommand(['XACKDEL', 'jobs', 'workers', 'IDS', '1', sid]);
        return c.multi().addCommand(['XACK', 'jobs', 'workers', sid]).addCommand(['XDEL', 'jobs', sid]).exec();
    }
    async function loop(i) {
        const name = `${ctx.name}-${i}`;
        const c = createClient({ url: cfg.queueUrl, socket: { reconnectStrategy: () => 500 } });
        c.on('error', () => {});
        let cursor = '0-0', lastClaim = Date.now() - Math.random() * CLAIM_EVERY_MS;
        while (!stopping) {
            try {
                if (!c.isOpen) await c.connect();
                let entry = null;
                if (Date.now() - lastClaim > CLAIM_EVERY_MS) {
                    lastClaim = Date.now();
                    const r = await c.sendCommand(['XAUTOCLAIM', 'jobs', 'workers', name, String(CLAIM_IDLE_MS), cursor, 'COUNT', '1']);
                    cursor = r[0];
                    if (r[1]?.length && r[1][0]) entry = parseEntry(r[1][0]);
                }
                if (!entry) {
                    const r = await c.sendCommand(['XREADGROUP', 'GROUP', 'workers', name, 'COUNT', '1', 'BLOCK', '1000', 'STREAMS', 'jobs', '>']);
                    if (!r) continue;
                    // node-redis 6 returns {jobs: [entry]}; older clients return [[stream, [entry]]].
                    const entries = Array.isArray(r) ? r[0][1] : r.jobs;
                    if (!entries?.length) continue;
                    entry = parseEntry(entries[0]);
                }
                await ctx.handle(entry.job, (text, values) => ctx.appPool.query(text, values));
                await ack(c, entry.sid);
                ctx.done(entry.job);
            } catch (e) {
                ctx.error(e);
                await new Promise(res => setTimeout(res, 500));
            }
        }
        try { await c.quit(); } catch { /* closed */ }
    }
    const loops = Array.from({ length: cfg.concurrency }, (_, i) => loop(i));
    return { async stop() { stopping = true; await Promise.all(loops); } };
}

export async function init(client) {
    await client.sendCommand(['XGROUP', 'CREATE', 'jobs', 'workers', '0', 'MKSTREAM']);
}
export async function depth(client) {
    const len = Number(await client.sendCommand(['XLEN', 'jobs']));
    const pending = await client.sendCommand(['XPENDING', 'jobs', 'workers']);
    const mem = Number(await client.sendCommand(['MEMORY', 'USAGE', 'jobs'])) || 0;
    return { queued: len, pending: Number(pending[0]), queueBytes: mem };
}
