// Producer process (one container). Two modes:
//   stream  enqueue one job per call at a scheduled rate ([{rate, sec}, ...]), up to maxInFlight calls at once,
//           as a web app would. A failed enqueue is retried with the same job id for up to 120 s.
//   bulk    enqueue `count` jobs in batches as fast as possible (backlog preload).
// Ledger line per acknowledged job: "P <id> <startMs> <ackMs> <tries>". The payload's enq_ms is the start of
// the first attempt, so end-to-end latency includes enqueue time and any retries.
import { Ledger, payloadFor } from './job.mjs';

const cfg = JSON.parse(process.env.QCFG);
const backend = await import(`./backends/${cfg.kind}.mjs`);
const ledger = new Ledger(`/ledger/p-${cfg.name}.log`);
const out = obj => process.stdout.write(JSON.stringify(obj) + '\n');
const nowMs = () => performance.timeOrigin + performance.now();
const sleep = ms => new Promise(res => setTimeout(res, ms));

const q = await backend.producer(cfg);
out({ type: 'ready', name: cfg.name });
let nextId = cfg.startId, acked = 0, errors = 0, lastError = '';

async function enqueueWithRetry(id) {
    const t0 = nowMs();
    const p = payloadFor(id, t0);
    for (let tries = 1; ; tries++) {
        try {
            await q.enqueue(p);
            const t1 = nowMs();
            ledger.line('P', id, t0.toFixed(1), t1.toFixed(1), tries);
            acked++;
            return t1 - t0;
        } catch (e) {
            errors++; lastError = String(e?.message || e).slice(0, 200);
            if (nowMs() - t0 > 120e3) { ledger.line('F', id, t0.toFixed(1)); return null; }
            await sleep(Math.min(1000, 50 * tries));
        }
    }
}

if (cfg.mode === 'bulk') {
    const t0 = nowMs();
    const end = cfg.startId + cfg.count;
    const batch = cfg.batch || 2000;
    async function lane() {
        while (nextId < end) {
            const ids = []; for (let i = 0; i < batch && nextId < end; i++) ids.push(nextId++);
            const tb = nowMs();
            const ps = ids.map(id => payloadFor(id, tb));
            await q.enqueueBatch(ps);
            const ta = nowMs();
            for (const id of ids) ledger.line('P', id, tb.toFixed(1), ta.toFixed(1), 1);
            acked += ids.length;
        }
    }
    const tick = setInterval(() => out({ type: 'progress', acked }), 1000);
    await Promise.all(Array.from({ length: cfg.lanes || 4 }, lane));
    clearInterval(tick);
    out({ type: 'summary', acked, ms: nowMs() - t0, rate: acked / ((nowMs() - t0) / 1000) });
} else {
    const steps = [];
    let inflight = 0;
    const tick = setInterval(() => out({ type: 'progress', acked, inflight, errors, lastError }), 1000);
    for (const step of cfg.schedule) {
        const s = { rate: step.rate, sec: step.sec, sent: 0, acked: 0, lat: [], startMs: nowMs() };
        const tEnd = s.startMs + step.sec * 1000;
        while (nowMs() < tEnd) {
            const due = Math.floor(step.rate * (nowMs() - s.startMs) / 1000);
            while (s.sent < due && inflight < cfg.maxInFlight) {
                s.sent++; inflight++;
                enqueueWithRetry(nextId++).then(ms => { inflight--; if (ms != null) { s.acked++; if (s.lat.length < 200000) s.lat.push(ms); } });
            }
            await sleep(2);
        }
        s.endMs = nowMs();
        s.behind = Math.floor(step.rate * step.sec) - s.sent; // calls not even started because maxInFlight was reached
        steps.push(s);
    }
    while (inflight > 0) await sleep(10);
    clearInterval(tick);
    const pct = (a, p) => { if (!a.length) return null; const b = [...a].sort((x, y) => x - y); return Math.round(b[Math.min(b.length - 1, Math.ceil(p * b.length) - 1)] * 100) / 100; };
    out({ type: 'summary', acked, errors, lastError, steps: steps.map(s => ({ rate: s.rate, sec: s.sec, sent: s.sent, acked: s.acked, behind: s.behind,
        achieved: Math.round(s.sent / ((s.endMs - s.startMs) / 1000)), enqP50: pct(s.lat, 0.5), enqP99: pct(s.lat, 0.99), startMs: s.startMs, endMs: s.endMs })) });
}
ledger.close();
try { await Promise.race([q.close(), sleep(5000)]); } catch { /* */ }
process.exit(0);
