// Job-by-job audit. Inputs: producer ledgers (what was acknowledged as enqueued), worker ledgers
// (deliveries, completions, self-test fault markers), failure events, and the results and executions
// tables. Every acknowledged job must have exactly one correct result row. Every extra execution must be
// explained by a failure (a killed worker or a crashed broker between the first delivery and the last
// execution) or by a timeout redelivery; anything else is "unexplained".
import { readdirSync, readFileSync, existsSync } from 'node:fs';
import { join } from 'node:path';
import { expectedResultForId } from './job.mjs';
import { stats } from './util.mjs';

function readLines(file) { return existsSync(file) ? readFileSync(file, 'utf8').split('\n').filter(Boolean) : []; }

export function readLedgers(dir) {
    const produced = new Map(), failedEnqueue = new Set(), deliveries = new Map(), acks = new Map(), dropped = new Set(), forcedDup = new Set();
    for (const f of readdirSync(dir)) {
        if (f.startsWith('p-')) {
            for (const l of readLines(join(dir, f))) {
                const [tag, id, t0, t1, tries] = l.split(' ');
                if (tag === 'P') produced.set(Number(id), { t0: Number(t0), t1: Number(t1), tries: Number(tries) });
                else if (tag === 'F') failedEnqueue.add(Number(id));
            }
        } else if (f.startsWith('w-')) {
            const worker = f.slice(2, -4);
            for (const l of readLines(join(dir, f))) {
                const [tag, idS, tS] = l.split(' '); const id = Number(idS), t = Number(tS);
                if (tag === 'D') { let a = deliveries.get(id); if (!a) deliveries.set(id, a = []); a.push({ worker, t }); }
                else if (tag === 'K') { let a = acks.get(id); if (!a) acks.set(id, a = []); a.push({ worker, t }); }
                else if (tag === 'X') dropped.add(id);
                else if (tag === 'Y') forcedDup.add(id);
            }
        }
    }
    for (const a of deliveries.values()) a.sort((x, y) => x.t - y.t);
    return { produced, failedEnqueue, deliveries, acks, dropped, forcedDup };
}

/**
 * @param results     [{job_id, result, worker, enq_ms, done_ms}]
 * @param executions  [{job_id, worker, at_ms}]
 * @param events      [{type: 'kill'|'crash', worker?, startMs, endMs}]
 */
export function audit({ ledgerDir, results, executions, events = [], timeoutMs = 30000 }) {
    const L = readLedgers(ledgerDir);
    const res = new Map(results.map(r => [Number(r.job_id), r]));
    const ex = new Map();
    for (const e of executions) { const id = Number(e.job_id); let a = ex.get(id); if (!a) ex.set(id, a = []); a.push({ worker: e.worker, t: Number(e.at_ms) }); }
    for (const a of ex.values()) a.sort((x, y) => x.t - y.t);

    const lost = [], wrong = [], phantom = [], enqueuedDespiteError = [];
    for (const id of L.produced.keys()) if (!res.has(id)) lost.push(id);
    for (const [id, r] of res) {
        if (r.result !== expectedResultForId(id)) wrong.push(id);
        if (!L.produced.has(id)) (L.failedEnqueue.has(id) ? enqueuedDespiteError : phantom).push(id);
    }

    const dup = { jobs: 0, extraExecutions: 0, failure: 0, timeout: 0, unexplained: 0, unexplainedIds: [] };
    for (const [id, a] of ex) {
        if (a.length < 2) continue;
        dup.jobs++; dup.extraExecutions += a.length - 1;
        const d = L.deliveries.get(id) || [];
        const first = Math.min(d[0]?.t ?? Infinity, a[0].t), last = a[a.length - 1].t;
        if (events.some(e => e.startMs >= first - 2000 && e.startMs <= last)) dup.failure++;
        else if (d.length > 1 && d[d.length - 1].t - d[0].t >= timeoutMs - 1000) dup.timeout++;
        else { dup.unexplained++; if (dup.unexplainedIds.length < 20) dup.unexplainedIds.push(id); }
    }

    let redeliveredJobs = 0, extraDeliveries = 0;
    for (const d of L.deliveries.values()) if (d.length > 1) { redeliveredJobs++; extraDeliveries += d.length - 1; }

    // Jobs in flight when a failure hit, and how long until they were completed by someone.
    // Kill: a job is in flight if the killed worker took it and never acknowledged it (a dead process
    // acknowledges nothing), and delays count from when `docker kill` returned. Crash/restart: a job is in
    // flight if it was delivered before the failure and not acknowledged before it.
    const failures = events.map(e => {
        const ref = e.type === 'kill' ? e.endMs : e.startMs;
        const inflight = [];
        for (const [id, d] of L.deliveries) {
            if (e.type === 'kill') {
                if (!d.some(x => x.worker === e.worker && x.t <= ref)) continue;
                if (!(L.acks.get(id) || []).some(k => k.worker === e.worker)) inflight.push(id);
            } else {
                if (!d.some(x => x.t <= ref)) continue;
                if (!(L.acks.get(id) || []).some(k => k.t <= ref)) inflight.push(id);
            }
        }
        const delays = [], redeliveryDelays = [];
        let neverDone = 0;
        for (const id of inflight) {
            const r = res.get(id);
            if (!r) { neverDone++; continue; }
            if (r.done_ms > ref) delays.push(r.done_ms - ref);
            const next = (L.deliveries.get(id) || []).find(x => x.t > ref && (e.type !== 'kill' || x.worker !== e.worker));
            if (next) redeliveryDelays.push(next.t - ref);
        }
        return { ...e, inflight: inflight.length, neverDone, completedAfterMs: stats(delays), redeliveredAfterMs: stats(redeliveryDelays) };
    });

    const lat = []; for (const r of res.values()) if (L.produced.has(Number(r.job_id))) lat.push(r.done_ms - r.enq_ms);
    const droppedIds = [...L.dropped], forcedDupIds = [...L.forcedDup];
    return {
        produced: L.produced.size, failedEnqueue: L.failedEnqueue.size, completed: res.size,
        lost: lost.length, lostIds: lost.slice(0, 20), lostSet: lost,
        wrongResult: wrong.length, wrongIds: wrong.slice(0, 20), wrongSet: wrong,
        phantom: phantom.length, enqueuedDespiteError: enqueuedDespiteError.length,
        duplicates: dup, redeliveredJobs, extraDeliveries,
        failures, latencyMs: stats(lat),
        selfTestMarkers: { dropped: droppedIds.length, forcedDup: forcedDupIds.length, droppedSet: droppedIds, forcedDupSet: forcedDupIds },
        clean: lost.length === 0 && wrong.length === 0 && phantom.length === 0 && dup.unexplained === 0,
    };
}
