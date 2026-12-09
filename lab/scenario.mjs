// Runs one cell: one contestant, one scenario, one repeat. Fresh containers and volumes every time.
import { spawn, execFile } from 'node:child_process';
import { mkdirSync, rmSync } from 'node:fs';
import { join } from 'node:path';
import { CLIENT_IMAGE, NET, ROOT, cleanAll, docker, log, nowMs, sleep, stats, resultsDir, save, hostState, stallWatch } from './util.mjs';
import { CONTESTANTS, startStack, crashBroker, diskKb, queueSize, hostResultsClient, waitKafkaGroup } from './stack.mjs';
import { audit } from './ledger.mjs';
import { LEASE_SECONDS } from './backends/pg.mjs';
import { CLAIM_IDLE_MS } from './backends/redis.mjs';

const repeat = (steps, n) => Array.from({ length: n }, () => steps).flat();

/** Scenario definitions. `scale` shortens durations and backlogs for the pilot. */
export function scenarios(scale = 'pilot') {
    const s = scale === 'full' ? { sec: 1, preload: 1_000_000, stepSec: 30, steadySec: 300 } : { sec: 1, preload: 50_000, stepSec: 10, steadySec: 60 };
    const drain = w => ({ work: 'none', preload: s.preload, procs: Math.min(4, w), conc: Math.max(1, w / Math.min(4, w)) });
    return {
        steady: { work: 'fast', procs: 4, conc: 4, schedule: [{ rate: 500, sec: s.steadySec }] },
        burst: { work: 'fast', procs: 4, conc: 4, schedule: repeat([{ rate: 200, sec: 15 }, { rate: 2000, sec: 5 }], scale === 'full' ? 10 : 3) },
        slow: { work: 'slow', procs: 4, conc: 4, schedule: [{ rate: 100, sec: s.steadySec }] },
        'drain-w1': drain(1), 'drain-w4': drain(4), 'drain-w16': drain(16), 'drain-w64': drain(64),
        ceiling: { work: 'none', procs: 4, conc: 16, maxInFlight: 1024, producerConns: 64,
            schedule: [500, 1000, 2000, 4000, 8000, 16000, 32000].map(rate => ({ rate, sec: s.stepSec })) },
        'ceiling-w256': { work: 'none', procs: 8, conc: 32, maxInFlight: 2048, producerConns: 64,
            schedule: [2000, 4000, 8000, 16000, 32000, 64000].map(rate => ({ rate, sec: s.stepSec })) },
        'ceiling-p2': { work: 'none', procs: 8, conc: 32, producers: 2, maxInFlight: 1024, producerConns: 64,
            schedule: [2000, 4000, 8000, 16000, 32000, 64000].map(rate => ({ rate, sec: s.stepSec })) },
        kill: { work: 'medium', procs: 4, conc: 4, schedule: [{ rate: 100, sec: 60 }], kills: [{ atSec: 20, proc: 0 }, { atSec: 40, proc: 1 }] },
        crash: { work: 'medium', procs: 4, conc: 4, schedule: [{ rate: 100, sec: 60 }], crashAtSec: 20 },
        restart: { work: 'medium', procs: 4, conc: 4, schedule: [{ rate: 100, sec: 60 }], crashAtSec: 20, graceful: true },
    };
}

function spawnClient(name, script, cfg, ledgerDir, onMsg) {
    const p = spawn('docker', ['run', '--rm', '--name', `qlab-${name}`, '--network', NET, '-v', `${join(ROOT, 'lab')}:/app/lab:ro`,
        '-v', `${ledgerDir}:/ledger`, '-e', `QCFG=${JSON.stringify(cfg)}`, CLIENT_IMAGE, 'node', `lab/${script}`], { stdio: ['ignore', 'pipe', 'pipe'] });
    let buf = '', err = '';
    p.stdout.on('data', d => { buf += d; let i; while ((i = buf.indexOf('\n')) >= 0) { const l = buf.slice(0, i); buf = buf.slice(i + 1); try { onMsg(JSON.parse(l)); } catch { /* not json */ } } });
    p.stderr.on('data', d => { err = (err + d).slice(-4000); });
    p.exited = new Promise(res => p.on('exit', code => res({ code, err })));
    return p;
}

/** Samples CPU and memory of every lab container every 2 s, without blocking. */
function sampler() {
    const samples = []; let busy = false;
    const t = setInterval(() => {
        if (busy) return; busy = true;
        execFile('docker', ['stats', '--no-stream', '--format', '{{.Name}}|{{.CPUPerc}}|{{.MemUsage}}'], (e, out) => {
            busy = false; if (e) return;
            const at = nowMs();
            for (const l of out.split('\n')) {
                const [name, cpu, mem] = l.split('|'); if (!name?.startsWith('qlab-')) continue;
                const m = /([\d.]+)\s*([KMG]i?B)/.exec(mem || ''); const mult = { KiB: 1 / 1024, MiB: 1, GiB: 1024, kB: 1 / 1000, MB: 1, GB: 1000 }[m?.[2]] ?? 1;
                samples.push({ at, name: name.slice(5), cpu: parseFloat(cpu), memMiB: m ? Number(m[1]) * mult : null });
            }
        });
    }, 2000);
    return {
        stop() {
            clearInterval(t);
            const role = n => n === 'broker' || n === 'appdb' ? n : n.startsWith('w') ? 'workers' : n.startsWith('p') ? 'producer' : 'other';
            const byRole = {};
            const atGroups = new Map();
            for (const s of samples) { const k = `${s.at}|${role(s.name)}`; const g = atGroups.get(k) || { role: role(s.name), cpu: 0, mem: 0 }; g.cpu += s.cpu || 0; g.mem += s.memMiB || 0; atGroups.set(k, g); }
            for (const g of atGroups.values()) { const r = byRole[g.role] ||= { cpu: [], mem: [] }; r.cpu.push(g.cpu); r.mem.push(g.mem); }
            return Object.fromEntries(Object.entries(byRole).map(([k, v]) => [k, { cpuPctMean: stats(v.cpu).mean, cpuPctP90: stats(v.cpu).p90, cpuPctMax: stats(v.cpu).max, memMiBMax: stats(v.mem).max, samples: v.cpu.length }]));
        },
    };
}

async function fetchRows(c, sql) {
    const cl = await hostResultsClient(c);
    try { return (await cl.query(sql)).rows; } finally { await cl.end(); }
}
async function countResults(c) {
    try { return Number((await fetchRows(c, 'select count(*)::int n from results'))[0].n); } catch { return null; }
}

/**
 * @param opts {runDir, contestant, scenario, rep, scale, fault, overrides}
 */
export async function runCell({ runDir, contestant, scenario, rep = 1, scale = 'pilot', fault = null, overrides = {}, keepLedger = false }) {
    const c = CONTESTANTS[contestant];
    const sc = { ...scenarios(scale)[scenario], ...overrides };
    const cellId = `${contestant}__${scenario}__r${rep}${fault ? '__' + fault : ''}`;
    const ledgerDir = join(resultsDir(runDir), 'ledger', cellId);
    rmSync(ledgerDir, { recursive: true, force: true }); mkdirSync(ledgerDir, { recursive: true });
    const host0 = hostState(), stall = stallWatch(), t0 = Date.now();
    log(`cell ${cellId}: starting`);
    cleanAll();
    const urls = await startStack(c);
    const base = { kind: c.kind, variant: c.variant || {}, ...urls };
    const disk = { start: diskKb(c) };
    const timeline = { setupMs: Date.now() - t0 };
    const notes = [];

    // Backlog preload, before any worker runs.
    let preload = null, target = 0;
    if (sc.preload) {
        await new Promise((resolve, reject) => {
            const p = spawnClient('p0', 'producer.mjs', { ...base, name: 'p0', mode: 'bulk', startId: 1, count: sc.preload, batch: c.kind === 'redis' ? 1000 : 2000, lanes: 4 }, ledgerDir,
                m => { if (m.type === 'summary') preload = m; });
            p.exited.then(({ code, err }) => code === 0 ? resolve() : reject(new Error('preload failed: ' + err)));
        });
        target = preload.acked;
        disk.afterPreload = diskKb(c);
        disk.queueAfterPreload = await queueSize(c);
        log(`  preloaded ${preload.acked} jobs at ${Math.round(preload.rate)}/s`);
    }

    const samp = sampler();
    const workers = new Map(); const progress = new Map(); let workerSeq = 0;
    const startWorker = () => new Promise((resolve) => {
        const name = `w${++workerSeq}`;
        const p = spawnClient(name, 'worker.mjs', { ...base, name, concurrency: sc.conc, work: sc.work, fault }, ledgerDir, m => {
            if (m.type === 'ready') resolve(name);
            else if (m.type === 'progress') progress.set(name, m);
            else if (m.type === 'note' && notes.length < 5) notes.push(m);
        });
        workers.set(name, p);
        p.exited.then(({ code, err }) => { if (code !== 0 && code !== 137 && code !== 143) log(`  worker ${name} exited ${code}: ${err.slice(-300)}`); resolve(name); });
    });
    const tw = nowMs();
    await Promise.all(Array.from({ length: sc.procs }, startWorker));
    if (c.kind === 'kafka') timeline.kafkaGroupStableMs = await waitKafkaGroup(sc.procs);
    const workersReadyMs = nowMs();
    timeline.workersStartMs = Math.round(workersReadyMs - tw);

    const events = [];
    let producerSummary = null;
    if (sc.schedule) {
        // One producer by default; `producers: n` splits the offered rate over n producer containers with
        // disjoint job id ranges, to check whether the producer is what limits a ceiling.
        const np = sc.producers || 1;
        const ready = [], summaries = [];
        const prodDone = Promise.all(Array.from({ length: np }, (_, i) => new Promise((resolve, reject) => {
            const name = `p${i + 1}`;
            const schedule = sc.schedule.map(x => ({ rate: x.rate / np, sec: x.sec }));
            const p = spawnClient(name, 'producer.mjs', { ...base, name, mode: 'stream', startId: 1 + i * 1_000_000_000, schedule, maxInFlight: sc.maxInFlight || 256, producerConns: sc.producerConns || 32 }, ledgerDir,
                m => { if (m.type === 'ready') ready.push(nowMs()); else if (m.type === 'summary') summaries.push(m); });
            p.exited.then(({ code, err }) => code === 0 ? resolve() : reject(new Error('producer failed: ' + err)));
        })));
        while (ready.length < np) await sleep(20);
        const timers = [];
        for (const k of sc.kills || []) timers.push(sleep(k.atSec * 1000).then(async () => {
            const victim = [...workers.keys()][k.proc];
            const ev = { type: 'kill', worker: victim, startMs: nowMs() };
            docker(['kill', '--signal', 'KILL', `qlab-${victim}`], { allowFail: true });
            ev.endMs = nowMs(); events.push(ev);
            log(`  SIGKILL ${victim}`);
            await sleep(2000); await startWorker(); // the orchestrator replaces it, as a supervisor would
        }));
        if (sc.crashAtSec) timers.push(sleep(sc.crashAtSec * 1000).then(async () => {
            log(`  ${sc.graceful ? 'restarting' : 'crashing'} broker`); const ev = await crashBroker(c, { graceful: !!sc.graceful }); events.push(ev); log(`  broker back after ${Math.round(ev.endMs - ev.startMs)} ms`);
        }));
        await prodDone; await Promise.all(timers);
        const pct99 = (a) => a.filter(x => x != null).reduce((m, x) => Math.max(m, x), null);
        producerSummary = summaries.length === 1 ? summaries[0] : {
            acked: summaries.reduce((a, s) => a + s.acked, 0), errors: summaries.reduce((a, s) => a + s.errors, 0),
            steps: summaries[0].steps.map((_, k) => {
                const ss = summaries.map(s => s.steps[k]);
                return { rate: ss.reduce((a, x) => a + x.rate, 0), sec: ss[0].sec, sent: ss.reduce((a, x) => a + x.sent, 0), acked: ss.reduce((a, x) => a + x.acked, 0),
                    behind: ss.reduce((a, x) => a + x.behind, 0), achieved: ss.reduce((a, x) => a + x.achieved, 0),
                    enqP50: pct99(ss.map(x => x.enqP50)), enqP99: pct99(ss.map(x => x.enqP99)), // the worse producer
                    startMs: Math.min(...ss.map(x => x.startMs)), endMs: Math.max(...ss.map(x => x.endMs)) };
            }),
        };
        target = producerSummary.acked;
    }
    const producerDoneMs = nowMs();
    disk.peak = diskKb(c);

    // Wait until every acknowledged job has a result, or nothing has moved for longer than any redelivery timeout.
    const idleLimitMs = Math.max(LEASE_SECONDS * 1000, CLAIM_IDLE_MS, 45000) + 45000;
    let lastCount = -1, lastMove = Date.now(), timedOut = false;
    for (;;) {
        const n = await countResults(c);
        if (n != null && n !== lastCount) { lastCount = n; lastMove = Date.now(); }
        if (n != null && n >= target) break;
        if (Date.now() - lastMove > idleLimitMs) { timedOut = true; break; }
        await sleep(1000);
    }
    const drainedMs = nowMs();
    await sleep(1500); // let in-flight acks land
    const resources = samp.stop();
    disk.end = diskKb(c);
    if (c.kind !== 'pg') disk.appdbEnd = diskKb(c, 'qlab-appdb');
    let queueEnd = null; try { queueEnd = await queueSize(c); } catch (e) { queueEnd = { error: String(e.message) }; }

    docker(['stop', '-t', '20', ...[...workers.keys()].map(n => `qlab-${n}`)], { allowFail: true });
    await Promise.all([...workers.values()].map(p => Promise.race([p.exited, sleep(25000)])));
    const workerErrors = [...progress.values()].reduce((s, m) => s + (m.errors || 0), 0);
    const lastErrors = [...new Set([...progress.values()].map(m => m.lastError).filter(Boolean))].slice(0, 3);

    const results = await fetchRows(c, 'select job_id, result, worker, enq_ms, done_ms from results');
    const executions = await fetchRows(c, 'select job_id, worker, at_ms from executions');
    const timeoutMs = c.kind === 'redis' ? CLAIM_IDLE_MS : c.kind === 'kafka' ? 45000 : LEASE_SECONDS * 1000;
    const a = audit({ ledgerDir, results, executions, events, timeoutMs });

    // Throughput and latency.
    const doneTimes = results.map(r => r.done_ms).sort((x, y) => x - y);
    const throughput = {};
    if (sc.preload) {
        throughput.bulkEnqueuePerSec = Math.round(preload.rate);
        // First to last completion, so worker start-up and Kafka group joins are not counted.
        const span = doneTimes[doneTimes.length - 1] - doneTimes[0];
        throughput.drainPerSec = Math.round(results.length / (span / 1000));
        throughput.drainSec = Math.round(span / 100) / 10;
        throughput.drainFromWorkerStartSec = Math.round((doneTimes[doneTimes.length - 1] - tw) / 100) / 10;
    }
    if (producerSummary) {
        throughput.steps = producerSummary.steps.map(s => {
            const inStep = results.filter(r => r.enq_ms >= s.startMs && r.enq_ms < s.endMs);
            const doneIn = doneTimes.filter(t => t >= s.startMs && t < s.endMs).length;
            const l = stats(inStep.map(r => r.done_ms - r.enq_ms));
            return { offered: s.rate, sec: s.sec, enqueuedPerSec: s.achieved, behind: s.behind, completedPerSec: Math.round(doneIn / s.sec),
                enqP50: s.enqP50, enqP99: s.enqP99, e2eP50: l.p50, e2eP99: l.p99, e2eMax: l.max };
        });
        throughput.enqueueErrors = producerSummary.errors;
    }
    const perSec = new Map();
    for (const r of results) { const k = Math.floor((r.enq_ms - (producerSummary?.steps[0].startMs ?? workersReadyMs)) / 1000); const a2 = perSec.get(k) || []; a2.push(r.done_ms - r.enq_ms); perSec.set(k, a2); }
    const series = [...perSec.entries()].sort((x, y) => x[0] - y[0]).map(([sec, l]) => ({ sec, n: l.length, p50: stats(l).p50, p99: stats(l).p99 }));

    const st = stall.stop();
    const { lostSet, wrongSet, selfTestMarkers, ...auditSummary } = a;
    const record = {
        cell: cellId, runDir, contestant, label: c.label, scenario, rep, scale, fault, at: new Date().toISOString(),
        ok: !timedOut && !st.suspect, timedOut, stall: st, wallSec: Math.round((Date.now() - t0) / 1000),
        config: { work: sc.work, procs: sc.procs, concurrency: sc.conc, workers: sc.procs * sc.conc, preload: sc.preload || 0, schedule: sc.schedule, producers: sc.producers || 1, kills: sc.kills, crashAtSec: sc.crashAtSec, graceful: sc.graceful },
        timeline: { ...timeline, producerToDrainedMs: Math.round(drainedMs - producerDoneMs) },
        audit: { ...auditSummary, selfTest: { dropped: selfTestMarkers.dropped, forcedDup: selfTestMarkers.forcedDup } },
        throughput, resources, disk, queueEnd, preloadQueue: disk.queueAfterPreload, workerErrors, lastErrors, notes, host: { before: host0, after: hostState() },
    };
    save(runDir, `cells/${cellId}.json`, { ...record, series });
    if (!keepLedger) rmSync(ledgerDir, { recursive: true, force: true });
    cleanAll();
    log(`cell ${cellId}: done in ${record.wallSec}s, produced ${a.produced}, lost ${a.lost}, dup ${a.duplicates.jobs} (unexplained ${a.duplicates.unexplained}), p99 ${a.latencyMs.p99} ms`);
    return { record, audit: a };
}
