// Shared helpers: process execution, Docker lifecycle, statistics, result files, load lock.
import { spawnSync } from 'node:child_process';
import { mkdirSync, writeFileSync, readFileSync, existsSync, appendFileSync, unlinkSync } from 'node:fs';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';
import os from 'node:os';

export const ROOT = join(dirname(fileURLToPath(import.meta.url)), '..');
export const PREFIX = 'qlab-';
export const NET = 'qlab-net';
export const PASSWORD = 'lab'; // throwaway credential for loopback-only lab containers
export const CLIENT_IMAGE = 'qlab-client:1';
export const LOCK_FILE = '/Users/jimmynguyen/git/me/.lab-load.lock';
export const LAB_NAME = 'queue-backends-lab (B8)';

export const IMAGES = {
    pg18: 'postgres:18.7', pg19: 'postgres:19.0', redis: 'redis:8.12.0', valkey: 'valkey/valkey:9.2.0', kafka: 'apache/kafka:4.4.0',
};
/** Every server container (queue backend or app database) gets the same limits. */
export const LIMITS = { cpus: '2', memory: '2g' };

export function run(cmd, args, { input, allowFail = false, timeout = 3 * 3600e3 } = {}) {
    const t0 = performance.now();
    const r = spawnSync(cmd, args, { input, encoding: 'utf8', maxBuffer: 1 << 29, timeout });
    const ms = performance.now() - t0;
    if (r.status !== 0 && !allowFail) throw new Error(`${cmd} ${args.slice(0, 14).join(' ')} failed (${r.status}): ${(r.stderr || r.stdout || String(r.error || '')).slice(-2000)}`);
    return { ms, out: r.stdout || '', err: r.stderr || '', status: r.status };
}
export const docker = (args, opts) => run('docker', args, opts);
export const sleep = ms => new Promise(resolve => setTimeout(resolve, ms));
export const log = (...a) => console.log(new Date().toISOString().slice(11, 19), ...a);
/** Wall-clock milliseconds with sub-millisecond resolution; comparable across containers on one host. */
export const nowMs = () => performance.timeOrigin + performance.now();

export function ensureNet() { docker(['network', 'create', NET], { allowFail: true }); }
export function labContainers() {
    return docker(['ps', '-a', '--format', '{{.Names}}'], { allowFail: true }).out.split('\n').filter(n => n.startsWith(PREFIX));
}
export function labVolumes() {
    return docker(['volume', 'ls', '--format', '{{.Name}}'], { allowFail: true }).out.split('\n').filter(n => n.startsWith(PREFIX));
}
/** Remove every lab container and volume. Refuses to touch anything without the lab prefix. */
export function cleanAll() {
    const cs = labContainers(); if (cs.length) docker(['rm', '-f', ...cs], { allowFail: true });
    const vs = labVolumes(); if (vs.length) docker(['volume', 'rm', '-f', ...vs], { allowFail: true });
}

export function stats(values) {
    const a = Float64Array.from(values).sort(), n = a.length;
    if (!n) return { n: 0 };
    const q = p => a[Math.min(n - 1, Math.max(0, Math.ceil(p * n) - 1))];
    const r = x => Math.round(x * 100) / 100;
    let s = 0; for (const x of a) s += x;
    return { n, mean: r(s / n), p50: r(q(0.5)), p90: r(q(0.9)), p99: r(q(0.99)), p999: r(q(0.999)), max: r(a[n - 1]) };
}
export const median = values => stats(values).p50;

export function hostState() {
    const others = docker(['ps', '--format', '{{.Names}}'], { allowFail: true }).out.trim().split('\n').filter(n => n && !n.startsWith(PREFIX));
    return { at: new Date().toISOString(), loadavg: os.loadavg().map(x => Math.round(x * 100) / 100), otherContainers: others };
}
export function environment() {
    const d = docker(['version', '--format', '{{.Server.Version}} {{.Server.Os}}/{{.Server.Arch}}']).out.trim();
    const vm = docker(['info', '--format', '{{.NCPU}} CPUs, {{.MemTotal}} bytes']).out.trim();
    const digest = image => docker(['image', 'inspect', image, '--format', '{{.Id}}'], { allowFail: true }).out.trim();
    return {
        date: new Date().toISOString(),
        host: `${os.type()} ${os.release()} ${os.arch()}, ${os.cpus().length} cores (${os.cpus()[0].model}), ${Math.round(os.totalmem() / 2 ** 30)} GB`,
        docker: d, dockerVm: vm, node: process.version,
        images: Object.fromEntries(Object.entries({ ...IMAGES, client: CLIENT_IMAGE }).map(([k, i]) => [k, { image: i, id: digest(i) }])),
        limits: LIMITS,
    };
}

export const resultsDir = runDir => join(ROOT, 'results', runDir);
export function save(runDir, name, data) {
    const file = join(resultsDir(runDir), name);
    mkdirSync(dirname(file), { recursive: true });
    writeFileSync(file, typeof data === 'string' ? data : JSON.stringify(data, null, 1) + '\n');
    return file;
}
export function appendJsonl(runDir, name, obj) {
    mkdirSync(resultsDir(runDir), { recursive: true });
    appendFileSync(join(resultsDir(runDir), name), JSON.stringify(obj) + '\n');
}
export function readJsonl(runDir, name) {
    const f = join(resultsDir(runDir), name);
    return existsSync(f) ? readFileSync(f, 'utf8').split('\n').filter(Boolean).map(l => JSON.parse(l)) : [];
}

/**
 * Load coordination with other lab sessions sharing this Docker. Waits while another lab holds the lock,
 * then writes ours. Returns a release function.
 */
export async function acquireLoadLock({ maxWaitMin = 24 * 60 } = {}) {
    const t0 = Date.now();
    for (;;) {
        if (!existsSync(LOCK_FILE)) break;
        const body = readFileSync(LOCK_FILE, 'utf8');
        if (body.startsWith(LAB_NAME)) { log('lock already ours:', body.trim()); break; }
        if (Date.now() - t0 > maxWaitMin * 60e3) throw new Error('gave up waiting for load lock: ' + body);
        log('load lock held by another lab, waiting:', body.trim().slice(0, 120));
        await sleep(60e3);
    }
    writeFileSync(LOCK_FILE, `${LAB_NAME} started ${new Date().toISOString()} pid ${process.pid}\n`);
    const release = () => { try { if (readFileSync(LOCK_FILE, 'utf8').startsWith(LAB_NAME)) unlinkSync(LOCK_FILE); } catch { /* gone */ } };
    process.on('exit', release);
    for (const sig of ['SIGINT', 'SIGTERM']) process.on(sig, () => { release(); process.exit(130); });
    return release;
}

/** Detects a suspended host (laptop sleep) during a measurement; such a run is invalid. */
export function stallWatch() {
    const wall0 = Date.now(), mono0 = performance.now();
    let last = mono0, lastWall = wall0, maxGap = 0;
    const timer = setInterval(() => { const n = performance.now(), w = Date.now(); maxGap = Math.max(maxGap, n - last - 100, w - lastWall - 100); last = n; lastWall = w; }, 100);
    return { stop() { clearInterval(timer); const wallSkewMs = Math.round((Date.now() - wall0) - (performance.now() - mono0)); const maxLoopGapMs = Math.round(maxGap);
        return { maxLoopGapMs, wallSkewMs, suspect: maxLoopGapMs > 2000 || Math.abs(wallSkewMs) > 1000 }; } };
}
