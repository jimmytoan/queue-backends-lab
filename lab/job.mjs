// The one job workload every backend runs. Everything about a job is derived from its id, so the ledger
// can recompute the expected payload, work time and result without trusting any backend.
import { createHash } from 'node:crypto';
import { writeSync, openSync, closeSync } from 'node:fs';

const TEMPLATES = ['welcome', 'receipt', 'password_reset', 'weekly_digest', 'invoice_due'];
const PLANS = ['free', 'pro', 'team'];

/** Deterministic uniform [0,1) from an id and a salt. */
export function unit(id, salt) {
    const h = createHash('sha1').update(`${salt}:${id}`).digest();
    return h.readUInt32BE(0) / 2 ** 32;
}

/** Small JSON payload, about 200 bytes, like a typical "send this email" job. */
export function payloadFor(id, enqMs) {
    const u = Math.floor(unit(id, 'user') * 1e6);
    return {
        id, type: 'send_email', user_id: u, template: TEMPLATES[id % TEMPLATES.length],
        vars: { name: `user${u}`, plan: PLANS[u % 3], locale: 'en-GB', order_ref: `ORD-${(id * 7919) % 1e8}` },
        enq_ms: enqMs,
    };
}
export const expectedResult = p => createHash('sha256').update(`${p.id}:${p.user_id}:${p.template}:${p.vars.order_ref}`).digest('hex').slice(0, 16);
export const expectedResultForId = id => expectedResult(payloadFor(id, 0));

/**
 * Simulated work, as a sleep (an I/O-bound job: an HTTP call, an email API). Profiles:
 *  none  0 ms (measures the queue itself)
 *  fast  log-normal, median 5 ms, sigma 0.5 (p99 about 16 ms)
 *  slow  as fast, but 2% of jobs take 3,000 ms (a slow third-party call)
 *  medium log-normal, median 100 ms, sigma 0.3 (used when killing workers, so jobs are in flight)
 */
export function workMs(id, profile) {
    if (profile === 'none') return 0;
    const u1 = Math.max(unit(id, 'w1'), 1e-12), u2 = unit(id, 'w2');
    const z = Math.sqrt(-2 * Math.log(u1)) * Math.cos(2 * Math.PI * u2);
    if (profile === 'medium') return 100 * Math.exp(0.3 * z); // failure scenarios: long enough to die mid-job
    const fast = 5 * Math.exp(0.5 * z);
    if (profile === 'slow' && unit(id, 'slow') < 0.02) return 3000;
    return fast;
}

/**
 * Append-only ledger file written with one write(2) per line, so a SIGKILL never loses a line that the
 * process got past. Lines: "<tag> <jobId> <ms> [extra]".
 */
export class Ledger {
    constructor(path) { this.fd = openSync(path, 'a'); }
    line(...parts) { writeSync(this.fd, parts.join(' ') + '\n'); }
    close() { try { closeSync(this.fd); } catch { /* already closed */ } }
}
