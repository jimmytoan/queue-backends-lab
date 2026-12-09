// Self-test: proves the ledger catches what it claims to catch before any timed run.
//   Part A (no Docker): audit() on hand-written ledgers with known loss, wrong results, phantoms and
//          duplicates of each class.
//   Part B (Docker, light load): on each queue kind, a correct worker must show zero loss and zero
//          unexplained duplicates; deliberately faulty workers must be caught job by job; a SIGKILLed
//          worker must lose nothing.
// Usage: node lab/selftest.mjs [--quick]   (--quick = part A plus pg18 only)
import { mkdtempSync, writeFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { audit } from './ledger.mjs';
import { expectedResultForId } from './job.mjs';
import { runCell } from './scenario.mjs';
import { save, log, cleanAll } from './util.mjs';

const checks = [];
const check = (name, ok, detail = '') => { checks.push({ name, ok: !!ok, detail }); log(`${ok ? 'PASS' : 'FAIL'} ${name}${detail ? ' (' + detail + ')' : ''}`); };
const sameSet = (a, b) => a.length === b.length && new Set([...a, ...b]).size === a.length;

// ---------- Part A: synthetic ledgers ----------
{
    const dir = mkdtempSync(join(tmpdir(), 'qlab-st-'));
    const P = ids => ids.map(id => `P ${id} ${1000 + id} ${1001 + id} 1`).join('\n') + '\n';
    writeFileSync(join(dir, 'p-p1.log'), P([1, 2, 3, 4, 5, 6, 7, 8]));
    writeFileSync(join(dir, 'w-w1.log'), [
        'D 1 2000', 'K 1 2010', 'D 2 2000', 'K 2 2010', 'D 3 2000', 'K 3 2010', // clean
        'D 4 2000', 'K 4 2010', 'D 4 2020', 'K 4 2030',                         // duplicate, no failure: unexplained
        'D 5 3000',                                                             // in flight on w1 when killed at 3500
        'D 6 2000', 'K 6 2010', 'D 6 40000', 'K 6 40010',                       // second delivery 38 s later: timeout
        'D 8 2000', 'K 8 2010',
    ].join('\n') + '\n');
    writeFileSync(join(dir, 'w-w2.log'), ['D 5 33500', 'K 5 33510'].join('\n') + '\n');
    const r = (id, extra = {}) => ({ job_id: id, result: expectedResultForId(id), worker: 'w1', enq_ms: 1000 + id, done_ms: 2010, ...extra });
    const results = [r(1), r(2), r(3, { result: 'wrong' }), r(4), r(5, { worker: 'w2', done_ms: 33510 }), r(6), r(99)]; // 7 and 8 missing; 99 phantom
    const ex = (id, at, worker = 'w1') => ({ job_id: id, worker, at_ms: at });
    const executions = [ex(1, 2010), ex(2, 2010), ex(3, 2010), ex(4, 2010), ex(4, 2030), ex(5, 33510, 'w2'), ex(6, 2010), ex(6, 40010), ex(99, 2010)];
    const a = audit({ ledgerDir: dir, results, executions, events: [], timeoutMs: 30000 });
    const k = audit({ ledgerDir: dir, results, executions, events: [{ type: 'kill', worker: 'w1', startMs: 3500, endMs: 3600 }], timeoutMs: 30000 });
    check('A1 lost jobs found exactly', sameSet(a.lostSet, [7, 8]), `lost=${a.lostSet}`);
    check('A2 wrong result found', sameSet(a.wrongSet, [3]));
    check('A3 phantom result found', a.phantom === 1);
    check('A4 duplicate with no failure is unexplained', a.duplicates.unexplained === 1 && a.duplicates.unexplainedIds[0] === 4);
    check('A5 late redelivery classified as timeout', a.duplicates.timeout === 1);
    check('A6 job in flight on killed worker counted and redelivered', k.failures[0].inflight === 1 && k.failures[0].neverDone === 0 && k.failures[0].redeliveredAfterMs.p50 === 29900);
    check('A7 audit not clean', a.clean === false);
    // A duplicate that straddles a kill is explained.
    const b = audit({ ledgerDir: dir, results, executions, events: [{ type: 'kill', worker: 'w1', startMs: 2015, endMs: 2016 }], timeoutMs: 30000 });
    check('A8 duplicate across a failure is explained', b.duplicates.failure >= 1 && !b.duplicates.unexplainedIds.includes(4));
    rmSync(dir, { recursive: true, force: true });
}

// ---------- Part B: real backends ----------
const quick = process.argv.includes('--quick');
const kindsArg = process.argv.find(a => a.startsWith('--kinds='))?.split('=')[1]?.split(',');
const kinds = kindsArg || (quick ? ['pg18'] : ['pg18', 'pg18-tx', 'redis', 'kafka']);
const light = { schedule: [{ rate: 200, sec: 10 }] };
for (const k of kinds) {
    const run = (fault, extra = {}, scenario = 'steady') => runCell({ runDir: 'selftest', contestant: k, scenario, fault, overrides: { ...light, ...extra } });
    {
        const { audit: a } = await run(null);
        check(`B ${k} correct worker: every job done once, audit clean`, a.clean && a.lost === 0 && a.completed === a.produced && a.duplicates.jobs === 0,
            `produced=${a.produced} completed=${a.completed} dup=${a.duplicates.jobs}`);
    }
    {
        const { audit: a } = await run('lossy');
        check(`B ${k} lossy worker caught job by job`, a.lost > 0 && sameSet(a.lostSet, a.selfTestMarkers.droppedSet) && !a.clean,
            `dropped=${a.selfTestMarkers.dropped} lost=${a.lost}`);
    }
    {
        const { audit: a } = await run('dup');
        const forced = new Set(a.selfTestMarkers.forcedDupSet);
        check(`B ${k} duplicating worker caught as unexplained`, a.duplicates.unexplained === forced.size && forced.size > 0 && a.duplicates.unexplainedIds.every(id => forced.has(id)),
            `forced=${forced.size} unexplained=${a.duplicates.unexplained}`);
    }
    {
        const { audit: a } = await run('corrupt');
        const expected = [...Array(a.produced).keys()].map(i => i + 1).filter(id => id % 100 === 21);
        check(`B ${k} corrupting worker caught`, sameSet(a.wrongSet, expected) && expected.length > 0, `wrong=${a.wrongResult}`);
    }
    {
        const { audit: a } = await run(null, { schedule: [{ rate: 100, sec: 30 }], kills: [{ atSec: 10, proc: 0 }] }, 'kill');
        const f = a.failures[0] || {};
        check(`B ${k} SIGKILL mid-job: nothing lost, extra executions explained`, a.lost === 0 && a.duplicates.unexplained === 0 && f.inflight > 0 && f.neverDone === 0,
            `inflight=${f.inflight} redelivered p50=${f.redeliveredAfterMs?.p50} ms dupJobs=${a.duplicates.jobs}`);
    }
}
cleanAll();
const failed = checks.filter(c => !c.ok);
save('selftest', kindsArg ? `selftest-${kindsArg.join('-')}.json` : 'selftest.json', { at: new Date().toISOString(), passed: checks.length - failed.length, total: checks.length, checks });
log(`${checks.length - failed.length}/${checks.length} checks pass`);
process.exit(failed.length ? 1 : 0);
