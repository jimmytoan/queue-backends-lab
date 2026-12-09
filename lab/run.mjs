// Matrix runner. Resumable: a cell with an ok record in results/<run>/runs.jsonl is skipped.
// Usage: node lab/run.mjs pilot|full [--only=<contestant>,...] [--scenarios=<s>,...] [--reps=N] [--dry]
import os from 'node:os';
import { runCell } from './scenario.mjs';
import { appendJsonl, readJsonl, save, environment, log, cleanAll, acquireLoadLock } from './util.mjs';

const CORE = ['pg18', 'pg19', 'redis', 'kafka'];
const ALL_SCEN = ['steady', 'burst', 'slow', 'drain-w1', 'drain-w4', 'drain-w16', 'drain-w64', 'ceiling', 'ceiling-w256', 'ceiling-p2', 'kill', 'crash', 'restart'];
/** Which contestant runs which scenario. Variants run only where they could change the answer. */
export const MATRIX = {
    pg18: ALL_SCEN, pg19: ALL_SCEN.filter(s => !['ceiling-w256', 'ceiling-p2'].includes(s)), redis: ALL_SCEN, kafka: ALL_SCEN,
    'pg18-4cpu': ['steady', 'drain-w16', 'drain-w64', 'ceiling', 'ceiling-w256'],
    'pg18-batch': ['drain-w16', 'drain-w64', 'ceiling', 'ceiling-w256'],
    'pg18-tx': ['steady', 'slow', 'drain-w16', 'ceiling', 'kill', 'crash'],
    'pg18-notify': ['steady', 'burst', 'ceiling'],
    'pg18-draft': ['kill'],
    valkey: ['steady', 'ceiling', 'crash'],
    'redis-default': ['crash'],
};

const mode = process.argv[2] || 'pilot';
const arg = k => process.argv.find(a => a.startsWith(`--${k}=`))?.split('=')[1];
const only = arg('only')?.split(','), scen = arg('scenarios')?.split(',');
const reps = Number(arg('reps') || (mode === 'full' ? 3 : 1));
// Cut-down full run (approved 9 Dec 2026): 3 repeats only for the cells the answer rests on, 1 for the rest.
const CUTDOWN_3X = ['ceiling', 'ceiling-w256', 'drain-w16', 'drain-w64', 'kill', 'crash'];
const cutdown = process.argv.includes('--cutdown');
const maxLoad = Number(arg('maxload') || 8);
const runDir = arg('dir') || mode;

const cells = [];
for (let rep = 1; rep <= reps; rep++) {
    for (const s of ALL_SCEN) {
        if (scen && !scen.includes(s)) continue;
        if (cutdown && rep > 1 && !CUTDOWN_3X.includes(s)) continue;
        // Rotate contestant order each repeat so no backend always runs first or last.
        const names = Object.keys(MATRIX).filter(n => MATRIX[n].includes(s) && (!only || only.includes(n)));
        const rot = names.map((_, i) => names[(i + rep - 1) % names.length]);
        for (const contestant of rot) cells.push({ contestant, scenario: s, rep });
    }
}
const done = new Set(readJsonl(runDir, 'runs.jsonl').filter(r => r.ok).map(r => r.cell));
const todo = cells.filter(c => !done.has(`${c.contestant}__${c.scenario}__r${c.rep}`));
log(`${mode}: ${cells.length} cells, ${cells.length - todo.length} already done, ${todo.length} to run`);
if (process.argv.includes('--dry')) { for (const c of todo) console.log(c.contestant, c.scenario, c.rep); process.exit(0); }

const release = await acquireLoadLock();
save(runDir, 'environment.json', environment());
for (const c of todo) {
    // Host-load gate: other work on this laptop (not only other labs) skews timings, so wait for a quiet host.
    for (let waited = 0; os.loadavg()[0] > maxLoad; waited++) {
        if (waited % 5 === 0) log(`host load ${os.loadavg()[0].toFixed(1)} > ${maxLoad}, waiting before ${c.contestant} ${c.scenario} r${c.rep}`);
        await new Promise(r => setTimeout(r, 60e3));
    }
    try {
        const { record } = await runCell({ runDir, scale: mode === 'full' ? 'full' : 'pilot', ...c });
        appendJsonl(runDir, 'runs.jsonl', record);
    } catch (e) {
        log(`cell ${c.contestant} ${c.scenario} r${c.rep} errored: ${e.message.slice(0, 500)}`);
        appendJsonl(runDir, 'errors.jsonl', { ...c, at: new Date().toISOString(), error: e.message.slice(0, 2000) });
        cleanAll();
    }
}
cleanAll();
release();
log('matrix finished');
