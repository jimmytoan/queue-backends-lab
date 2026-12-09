// Builds results/<run>/SUMMARY.md from runs.jsonl. Medians across repeats where there are several.
// Usage: node lab/report.mjs [pilot|full]
import { readJsonl, save, median } from './util.mjs';

const runDir = process.argv[2] || 'pilot';
const runs = readJsonl(runDir, 'runs.jsonl').filter(r => r.ok);
const errors = readJsonl(runDir, 'errors.jsonl');
const ORDER = ['pg18', 'pg19', 'pg18-4cpu', 'pg18-batch', 'pg18-tx', 'pg18-notify', 'pg18-draft', 'redis', 'valkey', 'redis-default', 'kafka'];
const by = (s) => ORDER.map(c => [c, runs.filter(r => r.contestant === c && r.scenario === s)]).filter(([, rs]) => rs.length);
const med = (rs, f) => { const v = rs.map(f).filter(x => x != null && !Number.isNaN(x)); return v.length ? median(v) : null; };
const fmt = x => x == null ? '–' : typeof x === 'number' ? (Math.abs(x) >= 100 ? Math.round(x).toLocaleString('en-GB') : String(Math.round(x * 10) / 10)) : String(x);
const table = (head, rows) => [`| ${head.join(' | ')} |`, `|${head.map(() => '---').join('|')}|`, ...rows.map(r => `| ${r.map(fmt).join(' | ')} |`)].join('\n');
const mx = a => { const v = a.filter(x => x != null); return v.length ? Math.max(...v) : null; };
const n = rs => rs.length > 1 ? ` (n=${rs.length})` : '';
const out = [`# Summary: ${runDir}`, '', `Cells ok: ${runs.length}. Cells errored: ${errors.length}. Medians across repeats where n > 1.`, ''];

// Correctness first: every cell.
out.push('## Ledger audit, every cell', '');
out.push(table(['cell', 'produced', 'completed', 'lost', 'wrong', 'dup jobs', 'dup: failure', 'dup: timeout', 'dup: unexplained', 'enqueue errors'],
    runs.map(r => [r.cell, r.audit.produced, r.audit.completed, r.audit.lost, r.audit.wrongResult, r.audit.duplicates.jobs,
        r.audit.duplicates.failure, r.audit.duplicates.timeout, r.audit.duplicates.unexplained, r.throughput.enqueueErrors ?? 0])));
out.push('');

for (const s of ['steady', 'burst', 'slow']) {
    out.push(`## ${s}`, '');
    out.push(table(['contestant', 'offered/s', 'enqueued/s', 'completed/s', 'e2e p50 ms', 'e2e p99 ms', 'e2e max ms', 'enqueue p99 ms', 'broker CPU % mean', 'broker MiB max', 'app DB CPU %', 'workers CPU %'],
        by(s).map(([c, rs]) => {
            const tot = r => r.throughput.steps.reduce((a, x) => a + x.offered * x.sec, 0) / r.throughput.steps.reduce((a, x) => a + x.sec, 0);
            const enq = r => r.throughput.steps.reduce((a, x) => a + x.enqueuedPerSec * x.sec, 0) / r.throughput.steps.reduce((a, x) => a + x.sec, 0);
            const done = r => r.throughput.steps.reduce((a, x) => a + x.completedPerSec * x.sec, 0) / r.throughput.steps.reduce((a, x) => a + x.sec, 0);
            return [c + n(rs), med(rs, tot), med(rs, enq), med(rs, done), med(rs, r => r.audit.latencyMs.p50), med(rs, r => r.audit.latencyMs.p99), med(rs, r => r.audit.latencyMs.max),
                med(rs, r => Math.max(...r.throughput.steps.map(x => x.enqP99 ?? 0))), med(rs, r => r.resources.broker?.cpuPctMean), med(rs, r => r.resources.broker?.memMiBMax),
                med(rs, r => r.resources.appdb?.cpuPctMean), med(rs, r => r.resources.workers?.cpuPctMean)];
        })));
    out.push('');
}

out.push('## Backlog drain (work = 0 ms)', '');
const drains = ['drain-w1', 'drain-w4', 'drain-w16', 'drain-w64'];
out.push(table(['contestant', 'jobs', 'bulk enqueue/s', ...drains.map(d => `${d.slice(6)} jobs/s`), 'queue size after preload MiB', 'data dir after preload MiB', 'data dir after drain MiB'],
    ORDER.filter(c => runs.some(r => r.contestant === c && r.scenario.startsWith('drain'))).map(c => {
        const rs = runs.filter(r => r.contestant === c && r.scenario.startsWith('drain'));
        return [c, med(rs, r => r.config.preload), med(rs, r => r.throughput.bulkEnqueuePerSec),
            ...drains.map(d => med(rs.filter(r => r.scenario === d), r => r.throughput.drainPerSec)),
            med(rs, r => (r.preloadQueue?.queueBytes ?? 0) / 2 ** 20), med(rs, r => r.disk.afterPreload / 1024), med(rs, r => r.disk.end / 1024)];
    })));
out.push('');

out.push('## Ceiling (work = 0 ms, 64 workers, steps of rising offered load)', '');
out.push('A step is sustained when enqueued and completed rates are both at least 95% of offered and e2e p99 is under 1 s.', '');
for (const sc of ['ceiling', 'ceiling-w256', 'ceiling-p2']) for (const [c, rs] of by(sc)) {
    const r = rs[0];
    const sustained = r.throughput.steps.filter(x => x.enqueuedPerSec >= 0.95 * x.offered && x.completedPerSec >= 0.95 * x.offered && (x.e2eP99 ?? Infinity) < 1000);
    out.push(`**${c}, ${sc}**${n(rs)}: highest sustained step ${sustained.length ? sustained[sustained.length - 1].offered.toLocaleString('en-GB') + ' jobs/s' : 'none'}; broker CPU mean ${fmt(r.resources.broker?.cpuPctMean)}%, p90 ${fmt(r.resources.broker?.cpuPctP90)}%; workers CPU ${fmt(r.resources.workers?.cpuPctMean)}%; producer CPU ${fmt(r.resources.producer?.cpuPctMean)}%`, '');
    out.push(table(['offered/s', 'enqueued/s', 'completed/s', 'e2e p50 ms', 'e2e p99 ms', 'enqueue p99 ms'],
        r.throughput.steps.map(x => [x.offered, x.enqueuedPerSec, x.completedPerSec, x.e2eP50, x.e2eP99, x.enqP99])));
    out.push('');
}

out.push('## Failures', '');
for (const s of ['kill', 'crash', 'restart']) {
    out.push(`### ${s}`, '');
    out.push(table(['contestant', 'produced', 'lost', 'dup jobs', 'dup unexplained', 'in flight at failure', 'never done', 'redelivered after p50 ms', 'redelivered after max ms', 'done after max ms', 'broker down ms', 'enqueue errors', 'worker errors'],
        by(s).map(([c, rs]) => rs.map(r => {
            const f = r.audit.failures;
            return [c, r.audit.produced, r.audit.lost, r.audit.duplicates.jobs, r.audit.duplicates.unexplained, f.reduce((a, x) => a + x.inflight, 0), f.reduce((a, x) => a + x.neverDone, 0),
                mx(f.map(x => x.redeliveredAfterMs.p50)), mx(f.map(x => x.redeliveredAfterMs.max)), mx(f.map(x => x.completedAfterMs.max)),
                s === 'kill' ? null : Math.max(...f.map(x => x.endMs - x.startMs)), r.throughput.enqueueErrors, r.workerErrors];
        })).flat()));
    out.push('');
}
if (errors.length) { out.push('## Errored cells', ''); for (const e of errors) out.push(`- ${e.contestant} ${e.scenario} r${e.rep}: ${e.error.slice(0, 300)}`); out.push(''); }
out.push('## Host during runs', '');
out.push(table(['cell', 'load before', 'load after', 'other containers', 'stall'], runs.map(r => [r.cell, r.host.before.loadavg.join(' '), r.host.after.loadavg.join(' '),
    r.host.before.otherContainers.length, r.stall.suspect ? 'SUSPECT' : `ok (${r.stall.maxLoopGapMs} ms)`])));
save(runDir, 'SUMMARY.md', out.join('\n') + '\n');
console.log(out.join('\n').slice(0, 1500));
