// Counts what each backend costs to run in this lab: containers, config lines, queue-specific code lines.
// Lines exclude blanks and comments. Writes results/opscost.json.
import { readFileSync } from 'node:fs';
import { join } from 'node:path';
import { ROOT, save } from './util.mjs';

const code = f => readFileSync(join(ROOT, f), 'utf8').split('\n').map(l => l.trim()).filter(l => l && !l.startsWith('//') && !l.startsWith('#') && !l.startsWith('*') && !l.startsWith('/*'));
const count = f => code(f).length;
const out = {
    postgres: { containers: 1, configLines: count('conf/postgresql.conf.args'), queueCodeLines: count('lab/backends/pg.mjs'), clientLibraries: ['pg'],
        note: 'Same server as the app data; config lines are the shared Postgres settings, not queue-specific.' },
    redis: { containers: 2, configLines: count('conf/redis.conf'), queueCodeLines: count('lab/backends/redis.mjs'), clientLibraries: ['redis', 'pg'] },
    kafka: { containers: 2, configLines: count('conf/kafka.env') + 1 /* topic creation */, queueCodeLines: count('lab/backends/kafka.mjs'), clientLibraries: ['@confluentinc/kafka-javascript (native librdkafka)', 'pg'] },
};
save('', 'opscost.json', out);
console.log(out);
