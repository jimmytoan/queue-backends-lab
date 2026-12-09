// Contestants and their containers. Every server container gets LIMITS (2 CPUs, 2 GB).
// Postgres contestants run the queue and the results table in one server: "just use Postgres".
// Redis, Valkey and Kafka contestants add a broker next to the same Postgres (18.7) that holds results.
import pg from 'pg';
import { createClient } from 'redis';
import { docker, ensureNet, IMAGES, LIMITS, PASSWORD, ROOT, NET, sleep, nowMs } from './util.mjs';
import { readFileSync } from 'node:fs';
import { join } from 'node:path';
import * as pgq from './backends/pg.mjs';
import * as redisq from './backends/redis.mjs';

export const CONTESTANTS = {
    pg18: { kind: 'pg', image: IMAGES.pg18, variant: { mode: 'lease', wake: 'poll' }, label: 'PostgreSQL 18.7, SKIP LOCKED, lease, 100 ms poll' },
    pg19: { kind: 'pg', image: IMAGES.pg19, variant: { mode: 'lease', wake: 'poll' }, label: 'PostgreSQL 19.0, SKIP LOCKED, lease, 100 ms poll' },
    'pg18-tx': { kind: 'pg', image: IMAGES.pg18, variant: { mode: 'tx', wake: 'poll' }, label: 'PostgreSQL 18.7, SKIP LOCKED, lock held for the whole job' },
    'pg18-draft': { kind: 'pg', image: IMAGES.pg18, variant: { mode: 'draft', wake: 'poll' }, label: "PostgreSQL 18.7, the blog draft's claim (status running, no timeout)" },
    'pg18-4cpu': { kind: 'pg', image: IMAGES.pg18, limits: { cpus: '4', memory: '4g' }, variant: { mode: 'lease', wake: 'poll' }, label: 'PostgreSQL 18.7, as pg18 but 4 CPUs / 4 GB (same total CPU as broker + app DB)' },
    'pg18-batch': { kind: 'pg', image: IMAGES.pg18, variant: { mode: 'lease', wake: 'poll', batch: 10 }, label: 'PostgreSQL 18.7, as pg18 but claims up to 10 jobs per query' },
    'pg18-notify': { kind: 'pg', image: IMAGES.pg18, variant: { mode: 'lease', wake: 'notify' }, label: 'PostgreSQL 18.7, SKIP LOCKED, lease, LISTEN/NOTIFY wake-up' },
    redis: { kind: 'redis', image: IMAGES.redis, conf: 'redis.conf', bin: 'redis-server', label: 'Redis 8.12.0 streams, AOF everysec' },
    'redis-default': { kind: 'redis', image: IMAGES.redis, conf: 'redis-default.conf', bin: 'redis-server', label: 'Redis 8.12.0 streams, image defaults (no AOF)' },
    valkey: { kind: 'redis', image: IMAGES.valkey, conf: 'redis.conf', bin: 'valkey-server', label: 'Valkey 9.2.0 streams, AOF everysec' },
    kafka: { kind: 'kafka', image: IMAGES.kafka, label: 'Kafka 4.4.0, one KRaft broker, 64 partitions' },
};

const PORTS = { broker: 55601, appdb: 55602 };
const PG_ARGS = readFileSync(join(ROOT, 'conf/postgresql.conf.args'), 'utf8').split('\n').filter(l => l && !l.startsWith('#'));
const DATA_DIR = { pg: '/var/lib/postgresql', redis: '/data', kafka: '/var/lib/kafka/data' };
export const RESULTS_SCHEMA = `
create table if not exists results (job_id bigint primary key, result text not null, worker text not null,
  enq_ms double precision not null, done_ms double precision not null);
create table if not exists executions (job_id bigint not null, worker text not null, at_ms double precision not null);`;

const hostPgUrl = port => `postgres://postgres:${PASSWORD}@127.0.0.1:${port}/postgres`;

function startPg(name, image, port, limits = LIMITS) {
    docker(['run', '-d', '--name', name, '--network', NET, '--cpus', limits.cpus, '--memory', limits.memory, '--shm-size', '1g',
        '-p', `127.0.0.1:${port}:5432`, '-e', `POSTGRES_PASSWORD=${PASSWORD}`, '-v', `${name}-data:/var/lib/postgresql`,
        image, 'postgres', ...PG_ARGS.flatMap(a => ['-c', a])]);
}
async function waitPg(port, timeoutMs = 120e3) {
    const t0 = Date.now();
    for (;;) {
        const c = new pg.Client({ connectionString: hostPgUrl(port) }); c.on('error', () => {});
        try { await c.connect(); await c.query('select 1'); await c.end(); return; } catch { try { await c.end(); } catch { /* */ } }
        if (Date.now() - t0 > timeoutMs) throw new Error(`postgres on ${port} not ready`);
        await sleep(200);
    }
}
async function waitRedis(timeoutMs = 120e3) {
    const t0 = Date.now();
    for (;;) {
        const c = createClient({ url: `redis://127.0.0.1:${PORTS.broker}`, socket: { reconnectStrategy: false } }); c.on('error', () => {});
        try { await c.connect(); const r = await c.ping(); await c.quit(); if (r === 'PONG') return; } catch { try { c.destroy(); } catch { /* */ } }
        if (Date.now() - t0 > timeoutMs) throw new Error('redis not ready');
        await sleep(100);
    }
}
async function waitKafka(sinceIso, timeoutMs = 180e3) {
    const t0 = Date.now();
    for (;;) {
        const r = docker(['logs', '--since', sinceIso, 'qlab-broker'], { allowFail: true });
        if (/Kafka Server started|\[KafkaRaftServer nodeId=1\] Kafka Server started/.test(r.out + r.err)) return;
        if (Date.now() - t0 > timeoutMs) throw new Error('kafka not ready: ' + (r.out + r.err).slice(-800));
        await sleep(250);
    }
}

export async function hostQueueClient(c) {
    if (c.kind === 'redis') { const r = createClient({ url: `redis://127.0.0.1:${PORTS.broker}` }); r.on('error', () => {}); await r.connect(); return r; }
    const p = new pg.Client({ connectionString: hostPgUrl(PORTS.broker) }); p.on('error', () => {}); await p.connect(); return p;
}
export async function hostResultsClient(c) {
    const p = new pg.Client({ connectionString: hostPgUrl(c.kind === 'pg' ? PORTS.broker : PORTS.appdb) });
    p.on('error', () => {}); await p.connect(); return p;
}

/** Start the contestant's containers on fresh volumes and create the schema. Returns the URLs workers use. */
export async function startStack(c) {
    ensureNet();
    const sinceIso = new Date(Date.now() - 1000).toISOString();
    if (c.kind === 'pg') startPg('qlab-broker', c.image, PORTS.broker, c.limits || LIMITS);
    else {
        startPg('qlab-appdb', IMAGES.pg18, PORTS.appdb);
        if (c.kind === 'redis') {
            docker(['run', '-d', '--name', 'qlab-broker', '--network', NET, '--cpus', LIMITS.cpus, '--memory', LIMITS.memory,
                '-p', `127.0.0.1:${PORTS.broker}:6379`, '-v', 'qlab-broker-data:/data',
                '-v', `${join(ROOT, 'conf', c.conf)}:/etc/qlab/redis.conf:ro`, c.image, c.bin, '/etc/qlab/redis.conf']);
        } else {
            docker(['run', '-d', '--name', 'qlab-broker', '--network', NET, '--cpus', LIMITS.cpus, '--memory', LIMITS.memory,
                '--env-file', join(ROOT, 'conf/kafka.env'), '-v', 'qlab-broker-data:/var/lib/kafka/data', c.image]);
        }
    }
    if (c.kind !== 'pg') await waitPg(PORTS.appdb);
    if (c.kind === 'pg') await waitPg(PORTS.broker);
    else if (c.kind === 'redis') await waitRedis();
    else await waitKafka(sinceIso);

    const rc = await hostResultsClient(c); await rc.query(RESULTS_SCHEMA); await rc.end();
    if (c.kind === 'pg') { const q = await hostQueueClient(c); await q.query(pgq.SCHEMA); await q.end(); }
    if (c.kind === 'redis') { const q = await hostQueueClient(c); await redisq.init(q); await q.quit(); }
    if (c.kind === 'kafka') {
        docker(['exec', 'qlab-broker', '/opt/kafka/bin/kafka-topics.sh', '--bootstrap-server', 'localhost:9092', '--create', '--topic', 'jobs',
            '--partitions', '64', '--replication-factor', '1']);
    }
    const internalPg = host => `postgres://postgres:${PASSWORD}@${host}:5432/postgres`;
    return {
        queueUrl: c.kind === 'pg' ? internalPg('qlab-broker') : c.kind === 'redis' ? 'redis://qlab-broker:6379' : 'qlab-broker:9092',
        appUrl: c.kind === 'pg' ? internalPg('qlab-broker') : internalPg('qlab-appdb'),
    };
}

/** SIGKILL the broker (or the Postgres server, for Postgres contestants) and start it again at once. */
export async function crashBroker(c, { graceful = false } = {}) {
    const startMs = nowMs();
    const sinceIso = new Date().toISOString();
    if (graceful) docker(['restart', '-t', '60', 'qlab-broker']); // SIGTERM, wait for a clean shutdown, start
    else { docker(['kill', 'qlab-broker']); docker(['start', 'qlab-broker']); }
    if (c.kind === 'pg') await waitPg(PORTS.broker, 300e3);
    else if (c.kind === 'redis') await waitRedis(300e3);
    else await waitKafka(sinceIso, 300e3);
    return { type: graceful ? 'restart' : 'crash', startMs, endMs: nowMs() };
}

/** Kafka only: wait until the consumer group is Stable with the expected number of members. */
export async function waitKafkaGroup(members, timeoutMs = 120e3) {
    const t0 = Date.now();
    for (;;) {
        const r = docker(['exec', 'qlab-broker', '/opt/kafka/bin/kafka-consumer-groups.sh', '--bootstrap-server', 'localhost:9092',
            '--describe', '--group', 'workers', '--state'], { allowFail: true });
        const m = /workers\s+\S+\s+\(\d+\)\s+\S+\s+(\w+)\s+(\d+)/.exec(r.out);
        if (m && m[1] === 'Stable' && Number(m[2]) === members) return Date.now() - t0;
        if (Date.now() - t0 > timeoutMs) throw new Error('kafka group not stable: ' + r.out.slice(-400));
        await sleep(500);
    }
}

export function diskKb(c, container = 'qlab-broker') {
    const dir = container === 'qlab-appdb' ? DATA_DIR.pg : DATA_DIR[c.kind];
    const r = docker(['exec', container, 'du', '-sk', dir], { allowFail: true });
    return Number(r.out.split(/\s+/)[0]) || null;
}
/** Bytes the queue itself occupies: Postgres jobs table + indexes, Redis stream memory, Kafka topic log size. */
export async function queueSize(c) {
    if (c.kind === 'kafka') {
        const r = docker(['exec', 'qlab-broker', 'du', '-sk', '/var/lib/kafka/data'], { allowFail: true });
        const t = docker(['exec', 'qlab-broker', 'sh', '-c', 'du -skc /var/lib/kafka/data/jobs-* | tail -1'], { allowFail: true });
        return { queueBytes: (Number(t.out.split(/\s+/)[0]) || 0) * 1024, dataKb: Number(r.out.split(/\s+/)[0]) || null };
    }
    const q = await hostQueueClient(c);
    try { return c.kind === 'pg' ? await pgq.depth(q) : await redisq.depth(q); } finally { c.kind === 'pg' ? await q.end() : await q.quit(); }
}
