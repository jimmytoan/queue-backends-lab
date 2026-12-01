// Kafka, single KRaft broker, one topic `jobs` with 64 partitions, one consumer group.
// Client: @confluentinc/kafka-javascript (librdkafka) in its KafkaJS-compatible mode; KafkaJS itself has had
// no release since 2023. Producer acks=all with idempotence. Consumer commits offsets automatically after
// eachMessage resolves (at-least-once). Parallelism is per partition: a slow job holds up every job behind
// it in the same partition.
// Not used: Kafka 4.x share groups (KIP-932, per-message acknowledgement, "queues for Kafka"). The Node
// client has no share consumer, so a Node app cannot use them yet.
import kafkaLib from '@confluentinc/kafka-javascript';
const { Kafka, logLevel } = kafkaLib.KafkaJS;

export const PARTITIONS = 64;

function kafka(cfg, clientId) {
    return new Kafka({ kafkaJS: { brokers: [cfg.queueUrl], clientId, logLevel: logLevel.NOTHING } });
}

export async function producer(cfg) {
    const p = kafka(cfg, 'producer').producer({ kafkaJS: { acks: -1, idempotent: true } });
    await p.connect();
    const msg = j => ({ key: String(j.id), value: JSON.stringify(j) });
    return {
        enqueue: j => p.send({ topic: 'jobs', messages: [msg(j)] }),
        enqueueBatch: js => p.send({ topic: 'jobs', messages: js.map(msg) }),
        close: () => p.disconnect(),
    };
}

export async function consumers(cfg, ctx) {
    const consumer = kafka(cfg, ctx.name).consumer({ kafkaJS: { groupId: 'workers', fromBeginning: true, autoCommit: true } });
    await consumer.connect();
    await consumer.subscribe({ topics: ['jobs'] });
    let stopping = false;
    consumer.run({
        partitionsConsumedConcurrently: cfg.concurrency,
        eachMessage: async ({ message }) => {
            if (stopping) throw new Error('stopping');
            const job = JSON.parse(message.value.toString());
            try {
                await ctx.handle(job, (text, values) => ctx.appPool.query(text, values));
            } catch (e) { ctx.error(e); throw e; }
            ctx.done(job);
        },
    });
    return { async stop() { stopping = true; await consumer.disconnect(); } };
}
