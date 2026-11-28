// Kafka I/O with SASL/SCRAM and reconnect handling (shared cluster has no uptime guarantee).
// LOCAL_DRY_RUN=1 prints messages to stdout instead of Kafka (for offline testing).
import pkg from "kafkajs";
const { Kafka, logLevel } = pkg;

export function makeKafka(cfg) {
  const ssl = /SSL/i.test(cfg.securityProtocol);
  return new Kafka({
    clientId: `${cfg.prefix}tg-simulator`,
    brokers: cfg.brokers,
    ssl,
    sasl: cfg.username ? { mechanism: cfg.saslMechanism, username: cfg.username, password: cfg.password } : undefined,
    logLevel: logLevel.WARN,
    retry: { initialRetryTime: 500, retries: 1000, maxRetryTime: 15000 },
    connectionTimeout: 10000,
  });
}

export class Publisher {
  constructor(cfg) {
    this.cfg = cfg;
    this.dry = cfg.dryRun;
    this.connected = false;
    this.sent = 0;
    if (!this.dry) {
      this.producer = makeKafka(cfg).producer({ allowAutoTopicCreation: false });
      this.producer.on(this.producer.events.DISCONNECT, () => { this.connected = false; });
    }
  }
  async connect() {
    if (this.dry || this.connected) return;
    await this.producer.connect();
    this.connected = true;
  }
  // topicMessages: [{ topic, messages: [{ key, value(obj) }] }]
  async sendBatch(topicMessages) {
    const tm = topicMessages.filter((t) => t.messages.length);
    if (!tm.length) return;
    if (this.dry) {
      for (const t of tm) for (const m of t.messages) console.log(JSON.stringify({ topic: t.topic, key: m.key, value: m.value }));
      this.sent += tm.reduce((n, t) => n + t.messages.length, 0);
      return;
    }
    try {
      await this.connect();
      await this.producer.sendBatch({
        topicMessages: tm.map((t) => ({ topic: t.topic, messages: t.messages.map((m) => ({ key: m.key, value: JSON.stringify(m.value) })) })),
      });
      this.sent += tm.reduce((n, t) => n + t.messages.length, 0);
    } catch (err) {
      this.connected = false;
      console.error(`[kafka] send failed (will retry next tick): ${err.message}`);
    }
  }
}

// Consumes Adaptive Telemetry commands. Never throws; reconnects on its own.
export async function startCommandConsumer(cfg, topic, onCommand) {
  if (cfg.dryRun) return null;
  // Commands are live-only: every (re)start joins a fresh group at the latest offset, so an unreadable
  // batch (e.g. LZ4, which kafkajs cannot decompress) is skipped instead of wedging the closed loop.
  const run = async () => {
    const consumer = makeKafka(cfg).consumer({ groupId: `${cfg.prefix}tg-simulator-cmd-${Date.now().toString(36)}`, retry: { retries: 1000, restartOnFailure: async () => false } });
    consumer.on(consumer.events.CRASH, (e) => { console.error(`[cmd] consumer crashed: ${e.payload?.error?.message}; restarting with a fresh group`); consumer.disconnect().catch(() => {}); setTimeout(run, 5000); });
    try {
      await consumer.connect();
      await consumer.subscribe({ topic, fromBeginning: false });
      await consumer.run({
        eachMessage: async ({ message }) => {
          try { onCommand(JSON.parse(message.value.toString())); } catch (e) { console.error(`[cmd] bad message: ${e.message}`); }
        },
      });
    } catch (err) {
      console.error(`[cmd] consumer error, retrying in 10s: ${err.message}`);
      consumer.disconnect().catch(() => {});
      setTimeout(run, 10000);
    }
  };
  run();
  return null;
}
