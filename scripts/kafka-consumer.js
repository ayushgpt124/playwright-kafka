const { Kafka } = require('kafkajs');

const kafka = new Kafka({
  clientId: 'pw-consumer',
  brokers: ['localhost:9092'],
});

async function main() {
  const readAll = (process.env.READ_ALL === '1') || process.argv.includes('--read-all');
  const topic = process.env.TOPIC || process.argv[2] || 'test_kafka_pw';
  const idleMs = parseInt(process.env.IDLE_MS || process.argv[3], 10) || 5000;
  const groupId = process.env.CONSUMER_GROUP || process.argv[4] || `pw-consumer-group-${Date.now()}`;

  const consumer = kafka.consumer({ groupId });

  try {
    console.log('Connecting consumer...');
    await consumer.connect();

    // If reading all, ensure we start from beginning to see existing messages.
    await consumer.subscribe({ topic, fromBeginning: !!readAll });

    if (readAll) console.log(`Subscribed to topic "${topic}" (read-all mode). Collecting until ${idleMs}ms idle...`);
    else console.log(`Subscribed to topic "${topic}" — waiting for a single message...`);

    let idleTimer;
    const messages = [];

    const resetIdle = () => {
      if (idleTimer) clearTimeout(idleTimer);
      idleTimer = setTimeout(async () => {
        console.log(`Idle for ${idleMs}ms — stopping consumer.`);
        console.log(`Collected ${messages.length} messages:`);
        messages.forEach((m, i) => {
          console.log(`${i + 1}:`, m);
          if (m.parsed && m.parsed.name && m.parsed.colour) {
            console.log('Parsed Car -> name:', m.parsed.name, 'colour:', m.parsed.colour);
          }
        });
        try {
          await consumer.disconnect();
        } catch (e) {}
        process.exit(0);
      }, idleMs);
    };

    if (readAll) resetIdle();

    await consumer.run({
      eachMessage: async ({ topic, partition, message }) => {
        const raw = message.value ? message.value.toString() : null;
        let parsed = null;
        let isCar = false;

        try {
          parsed = JSON.parse(raw);
          if (parsed && typeof parsed === 'object' && 'name' in parsed && 'colour' in parsed) {
            // instantiate Car for nicer output
            const Car = require('./car');
            const car = new Car(parsed.name, parsed.colour);
            isCar = true;
            parsed = car;
          }
        } catch (e) {
          // not JSON — keep raw
        }

        const entry = { topic, partition, offset: message.offset, raw, parsed };

        if (readAll) {
          messages.push(entry);
          // reset idle timer to wait for more messages
          resetIdle();
        } else {
          console.log('Received message:', entry);
          if (isCar) console.log('Parsed Car -> name:', parsed.name, 'colour:', parsed.colour);
          try {
            await consumer.disconnect();
          } catch (e) {}
          process.exit(0);
        }
      },
    });
  } catch (err) {
    console.error('Consumer error:', err);
    process.exitCode = 1;
    try {
      await consumer.disconnect();
    } catch (e) {}
  }
}

if (require.main === module) {
  main();
}
