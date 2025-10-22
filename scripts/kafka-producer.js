const { Kafka } = require('kafkajs');

// Configuration
const kafka = new Kafka({
  clientId: 'pw-producer',
  brokers: ['localhost:9092'],
});

const producer = kafka.producer();

async function main() {
  try {
    console.log('Connecting producer...');
    await producer.connect();

  const topic = 'test_kafka_pw';
  // If CAR_NAME/CAR_COLOUR provided, send serialized Car object
  let message;
  if (process.env.CAR_NAME || process.env.CAR_COLOUR || process.argv[2] === '--car') {
    const Car = require('./car');
    const name = process.env.CAR_NAME || process.argv[3] || 'default-name';
    const colour = process.env.CAR_COLOUR || process.argv[4] || 'black';
    const car = new Car(name, colour);
    message = JSON.stringify(car);
  } else {
    // Allow overriding the message via env MESSAGE or first CLI arg
    message = process.env.MESSAGE || process.argv[2] || 'test 123';
  }

    console.log(`Sending message to topic "${topic}":`, message);
    const result = await producer.send({
      topic,
      messages: [{ value: message }],
    });

    console.log('Send result:', result);
  } catch (err) {
    console.error('Producer error:', err);
    process.exitCode = 1;
  } finally {
    try {
      await producer.disconnect();
      console.log('Producer disconnected.');
    } catch (e) {
      // ignore
    }
  }
}

if (require.main === module) {
  main();
}
