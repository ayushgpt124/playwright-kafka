# Kafka producer (small helper)

This repository contains a tiny Node.js script that sends the message "test 123" to the Kafka topic `test_kafka_pw` on `localhost:9092`.

Prerequisites
- A Kafka broker running on localhost:9092
- Node.js installed

Install dependencies (from the project root):

```bash
npm install
```

Run the producer:

```bash
node scripts/kafka-producer.js
```

What it does
- Connects a Kafka producer using `kafkajs` and sends a single message with value `test 123` to `test_kafka_pw`.

Notes
- The script uses CommonJS. If you want to change the broker address or topic, edit `scripts/kafka-producer.js`.
