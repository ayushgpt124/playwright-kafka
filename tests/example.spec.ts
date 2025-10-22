import { test, expect } from '@playwright/test';
import { execFile } from 'child_process';
import { promisify } from 'util';

const execFileAsync = promisify(execFile);

test('send kafka message via producer script', async () => {
  // Run the existing producer script but pass the message as an argument.
  // The script currently sends a fixed message; we'll call a small wrapper
  // that sets the MESSAGE environment variable and uses the same script.

  const scriptPath = 'scripts/kafka-producer.js';
  const cwd = process.cwd();

  // Execute node with an env override
  const env = { ...process.env, MESSAGE: 'hello world' };

  const { stdout, stderr } = await execFileAsync('node', [scriptPath], { cwd, env, timeout: 20000 });

  console.log('producer stdout:', stdout);
  if (stderr) console.error('producer stderr:', stderr);

  // Basic check: stdout should contain the topic name or 'Sending message'
  expect(stdout).toContain('Sending message');
});

test('send car object via producer script', async () => {
  const scriptPath = 'scripts/kafka-producer.js';
  const cwd = process.cwd();

  const env = { ...process.env, CAR_NAME: 'Toyota', CAR_COLOUR: 'red' };

  const { stdout, stderr } = await execFileAsync('node', [scriptPath], { cwd, env, timeout: 20000 });
  console.log('producer stdout (car):', stdout);
  if (stderr) console.error('producer stderr (car):', stderr);

  // Expect the stdout to contain the JSON stringified car
  expect(stdout).toContain('Sending message');
  expect(stdout).toContain('"name":"Toyota"');
  expect(stdout).toContain('"colour":"red"');
});

test('read all messages from topic via consumer script', async () => {
  const { execFile } = await import('child_process');
  const { promisify } = await import('util');
  const execFileAsync = promisify(execFile);

  const scriptPath = 'scripts/kafka-consumer.js';
  const cwd = process.cwd();

  // Run in READ_ALL mode and wait for idle (default 5s). Increase timeout for slow environments.
  const env = { ...process.env, READ_ALL: '1', IDLE_MS: '3000' };

  const { stdout, stderr } = await execFileAsync('node', [scriptPath, 'test_kafka_pw'], { cwd, env, timeout: 20000 });
  console.log('consumer stdout:', stdout);
  if (stderr) console.error('consumer stderr:', stderr);

  // Expect the consumer to print at least one 'Collected' or 'Collected 0 messages' summary
  expect(stdout).toMatch(/Collected \d+ messages/);
});

test('produce and consume Car object end-to-end', async () => {
  const { execFile } = await import('child_process');
  const { promisify } = await import('util');
  const execFileAsync = promisify(execFile);

  const cwd = process.cwd();
  const producerPath = 'scripts/kafka-producer.js';
  const consumerPath = 'scripts/kafka-consumer.js';

  // Produce a car
  const prodEnv = { ...process.env, CAR_NAME: 'Honda', CAR_COLOUR: 'blue' };
  const { stdout: pOut, stderr: pErr } = await execFileAsync('node', [producerPath], { cwd, env: prodEnv, timeout: 20000 });
  console.log('producer stdout (e2e):', pOut);
  if (pErr) console.error('producer stderr (e2e):', pErr);

  // Give Kafka a short moment to persist the message
  await new Promise((r) => setTimeout(r, 500));

  // Run consumer in read-all mode with a longer idle window so it can collect messages
  const uniqueGroup = `test-group-${Date.now()}`;
  const consEnv = { ...process.env, READ_ALL: '1', IDLE_MS: '8000', CONSUMER_GROUP: uniqueGroup };
  const { stdout: cOut, stderr: cErr } = await execFileAsync('node', [consumerPath, 'test_kafka_pw', '', uniqueGroup], { cwd, env: consEnv, timeout: 40000 });
  console.log('consumer stdout (e2e):', cOut);
  if (cErr) console.error('consumer stderr (e2e):', cErr);

  // Assert consumer output shows parsed Car with expected fields
  expect(cOut).toContain('Parsed Car');
  expect(cOut).toContain('Honda');
  expect(cOut).toContain('blue');
});
