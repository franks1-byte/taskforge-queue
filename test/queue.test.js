'use strict';
const test = require('node:test');
const assert = require('node:assert');
const fs = require('fs');
const os = require('os');
const path = require('path');
const { TaskQueue } = require('../src/queue');

test('priority ordering executes highest priority (lowest number) first', async () => {
  const q = new TaskQueue({ concurrency: 1, pollMs: 10 });
  const order = [];
  q.register('work', async (p) => { order.push(p.name); });

  q.enqueue('work', { name: 'low' }, { priority: 10 });
  q.enqueue('work', { name: 'high' }, { priority: 1 });
  q.enqueue('work', { name: 'mid' }, { priority: 5 });

  q.start();
  await new Promise((r) => setTimeout(r, 120));
  await q.stop();
  assert.deepEqual(order, ['high', 'mid', 'low']);
});

test('retries with exponential backoff and moves exhausted jobs to DLQ', async () => {
  const q = new TaskQueue({ concurrency: 2, pollMs: 10 });
  let calls = 0;
  q.register('flaky', async () => {
    calls++;
    throw new Error('boom');
  });

  const job = q.enqueue('flaky', {}, { maxAttempts: 3, backoffMs: 15 });
  q.start();
  await new Promise((r) => setTimeout(r, 200));
  await q.stop();

  assert.equal(calls, 3);
  assert.equal(q.jobs.get(job.id).status, 'dlq');

  // Re-queue from DLQ
  q.register('flaky', async () => 'ok');
  q.retryFromDlq(job.id);
  q.start();
  await new Promise((r) => setTimeout(r, 80));
  await q.stop();
  assert.equal(q.jobs.get(job.id).status, 'completed');
  assert.equal(q.jobs.get(job.id).result, 'ok');
});

test('persists jobs to disk and recovers queued jobs across restarts', async () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'taskforge-'));
  const file = path.join(dir, 'jobs.json');
  const q1 = new TaskQueue({ filePath: file });
  const job = q1.enqueue('ping', { v: 42 });

  const q2 = new TaskQueue({ filePath: file, pollMs: 10 });
  assert.equal(q2.jobs.get(job.id).payload.v, 42);
  q2.register('ping', async (p) => p.v * 2);
  q2.start();
  await new Promise((r) => setTimeout(r, 80));
  await q2.stop();
  assert.equal(q2.jobs.get(job.id).result, 84);

  fs.rmSync(dir, { recursive: true, force: true });
});
