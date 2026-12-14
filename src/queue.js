'use strict';
/**
 * TaskForge Queue: persistent priority job queue with delayed execution,
 * exponential-backoff retries, dead-letter queue (DLQ), and worker pool.
 */
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');
const { EventEmitter } = require('events');

class TaskQueue extends EventEmitter {
  constructor({ filePath = null, concurrency = 4, pollMs = 50 } = {}) {
    super();
    this.filePath = filePath;
    this.concurrency = concurrency;
    this.pollMs = pollMs;
    this.jobs = new Map(); // id -> job
    this.handlers = new Map(); // type -> async fn(payload, job)
    this.active = 0;
    this.running = false;
    this._timer = null;

    if (this.filePath) {
      fs.mkdirSync(path.dirname(this.filePath), { recursive: true });
      this._load();
    }
  }

  _load() {
    if (!this.filePath || !fs.existsSync(this.filePath)) return;
    const raw = fs.readFileSync(this.filePath, 'utf8').trim();
    if (!raw) return;
    const arr = JSON.parse(raw);
    for (const j of arr) {
      // Any job that was mid-flight on crash returns to queued state.
      if (j.status === 'running') j.status = 'queued';
      this.jobs.set(j.id, j);
    }
  }

  _save() {
    if (!this.filePath) return;
    const tmp = `${this.filePath}.tmp`;
    fs.writeFileSync(tmp, JSON.stringify([...this.jobs.values()], null, 2));
    fs.renameSync(tmp, this.filePath);
  }

  register(type, handler) {
    this.handlers.set(type, handler);
  }

  enqueue(type, payload = {}, { priority = 5, delayMs = 0, maxAttempts = 3, backoffMs = 100 } = {}) {
    const now = Date.now();
    const job = {
      id: crypto.randomUUID(),
      type,
      payload,
      priority, // lower number = higher priority
      status: 'queued', // queued | running | completed | failed | dlq
      attempts: 0,
      maxAttempts,
      backoffMs,
      runAt: now + delayMs,
      createdAt: now,
      updatedAt: now,
      result: null,
      lastError: null,
    };
    this.jobs.set(job.id, job);
    this._save();
    this.emit('enqueued', job);
    if (this.running) this._drain();
    return job;
  }

  retryFromDlq(id) {
    const job = this.jobs.get(id);
    if (!job || job.status !== 'dlq') return null;
    job.status = 'queued';
    job.attempts = 0;
    job.runAt = Date.now();
    job.lastError = null;
    job.updatedAt = Date.now();
    this._save();
    if (this.running) this._drain();
    return job;
  }

  start() {
    if (this.running) return;
    this.running = true;
    this._timer = setInterval(() => this._drain(), this.pollMs);
    this._drain();
  }

  async stop() {
    this.running = false;
    if (this._timer) clearInterval(this._timer);
    this._timer = null;
    while (this.active > 0) {
      await new Promise((r) => setTimeout(r, 15));
    }
  }

  _nextReady() {
    const now = Date.now();
    let best = null;
    for (const job of this.jobs.values()) {
      if (job.status !== 'queued' || job.runAt > now) continue;
      if (!best || job.priority < best.priority || (job.priority === best.priority && job.createdAt < best.createdAt)) {
        best = job;
      }
    }
    return best;
  }

  _drain() {
    if (!this.running) return;
    while (this.active < this.concurrency) {
      const job = this._nextReady();
      if (!job) break;
      this._runJob(job);
    }
  }

  async _runJob(job) {
    const handler = this.handlers.get(job.type);
    if (!handler) {
      job.status = 'dlq';
      job.lastError = `No handler registered for "${job.type}"`;
      job.updatedAt = Date.now();
      this._save();
      this.emit('dlq', job);
      return;
    }

    this.active++;
    job.status = 'running';
    job.attempts++;
    job.updatedAt = Date.now();
    this._save();

    try {
      job.result = await handler(job.payload, job);
      job.status = 'completed';
      job.updatedAt = Date.now();
      this._save();
      this.emit('completed', job);
    } catch (err) {
      job.lastError = err?.message || String(err);
      job.updatedAt = Date.now();
      if (job.attempts < job.maxAttempts) {
        const delay = job.backoffMs * 2 ** (job.attempts - 1);
        job.status = 'queued';
        job.runAt = Date.now() + delay;
        this._save();
        this.emit('retry', job);
      } else {
        job.status = 'dlq';
        this._save();
        this.emit('dlq', job);
      }
    } finally {
      this.active--;
      if (this.running) setImmediate(() => this._drain());
    }
  }

  stats() {
    const counts = { queued: 0, running: 0, completed: 0, dlq: 0, total: this.jobs.size };
    for (const j of this.jobs.values()) {
      if (counts[j.status] !== undefined) counts[j.status]++;
    }
    return { ...counts, activeWorkers: this.active, concurrency: this.concurrency };
  }

  list(status = '') {
    const arr = [...this.jobs.values()];
    return (status ? arr.filter((j) => j.status === status) : arr).sort((a, b) => b.createdAt - a.createdAt);
  }
}

module.exports = { TaskQueue };
