# ⚙ TaskForge Queue

A persistent **Priority Job Queue & Worker Pool** with **exponential backoff retries**, **Dead-Letter Queue (DLQ)**, and a **live HTTP Monitoring Dashboard**, built in Node.js with **zero dependencies**.

## Features

- **Priority scheduling** + **delayed/scheduled execution** (`delayMs`)
- **Configurable worker concurrency**
- **Exponential backoff retries** (`backoffMs * 2^(attempt-1)`)
- **Dead-Letter Queue (DLQ)** with one-click / API retry
- **Atomic JSON persistence** across restarts
- **Live HTTP Dashboard** at `http://localhost:3100`

## Run

```bash
npm start          # http://localhost:3100
npm test
```
