
# QueueCTL

A minimal, production-style **CLI background job queue** with workers, retries (exponential backoff), and a **Dead Letter Queue (DLQ)** — implemented in pure Python with SQLite persistence.

> Works on Linux/macOS. No external dependencies.

## Features
- Enqueue shell-command jobs
- Multiple parallel workers (`queuectl worker start --count N`)
- Exponential backoff retries (`delay = base ^ attempts`)
- DLQ after `max_retries` attempts
- Persistent storage in `~/.queuectl/queue.db`
- Configurable `max_retries`, `backoff_base`, `job_timeout`
- Graceful shutdown (SIGTERM — finishes current job)
- Clean CLI with helpful subcommands

## Architecture Overview
- **Storage**: SQLite (`~/.queuectl/queue.db`) with tables: `jobs`, `dlq`, `config`.
- **Job claim/lock**: Atomic claim via `BEGIN IMMEDIATE` + state transition `pending→processing` to prevent duplicates.
- **Worker loop**: Long-running process that fetches due jobs, executes shell command, decides success/failure, schedules retry or DLQ.
- **Backoff**: `delay = backoff_base ^ attempts` seconds (attempts start at 0; incremented on each failure/timeout).
- **DLQ Move**: After `attempts > max_retries`, move job row to `dlq` and mark original job `dead`.
- **Graceful stop**: `queuectl worker stop` sends SIGTERM to recorded PIDs. Workers finish current job then exit.
- **Config**: Key/value table with defaults: `max_retries=3`, `backoff_base=2`, `job_timeout=300`.

## Setup

```bash
# Unzip somewhere
unzip queuectl.zip && cd queuectl

# (Optionally) create a venv
python -m venv .venv && source .venv/bin/activate
```

## Usage

```bash
# Enqueue jobs
python -m queuectl enqueue '{"id":"job1","command":"echo hi"}'
python -m queuectl enqueue '{"id":"job2","command":"bash -c '\''exit 2'\''"}'

# Start 3 workers
python -m queuectl worker start --count 3

# Status & listing
python -m queuectl status
python -m queuectl list --state pending

# DLQ operations
python -m queuectl dlq list
python -m queuectl dlq retry job2
python -m queuectl dlq purge

# Config
python -m queuectl config get backoff_base
python -m queuectl config set backoff_base 3
python -m queuectl config set max_retries 5
python -m queuectl config set job_timeout 120

# Graceful stop
python -m queuectl worker stop
```

## Test Scenarios

1. **Basic job completes successfully**
   ```bash
   python -m queuectl enqueue '{"id":"ok","command":"echo OK"}'
   python -m queuectl worker start --count 1
   sleep 1 && python -m queuectl status
   python -m queuectl worker stop
   ```

2. **Failed job retries with backoff and moves to DLQ**
   ```bash
   python -m queuectl config set backoff_base 2
   python -m queuectl config set max_retries 1
   python -m queuectl enqueue '{"id":"willfail","command":"bash -c '\''exit 3'\''"}'
   python -m queuectl worker start --count 1
   sleep 5
   python -m queuectl dlq list
   python -m queuectl worker stop
   ```

3. **Multiple workers process without overlap**
   ```bash
   for i in $(seq 1 10); do
     python -m queuectl enqueue "{\"id\":\"j$i\",\"command\":\"bash -c 'sleep 1 && echo $i'\"}"
   done
   python -m queuectl worker start --count 4
   sleep 5 && python -m queuectl status
   python -m queuectl worker stop
   ```

4. **Invalid commands fail gracefully**
   ```bash
   python -m queuectl enqueue '{"id":"bad","command":"no_such_command_123"}'
   python -m queuectl worker start --count 1
   sleep 3 && python -m queuectl status
   python -m queuectl worker stop
   ```

5. **Persistence**
   Data is stored in `~/.queuectl/queue.db`. Stop workers, close terminal; on restart `python -m queuectl status` shows previous counts.

## Assumptions & Trade-offs
- Workers are simple subprocesses tracked by PID files. In production, prefer a supervisor (systemd, containers).
- Single queue with optional priority; no per-queue partitions.
- Commands run with `shell=True` — assume trusted inputs.
- Exponential backoff uses integer seconds; attempts start at 0; after each failure `attempts` is incremented and delay recalculated.
- Timeout returns exit code `124` and is treated as failure.

## Repo Layout
```
queuectl/
  queuectl/
    __init__.py
    __main__.py       # CLI
    db.py             # SQLite persistence + atomic claim
    worker.py         # Worker loop
    util.py           # Paths, PIDs, helpers
  scripts/
    demo.sh           # End-to-end demo script
  LICENSE
  README.md
  design.md
```

## CI / Minimal Tests
Run `scripts/demo.sh` in CI to validate core flows. Extend by asserting on CLI outputs.

## Demo Recording
Record a terminal demo and paste the Drive link here when ready.

