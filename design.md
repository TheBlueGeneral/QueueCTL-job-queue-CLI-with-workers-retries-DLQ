
# QueueCTL — Design Overview

## Goals
Deliver a minimal but production-minded, **CLI-operated background job queue** with:
- Durable persistence
- Multiple safe parallel workers (no duplicate execution)
- Automatic retries with **exponential backoff**
- **Dead Letter Queue (DLQ)** for exhausted jobs
- Simple configuration via CLI

## Architecture
- **Language**: Python 3 (standard library only).
- **Storage**: SQLite at `~/.queuectl/queue.db`.
- **Processes**: One or more **workers** (spawned via CLI) + on-demand CLI commands.
- **Coordination**: SQLite transactional locking to **atomically claim** jobs.
- **Durability**: All state transitions persisted; job and DLQ rows are never lost on process exit.

### Data Model
**jobs**
| column       | type    | notes |
|--------------|---------|------|
| id (PK)      | TEXT    | unique job id |
| command      | TEXT    | shell command to execute |
| state        | TEXT    | `pending` `processing` `completed` `failed` `dead` |
| attempts     | INTEGER | number of failures so far |
| max_retries  | INTEGER | cap after which job goes DLQ |
| created_at   | TEXT    | ISO8601 UTC |
| updated_at   | TEXT    | ISO8601 UTC |
| next_run_at  | TEXT    | defer until this timestamp (backoff scheduling) |
| last_error   | TEXT    | optional diagnostic |
| exit_code    | INTEGER | last exit code |
| output       | TEXT    | combined stdout+stderr tail |
| priority     | INTEGER | higher first |
| worker_id    | INTEGER | PID that claimed the job |

**dlq**
Mirrors diagnostic fields of failed jobs and records `failed_at`.

**config**
Key/value strings (defaults inserted on first run):
- `max_retries=3`
- `backoff_base=2`
- `job_timeout=300` (seconds)

### Job Lifecycle (States)
```
pending  --> processing  --(exit 0)--> completed
                     \--(nonzero/timeout)--> failed -> retry (pending, scheduled)
failed (attempts > max_retries) -> dead + record in dlq
```
- **State transitions** are transactional; `processing` is only set by a worker that successfully locks the row.
- **Retries** update `attempts` then schedule via `next_run_at` with exponential backoff.

### Exponential Backoff
- `delay = backoff_base ^ attempts` (seconds)
- Attempts start at 0; on each failure we increment **before** scheduling the next run.
- Example with base=2: 2, 4, 8, 16 … seconds.

### Atomic Claiming & Concurrency
To avoid duplicate execution with many workers:
1. Worker executes `BEGIN IMMEDIATE` (write lock).
2. Selects **one** `pending` job due to run:
   ```sql
   SELECT id FROM jobs
   WHERE state='pending' AND (next_run_at IS NULL OR next_run_at <= datetime('now'))
   ORDER BY priority DESC, created_at ASC
   LIMIT 1;
   ```
3. Updates that row to `processing` with its `worker_id=PID`.
4. Commits and then processes outside the transaction.
This ensures **only one worker** can claim a given job.

### Worker Loop
For each iteration:
1. Try to claim a job (above).
2. If none found, sleep 0.5s.
3. Execute `command` via `subprocess.run(shell=True, timeout=job_timeout)`.
4. On **success (exit 0)**: set `completed`, clear `next_run_at`.
5. On **failure/timeout**:
   - `attempts += 1`
   - if `attempts > max_retries`: `dead` + insert into `dlq` (with `exit_code`, `last_error`, `output` tail).
   - else: set `failed`, compute backoff, set `next_run_at`, and return job to `pending` for future pick up.

### Graceful Shutdown
- Workers trap `SIGTERM`, set `_SHUTDOWN=True`, and **finish the current job** before exiting.
- PID files are stored under `~/.queuectl/pids`. `queuectl worker stop` sends `SIGTERM` to all known PIDs.

### Configuration
- Read via `config` table at runtime (no restarts required).
- CLI: `queuectl config get|set <key> [value]`.

### Error Handling & Edge Cases
- **Invalid command**: shell returns non-zero → standard failure path.
- **Timeout**: treated as exit code `124` and retried/ DLQ per policy.
- **Process crash**: State is in SQLite; on restart, workers resume picking eligible `pending` jobs. A job stuck in `processing` due to a crashed worker is not automatically reaped in this minimal design (trade-off below).
- **Duplicate IDs**: SQLite PK prevents duplicates; you can `dlq retry <id>` to recreate in `jobs` by replacing/refreshing the row.

### CLI Surface
- `enqueue` — adds a JSON job (id + command required).
- `worker start --count N` / `worker stop` — spawn/terminate worker processes.
- `status` — aggregate job counts + live workers.
- `list --state <s>` — list subset.
- `dlq list|retry|purge` — manage DLQ.
- `config get|set` — tweak runtime parameters.

### Testing Strategy
- **Smoke**: `scripts/demo.sh` enqueues success/failure/sleep jobs; starts workers; prints status; stops workers.
- **Deterministic**: set `max_retries=1`, `backoff_base=2` to observe quick DLQ transition.
- **Concurrency**: enqueue 10 short jobs; run 4 workers; assert no duplicate IDs in `completed`.
- **Persistence**: verify `~/.queuectl/queue.db` survives process restarts.

### Trade-offs & Simplifications
- **No automatic reaping** of abandoned `processing` jobs (e.g., worker crash mid-run). Production systems often add a heartbeat + TTL to requeue stale `processing` tasks.
- Single queue with integer **priority** only. No named queues/topics.
- Commands run with `shell=True` — adequate for assignment scope; production systems would harden this and sandbox.
- Output is stored inline (`output` column). For very large logs, a file-based log strategy would be preferable.

### Future Enhancements (Bonus Ideas)
- **Stale processing reaper** (heartbeat column, reclaim after timeout).
- **Scheduled jobs** (`run_at` field) & **cron-like** recurrence.
- **Per-job timeout/priority** overrides via CLI.
- **Metrics** (success rate, avg latency) and a tiny web dashboard.
- **Job dependencies** and **idempotency keys**.
- **Pluggable executors** (Python callables, HTTP tasks) beyond shell.
- **Structured logging** to files per job and rotation.
