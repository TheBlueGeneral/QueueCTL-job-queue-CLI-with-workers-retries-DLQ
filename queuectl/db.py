
import sqlite3, os, threading, contextlib, time
from .util import ensure_dirs, DB_PATH, now_utc_iso

def connect():
    ensure_dirs()
    conn = sqlite3.connect(DB_PATH, isolation_level=None, timeout=30.0)
    conn.row_factory = sqlite3.Row
    return conn

def init_db():
    conn = connect()
    with conn:
        conn.execute('''
        CREATE TABLE IF NOT EXISTS jobs (
            id TEXT PRIMARY KEY,
            command TEXT NOT NULL,
            state TEXT NOT NULL,
            attempts INTEGER NOT NULL DEFAULT 0,
            max_retries INTEGER NOT NULL DEFAULT 3,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL,
            next_run_at TEXT,
            last_error TEXT,
            exit_code INTEGER,
            output TEXT,
            priority INTEGER NOT NULL DEFAULT 0,
            worker_id INTEGER
        );
        ''')
        conn.execute('''
        CREATE INDEX IF NOT EXISTS idx_jobs_state_next ON jobs(state, next_run_at);
        ''')
        conn.execute('''
        CREATE TABLE IF NOT EXISTS dlq (
            id TEXT PRIMARY KEY,
            command TEXT NOT NULL,
            attempts INTEGER NOT NULL,
            max_retries INTEGER NOT NULL,
            created_at TEXT NOT NULL,
            failed_at TEXT NOT NULL,
            last_error TEXT,
            exit_code INTEGER,
            output TEXT
        );
        ''')
        conn.execute('''
        CREATE TABLE IF NOT EXISTS config (
            key TEXT PRIMARY KEY,
            value TEXT NOT NULL
        );
        ''')
        for k, v in [("max_retries","3"), ("backoff_base","2"), ("job_timeout","300")]:
            conn.execute("INSERT OR IGNORE INTO config(key,value) VALUES(?,?)", (k, v))

def get_config(key, default=None):
    c = connect()
    cur = c.execute("SELECT value FROM config WHERE key=?", (key,))
    row = cur.fetchone()
    return row["value"] if row else default

def set_config(key, value):
    c = connect()
    with c:
        c.execute("INSERT INTO config(key,value) VALUES(?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value", (key, str(value)))

def enqueue(job):
    c = connect()
    init_db()
    now = now_utc_iso()
    with c:
        c.execute('''
        INSERT INTO jobs(id, command, state, attempts, max_retries, created_at, updated_at, next_run_at, priority)
        VALUES(?,?,?,?,?,?,?,?,?)
        ''', (
            job["id"],
            job["command"],
            job.get("state","pending"),
            int(job.get("attempts", 0)),
            int(job.get("max_retries", int(get_config("max_retries","3")))),
            job.get("created_at", now),
            job.get("updated_at", now),
            job.get("next_run_at"),
            int(job.get("priority", 0)),
        ))

def fetch_and_lock_job(worker_id):
    '''Atomically claim one due job by marking it processing and assigning worker_id.'''
    conn = connect()
    init_db()
    with conn:
        conn.execute("BEGIN IMMEDIATE")
        row = conn.execute('''
            SELECT id FROM jobs
            WHERE state='pending' AND (next_run_at IS NULL OR next_run_at<=datetime('now'))
            ORDER BY priority DESC, created_at ASC
            LIMIT 1
        ''').fetchone()
        if not row:
            conn.execute("COMMIT")
            return None
        jid = row["id"]
        now = now_utc_iso()
        conn.execute('''
            UPDATE jobs
            SET state='processing', worker_id=?, updated_at=?
            WHERE id=? AND state='pending'
        ''', (worker_id, now, jid))
        conn.execute("COMMIT")
        job = conn.execute("SELECT * FROM jobs WHERE id=?", (jid,)).fetchone()
        return job

def complete_job(job_id, exit_code, output):
    conn = connect()
    now = now_utc_iso()
    state = 'completed' if exit_code == 0 else 'failed'
    with conn:
        conn.execute('''
        UPDATE jobs SET state=?, updated_at=?, exit_code=?, output=? WHERE id=?
        ''', (state, now, int(exit_code), output, job_id))

def schedule_retry(job_id, attempts, base):
    delay = base ** attempts
    conn = connect()
    next_time_expr = f"datetime('now', '+{int(delay)} seconds')"
    with conn:
        conn.execute(f'''
        UPDATE jobs
        SET state='pending', next_run_at={next_time_expr}, updated_at=datetime('now')
        WHERE id=?
        ''', (job_id,))

def move_to_dlq(job):
    conn = connect()
    with conn:
        conn.execute('''
        INSERT OR REPLACE INTO dlq(id, command, attempts, max_retries, created_at, failed_at, last_error, exit_code, output)
        VALUES(?,?,?,?,?,?,?,?,?)
        ''', (
            job["id"], job["command"], job["attempts"], job["max_retries"],
            job["created_at"], now_utc_iso(), job.get("last_error"), job.get("exit_code"), job.get("output")
        ))
        conn.execute("UPDATE jobs SET state='dead', updated_at=datetime('now') WHERE id=?", (job["id"],))

def list_jobs(state=None, limit=50):
    conn = connect()
    if state:
        return conn.execute("SELECT * FROM jobs WHERE state=? ORDER BY created_at DESC LIMIT ?", (state, limit)).fetchall()
    return conn.execute("SELECT * FROM jobs ORDER BY created_at DESC LIMIT ?", (limit,)).fetchall()

def get_job(job_id):
    conn = connect()
    return conn.execute("SELECT * FROM jobs WHERE id=?", (job_id,)).fetchone()

def get_stats():
    conn = connect()
    rows = conn.execute('''
    SELECT state, COUNT(*) as cnt FROM jobs GROUP BY state
    ''').fetchall()
    stats = {r["state"]: r["cnt"] for r in rows}
    dlq_cnt = conn.execute("SELECT COUNT(*) AS c FROM dlq").fetchone()["c"]
    stats["dlq"] = dlq_cnt
    return stats

def dlq_list(limit=50):
    conn = connect()
    return conn.execute("SELECT * FROM dlq ORDER BY failed_at DESC LIMIT ?", (limit,)).fetchall()

def dlq_retry(job_id):
    conn = connect()
    row = conn.execute("SELECT * FROM dlq WHERE id=?", (job_id,)).fetchone()
    if not row:
        return False, "not found"
    now = now_utc_iso()
    with conn:
        conn.execute('''
        INSERT OR REPLACE INTO jobs(id, command, state, attempts, max_retries, created_at, updated_at, next_run_at, priority)
        VALUES(?,?,?,?,?,?,?,?,?)
        ''', (row["id"], row["command"], "pending", 0, row["max_retries"], row["created_at"], now, None, 0))
        conn.execute("DELETE FROM dlq WHERE id=?", (job_id,))
    return True, "ok"

def dlq_purge():
    conn = connect()
    with conn:
        conn.execute("DELETE FROM dlq")
