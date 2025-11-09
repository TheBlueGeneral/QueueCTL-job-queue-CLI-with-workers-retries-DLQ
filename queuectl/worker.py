
import subprocess, os, signal, time, sys
from .db import fetch_and_lock_job, complete_job, schedule_retry, move_to_dlq, get_config
from .util import write_pid, remove_pid

_SHUTDOWN = False

def _sigterm(signum, frame):
    global _SHUTDOWN
    _SHUTDOWN = True

def run_worker_loop(name="worker"):
    signal.signal(signal.SIGTERM, _sigterm)
    pid = os.getpid()
    write_pid(name, pid)
    try:
        while True:
            if _SHUTDOWN:
                break
            job = fetch_and_lock_job(worker_id=pid)
            if not job:
                time.sleep(0.5)
                continue
            jid = job["id"]
            timeout = int(get_config("job_timeout", "300"))
            try:
                proc = subprocess.run(job["command"], shell=True, capture_output=True, text=True, timeout=timeout)
                output = (proc.stdout or "") + (proc.stderr or "")
                complete_job(jid, proc.returncode, output)
                if proc.returncode != 0:
                    attempts = job["attempts"] + 1
                    maxr = int(job["max_retries"])
                    base = int(get_config("backoff_base", "2"))
                    if attempts > maxr:
                        job_dct = dict(job)
                        job_dct["attempts"] = attempts
                        job_dct["last_error"] = output[-500:] if output else "non-zero exit"
                        job_dct["exit_code"] = proc.returncode
                        job_dct["output"] = output
                        move_to_dlq(job_dct)
                    else:
                        from .db import connect
                        conn = connect()
                        with conn:
                            conn.execute("UPDATE jobs SET attempts=?, updated_at=datetime('now') WHERE id=?", (attempts, jid))
                        schedule_retry(jid, attempts, base)
                else:
                    from .db import connect
                    conn = connect()
                    with conn:
                        conn.execute("UPDATE jobs SET next_run_at=NULL WHERE id=?", (jid,))
            except subprocess.TimeoutExpired as e:
                output = (e.stdout or "") + "\nTIMEOUT"
                complete_job(jid, 124, output)
                attempts = job["attempts"] + 1
                maxr = int(job["max_retries"])
                base = int(get_config("backoff_base", "2"))
                if attempts > maxr:
                    job_dct = dict(job)
                    job_dct["attempts"] = attempts
                    job_dct["last_error"] = "timeout"
                    job_dct["exit_code"] = 124
                    job_dct["output"] = output
                    move_to_dlq(job_dct)
                else:
                    from .db import connect
                    conn = connect()
                    with conn:
                        conn.execute("UPDATE jobs SET attempts=?, updated_at=datetime('now') WHERE id=?", (attempts, jid))
                    schedule_retry(jid, attempts, base)
    finally:
        remove_pid(pid)
