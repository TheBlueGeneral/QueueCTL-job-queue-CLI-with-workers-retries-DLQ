
import os, signal, sys, json, pathlib, time

APP_DIR = os.path.join(os.path.expanduser("~"), ".queuectl")
DB_PATH = os.path.join(APP_DIR, "queue.db")
PID_DIR = os.path.join(APP_DIR, "pids")
LOG_DIR = os.path.join(APP_DIR, "logs")

def ensure_dirs():
    for d in [APP_DIR, PID_DIR, LOG_DIR]:
        os.makedirs(d, exist_ok=True)

def now_utc_iso():
    import datetime
    return datetime.datetime.utcnow().replace(microsecond=0).isoformat() + "Z"

def is_process_alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
        return True
    except ProcessLookupError:
        return False
    except PermissionError:
        return True

def write_pid(name, pid):
    ensure_dirs()
    with open(os.path.join(PID_DIR, f"{name}-{pid}.pid"), "w") as f:
        f.write(str(pid))

def list_worker_pids():
    ensure_dirs()
    pids = []
    for fn in os.listdir(PID_DIR):
        if fn.endswith(".pid"):
            try:
                pid = int(fn.split("-")[-1].split(".")[0])
                pids.append(pid)
            except:
                pass
    return pids

def remove_pid(pid):
    ensure_dirs()
    for fn in os.listdir(PID_DIR):
        if fn.endswith(".pid") and fn.split("-")[-1].split(".")[0] == str(pid):
            try:
                os.remove(os.path.join(PID_DIR, fn))
            except FileNotFoundError:
                pass

def terminate_pid(pid):
    try:
        os.kill(pid, signal.SIGTERM)
    except ProcessLookupError:
        pass
