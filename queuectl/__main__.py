
import argparse, json, sys, os, time, subprocess
from .db import init_db, enqueue, list_jobs, get_stats, dlq_list, dlq_retry, dlq_purge, set_config, get_config
from .util import list_worker_pids, terminate_pid, is_process_alive, now_utc_iso

def cmd_enqueue(args):
    try:
        data = json.loads(args.job_json)
    except json.JSONDecodeError as e:
        print("Invalid JSON:", e, file=sys.stderr)
        sys.exit(2)
    required = ["id", "command"]
    for k in required:
        if k not in data:
            print(f"Missing field: {k}", file=sys.stderr)
            sys.exit(2)
    if "state" not in data: data["state"] = "pending"
    if "created_at" not in data: data["created_at"] = now_utc_iso()
    data["updated_at"] = data["created_at"]
    enqueue(data)
    print(f"Enqueued job {data['id']}")

def spawn_worker_instances(count):
    pids = []
    for i in range(count):
        cmd = [sys.executable, "-m", "queuectl", "worker", "run"]
        p = subprocess.Popen(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, start_new_session=True)
        pids.append(p.pid)
    return pids

def cmd_worker_start(args):
    count = args.count
    pids = spawn_worker_instances(count)
    for pid in pids:
        print(f"Started worker PID {pid}")

def cmd_worker_run(args):
    from .worker import run_worker_loop
    run_worker_loop("worker")

def cmd_worker_stop(args):
    pids = list_worker_pids()
    if not pids:
        print("No workers found.")
        return
    for pid in pids:
        print(f"Stopping worker {pid} ...")
        terminate_pid(pid)
    time.sleep(0.5)
    print("Stop signal sent.")

def cmd_status(args):
    stats = get_stats()
    pids = [pid for pid in list_worker_pids() if is_process_alive(pid)]
    print("Job States:")
    for st in ["pending","processing","completed","failed","dead"]:
        print(f"  {st:10s}: {stats.get(st,0)}")
    print(f"  {'dlq':10s}: {stats.get('dlq',0)}")
    print("Workers:")
    if pids:
        for pid in pids:
            print(f"  worker {pid} (alive)")
    else:
        print("  none")

def cmd_list(args):
    rows = list_jobs(state=args.state, limit=args.limit)
    for r in rows:
        print(json.dumps(dict(r), default=str))

def cmd_dlq_list(args):
    rows = dlq_list(limit=args.limit)
    for r in rows:
        print(json.dumps(dict(r), default=str))

def cmd_dlq_retry(args):
    ok, msg = dlq_retry(args.job_id)
    if ok:
        print("Retried:", args.job_id)
    else:
        print("Error:", msg, file=sys.stderr)
        sys.exit(1)

def cmd_dlq_purge(args):
    dlq_purge()
    print("DLQ purged.")

def cmd_config_get(args):
    val = get_config(args.key, "")
    print(val)

def cmd_config_set(args):
    set_config(args.key, args.value)
    print(f"{args.key} set to {args.value}")

def build_parser():
    p = argparse.ArgumentParser(prog="queuectl", description="CLI-based background job queue")
    sub = p.add_subparsers(dest="cmd")

    p_enqueue = sub.add_parser("enqueue", help="Enqueue a new job")
    p_enqueue.add_argument("job_json", help="Job JSON string, e.g. '{\"id\":\"job1\",\"command\":\"echo hi\"}'")
    p_enqueue.set_defaults(func=cmd_enqueue)

    p_worker = sub.add_parser("worker", help="Worker management")
    subw = p_worker.add_subparsers(dest="wcmd")

    p_ws = subw.add_parser("start", help="Start workers")
    p_ws.add_argument("--count", type=int, default=1, help="Number of workers")
    p_ws.set_defaults(func=cmd_worker_start)

    p_wr = subw.add_parser("run", help="Run a worker loop (internal)")
    p_wr.set_defaults(func=cmd_worker_run)

    p_wx = subw.add_parser("stop", help="Stop all workers")
    p_wx.set_defaults(func=cmd_worker_stop)

    p_status = sub.add_parser("status", help="Show status summary")
    p_status.set_defaults(func=cmd_status)

    p_list = sub.add_parser("list", help="List jobs")
    p_list.add_argument("--state", choices=["pending","processing","completed","failed","dead"], help="Filter by state")
    p_list.add_argument("--limit", type=int, default=50)
    p_list.set_defaults(func=cmd_list)

    p_dlq = sub.add_parser("dlq", help="Dead Letter Queue")
    sd = p_dlq.add_subparsers(dest="dcmd")

    p_dlq_l = sd.add_parser("list", help="List DLQ")
    p_dlq_l.add_argument("--limit", type=int, default=50)
    p_dlq_l.set_defaults(func=cmd_dlq_list)

    p_dlq_r = sd.add_parser("retry", help="Retry DLQ job by id")
    p_dlq_r.add_argument("job_id")
    p_dlq_r.set_defaults(func=cmd_dlq_retry)

    p_dlq_p = sd.add_parser("purge", help="Purge DLQ")
    p_dlq_p.set_defaults(func=cmd_dlq_purge)

    p_cfg = sub.add_parser("config", help="Manage configuration")
    sc = p_cfg.add_subparsers(dest="ccmd")

    p_cfg_g = sc.add_parser("get", help="Get config value")
    p_cfg_g.add_argument("key")
    p_cfg_g.set_defaults(func=cmd_config_get)

    p_cfg_s = sc.add_parser("set", help="Set config value")
    p_cfg_s.add_argument("key")
    p_cfg_s.add_argument("value")
    p_cfg_s.set_defaults(func=cmd_config_set)

    return p

def main(argv=None):
    init_db()
    parser = build_parser()
    args = parser.parse_args(argv)
    if not hasattr(args, "func"):
        parser.print_help()
        return 1
    return args.func(args)

if __name__ == "__main__":
    sys.exit(main())
