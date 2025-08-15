#!/usr/bin/env python3
"""
npu_worker_process_monitor.py
等待 /tmp/process/proc_trace.txt 第一次出现 Worker 后再开始死进程检测。
"""
import argparse
import logging
import signal, sys
import argparse, logging, logging.handlers, os, time
from pathlib import Path

LOGGER = logging.getLogger("npu_monitor")

def parse_pids_once(pidfile: Path):
    """解析一次文件，返回 dict 或 None"""
    if not pidfile.exists():
        return None
    result = {}
    try:
        with pidfile.open() as f:
            for line in f:
                parts = dict(token.split("=", 1) for token in line.strip().split())
                if parts.get("tag") == "Worker":
                    pid = int(parts["pid"])
                    result[pid] = int(parts["local_rank"])
    except Exception as e:
        LOGGER.warning("parse fail: %s", e)
    return result if result else None

def is_alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except (ProcessLookupError, OSError):
        return False
    return True

def wait_until_first_worker(pidfile: Path, poll_sec=2):
    """阻塞轮询，直到至少出现一条 Worker 记录"""
    LOGGER.info("waiting for first Worker in %s ...", pidfile)
    while True:
        pids = parse_pids_once(pidfile)
        if pids:
            LOGGER.info("detected first Worker, start monitoring %d pids", len(pids))
            return pids
        time.sleep(poll_sec)

def monitor_loop(pidfile: Path, interval: int):
    known = wait_until_first_worker(pidfile)   # ← 等待第一次出现
    while True:
        try:
            # 热加载更新
            new = parse_pids_once(pidfile) or known
            if new != known:
                known = new
                LOGGER.info("reload pids, now %d", len(known))

            dead = [pid for pid in known if not is_alive(pid)]
            if dead:
                for pid in dead:
                    LOGGER.error("Worker PID %d (local_rank=%d) dead", pid, known[pid])
                    # TODO: diaoka.recover_from_error()
            time.sleep(interval)
        except KeyboardInterrupt:
            LOGGER.info("exit")
            break
        except Exception as e:
            LOGGER.exception("monitor error: %s", e)
            time.sleep(interval)

def setup_logging(syslog=False):
    if syslog:
        handler = logging.handlers.SysLogHandler("/dev/log")
    else:
        handler = logging.StreamHandler()
    logging.basicConfig(level=logging.INFO, handlers=[handler])

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--pidfile", type=Path, required=True)
    parser.add_argument("--interval", type=int, default=2)
    parser.add_argument("--syslog", action="store_true")
    args = parser.parse_args()
    setup_logging(args.syslog)
    monitor_loop(args.pidfile, args.interval)

if __name__ == "__main__":
    main()