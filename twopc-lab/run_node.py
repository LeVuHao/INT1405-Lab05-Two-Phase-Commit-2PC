#!/usr/bin/env python3
"""Chạy 1 node là 1 TIẾN TRÌNH riêng (chế độ thủ công / demo crash thật bằng os._exit).

  Participant:  python run_node.py participant --name P1 --port 22001 --coord 127.0.0.1:22000 --dir runtime/manual
                  [--crash P_READY_AFTER_REPLY | P_INIT_BEFORE_VOTE | P_AFTER_DECISION_LOGGED]
                  [--lock audit_log] [--delay 1.5] [--abort-tx 101]
  Coordinator:  python run_node.py coordinator --port 22000 --dir runtime/manual
                  --participants P1=127.0.0.1:22001,P2=127.0.0.1:22002,P3=127.0.0.1:22003
                  [--tx 101] [--crash C_WAIT_BEFORE_DECISION | C_AFTER_DECISION_LOGGED | C_AFTER_DECISION_SENT_1]
Khi crash-point kích hoạt, tiến trình thoát ngay (giống kill -9). Chạy lại đúng lệnh cũ (không --tx / --crash) = REBOOT + recovery.
"""
import argparse
import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from twopc.common import HOST   # noqa: E402
from twopc.coordinator import Coordinator   # noqa: E402
from twopc.participant import Participant   # noqa: E402
from twopc.scenarios import W   # noqa: E402


def hostport(s):
    h, p = s.rsplit(":", 1)
    return (h, int(p))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("role", choices=["coordinator", "participant"])
    ap.add_argument("--name", default="COORD")
    ap.add_argument("--port", type=int, required=True)
    ap.add_argument("--dir", default="runtime/manual")
    ap.add_argument("--coord", default="")
    ap.add_argument("--participants", default="")
    ap.add_argument("--tx", type=int, default=0)
    ap.add_argument("--crash", default="")
    ap.add_argument("--lock", default="")
    ap.add_argument("--delay", type=float, default=0.0)
    ap.add_argument("--abort-tx", type=int, default=0)
    a = ap.parse_args()
    os.makedirs(a.dir, exist_ok=True)
    wal = os.path.join(a.dir, f"{a.name}.wal")
    existing = os.path.exists(wal) and os.path.getsize(wal) > 0
    if a.role == "participant":
        node = Participant(a.name, a.port, wal, hostport(a.coord))
        node.vote_delay = a.delay
        if a.abort_tx:
            node.force_abort.add(a.abort_tx)
        if a.lock:
            node.hold_lock(a.lock)
    else:
        node = Coordinator("COORD", a.port, wal)
    if a.crash:
        node.crash_points.add(a.crash)
    node.is_reboot = existing
    node.on_crash = lambda: (sys.stdout.flush(), os._exit(1))
    node.start()
    print(f"[{node.name}] up on {HOST}:{a.port} (WAL={wal}, reboot={existing})", flush=True)
    if a.role == "coordinator" and a.tx:
        parts = {kv.split("=")[0]: hostport(kv.split("=")[1]) for kv in a.participants.split(",")}
        print(f"[SYSTEM] outcome = {node.execute_2pc_transaction(a.tx, parts, W(a.tx))}", flush=True)
    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
