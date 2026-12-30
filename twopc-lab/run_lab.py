#!/usr/bin/env python3
"""Chạy toàn bộ bài lab 2PC Simulator.   python run_lab.py [--only S1,S5] [--no-wal] [--out FILE]"""
import argparse
import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from twopc.common import TRACE                      # noqa: E402
from twopc.scenarios import SCENARIOS, Checker, run_scenario   # noqa: E402


class Tee:
    def __init__(self, *streams):
        self.streams = streams

    def write(self, s):
        for st in self.streams:
            st.write(s)

    def flush(self):
        for st in self.streams:
            st.flush()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--only", default="", help="vd: S1,S7")
    ap.add_argument("--no-wal", action="store_true", help="không in WAL dump cuối mỗi kịch bản")
    ap.add_argument("--out", default="output/run_output.txt")
    a = ap.parse_args()
    here = os.path.dirname(os.path.abspath(__file__))
    out_path = os.path.join(here, a.out)
    os.makedirs(os.path.dirname(out_path), exist_ok=True)
    fh = open(out_path, "w", encoding="utf-8")
    sys.stdout = Tee(sys.__stdout__, fh)
    only = {s.strip().upper() for s in a.only.split(",") if s.strip()}
    chk = Checker()
    t0 = time.time()
    print("2PC SIMULATOR - INT1405 Lecture 05 lab | 1 Coordinator + 3 Participants (TCP sockets) | WAL + fsync")
    for i, (sid, title, fn) in enumerate(SCENARIOS):
        if only and sid not in only:
            continue
        run_scenario(sid, title, fn, os.path.join(here, "runtime"), 21000 + 10 * i, chk, not a.no_wal)

    print("\n" + "=" * 100)
    print("SUMMARY")
    print("=" * 100)
    total_fail = 0
    for sid, title, _ in SCENARIOS:
        rs = [r for r in chk.results if r[0] == sid]
        if not rs:
            continue
        ok = sum(1 for r in rs if r[3])
        total_fail += len(rs) - ok
        print(f"  {sid:<4} {'PASS' if ok == len(rs) else 'FAIL'}  {ok:>2}/{len(rs):<2} checks   {title}")
        for r in rs:
            if not r[3]:
                print(f"         FAILED: [{r[1]}] {r[2]}")
    n = len(chk.results)
    print(f"\n  TOTAL: {n - total_fail}/{n} checks passed in {time.time() - t0:.1f}s -> "
          f"{'ALL PASS' if total_fail == 0 else 'SOME FAILED'}")
    fh.flush()
    sys.exit(1 if total_fail else 0)


if __name__ == "__main__":
    main()
