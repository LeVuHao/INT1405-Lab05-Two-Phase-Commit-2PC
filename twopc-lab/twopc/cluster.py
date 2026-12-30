"""Cluster: 1 Coordinator + 3 Participant (mỗi node là 1 TCP socket server), điều khiển crash/reboot."""
import os
import shutil
import time

from .common import HOST, TRACE
from .coordinator import Coordinator
from .participant import Participant

SYNC = os.environ.get("TWOPC_FSYNC", "1") != "0"


def wait_until(pred, timeout=8.0, interval=0.05):
    end = time.time() + timeout
    while time.time() < end:
        if pred():
            return True
        time.sleep(interval)
    return pred()


class Cluster:
    NAMES = ("P1", "P2", "P3")

    def __init__(self, base_dir, base_port):
        self.dir = base_dir
        self.base_port = base_port
        shutil.rmtree(base_dir, ignore_errors=True)
        os.makedirs(base_dir, exist_ok=True)
        self.coord = None
        self.parts = {}

    # ---- dựng node ----
    def _new(self, name):
        if name == "COORD":
            return Coordinator("COORD", self.base_port, os.path.join(self.dir, "COORD.wal"), sync=SYNC)
        i = self.NAMES.index(name) + 1
        return Participant(name, self.base_port + i, os.path.join(self.dir, f"{name}.wal"),
                           (HOST, self.base_port), sync=SYNC)

    def node(self, name):
        return self.coord if name == "COORD" else self.parts[name]

    def _set(self, name, n):
        if name == "COORD":
            self.coord = n
        else:
            self.parts[name] = n

    def start(self):
        for name in ("COORD",) + self.NAMES:
            n = self._new(name)
            self._set(name, n)
            n.start()

    def addrs(self):
        return {n: (HOST, self.base_port + i + 1) for i, n in enumerate(self.NAMES)}

    # ---- điều khiển lỗi ----
    def crash(self, name, where="killed by failure injector"):
        self.node(name).crash(where)

    def reboot(self, name):
        old = self.node(name)
        if old.alive:
            old.crash("power cycle")
        TRACE.say("SYSTEM", f"Rebooting {name} ...")
        n = self._new(name)
        n.is_reboot = True
        self._set(name, n)
        n.start()
        return n

    def stop(self):
        for n in [self.coord] + list(self.parts.values()):
            if n is not None:
                n.shutdown()

    # ---- giao dịch ----
    def run_tx(self, tx, writes):
        return self.coord.execute_2pc_transaction(tx, self.addrs(), writes)

    def wal_types(self, name, tx):
        return self.node(name).wal.types(tx)

    def dump_wal(self):
        TRACE.raw("  --- WAL dump (stable storage) ---")
        for name in ("COORD",) + self.NAMES:
            recs = self.node(name).wal.records
            if not recs:
                TRACE.raw(f"  {name}.wal : (empty)")
                continue
            for r in recs:
                extra = {k: v for k, v in r.items() if k not in ("lsn", "tx", "type", "peers", "participants")}
                TRACE.raw(f"  {name}.wal : lsn={r['lsn']:<2} tx={r['tx']:<4} {r['type']:<14} {extra if extra else ''}")
