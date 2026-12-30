"""Coordinator: FSM INIT -> WAIT -> COMMIT/ABORT (slide 31), WAL, retransmit, crash recovery."""
import threading
import time

from .common import (ABORT, ACK, COMMIT, DECISION_REPLY, DECISION_REQUEST, GLOBAL_ABORT,
                     GLOBAL_COMMIT, INIT, TRACE, VOTE_ABORT, VOTE_COMMIT, VOTE_REQUEST, WAIT,
                     NodeCrashed, RpcFail, rpc)
from .node import Node


class Coordinator(Node):
    def __init__(self, name, port, wal_path, vote_timeout=0.8, retry=0.5, rpc_timeout=0.8, sync=True):
        super().__init__(name, port, wal_path, sync)
        self.vote_timeout, self.retry, self.rpc_timeout = vote_timeout, retry, rpc_timeout
        self.mu = threading.RLock()
        self.state = {}        # tx -> INIT/WAIT/COMMIT/ABORT
        self.decisions = {}    # tx -> COMMIT/ABORT
        self.parts = {}        # tx -> {name: [host, port]}
        self.acked = {}        # tx -> set(names)
        self.done = set()      # tx đã ghi END_TX
        self.pending = []      # tx cần retransmit sau reboot
        self.completing = set()
        self.reported = set()

    # ------------------------------------------------------------------ recovery từ WAL
    def rebuild(self):
        recs = self.wal.records
        if self.is_reboot:
            self.say(f"REBOOT -> scan WAL ({len(recs)} record(s))")
        per = {}
        for r in recs:
            info = per.setdefault(r["tx"], {"types": []})
            info["types"].append(r["type"])
            if r["type"] == "START_2PC":
                info["parts"] = r["participants"]
        for tx, info in per.items():
            types = info["types"]
            self.parts[tx] = info.get("parts", {})
            decision = COMMIT if "GLOBAL_COMMIT" in types else ABORT if "GLOBAL_ABORT" in types else None
            if decision:
                self.decisions[tx] = decision
                self.state[tx] = decision
            if "END_TX" in types:
                self.done.add(tx)
                self.say(f"  Tx {tx}: END_TX in log -> finished, nothing to do")
            elif decision:
                self.pending.append(tx)
                self.say(f"  Tx {tx}: GLOBAL_{decision} in log, no END_TX -> re-transmit decision to participants")
            else:
                # START_2PC nhưng chưa có quyết định: chưa participant nào nhận quyết định -> abort an toàn
                self.log(tx, "GLOBAL_ABORT", reason="coordinator crashed in WAIT")
                self.decisions[tx] = ABORT
                self.state[tx] = ABORT
                self.pending.append(tx)
                self.say(f"  Tx {tx}: START_2PC found but no decision -> Log GLOBAL_ABORT (safe: nobody learned a decision)")

    def after_boot(self):
        for tx in self.pending:
            self._start_completion(tx)
        self.pending = []

    # ------------------------------------------------------------------ giao thức
    def execute_2pc_transaction(self, tx, participants, writes):
        """participants: {name: (host, port)}, writes: {name: {key: value}} -> 'COMMIT'|'ABORT'|'CRASHED'."""
        try:
            return self._run(tx, participants, writes)
        except NodeCrashed:
            return "CRASHED"

    def _run(self, tx, participants, writes):
        with self.mu:
            self.parts[tx] = {n: list(a) for n, a in participants.items()}
            self.acked[tx] = set()
            self.say(f"Tx {tx} Started -> Log START_2PC")
            self.log(tx, "START_2PC", participants=self.parts[tx])
            self.state[tx] = WAIT
        self.say("Multicast VOTE_REQUEST")
        votes = {}
        for n, addr in participants.items():
            TRACE.mark(self.name, "SEND:VOTE_REQUEST", tx)
            msg = {"type": VOTE_REQUEST, "tx": tx, "writes": writes[n], "peers": self.parts[tx],
                   "coord": list(self.addr)}
            try:
                votes[n] = rpc(addr, msg, self.vote_timeout)["type"]
            except RpcFail as e:
                votes[n] = None
                self.say(f"No vote from {n} ({e.reason}) -> treated as VOTE_ABORT")
        self.maybe_crash("C_WAIT_BEFORE_DECISION")       # crash khi đang ở WAIT, chưa log quyết định
        explicit_abort = any(v == VOTE_ABORT for v in votes.values())
        decision = COMMIT if all(v == VOTE_COMMIT for v in votes.values()) else ABORT
        if decision == COMMIT:
            self.say("Recv VOTE_COMMIT from all -> Log GLOBAL_COMMIT")
        elif explicit_abort:
            self.say("Recv VOTE_ABORT -> Log GLOBAL_ABORT")
        else:
            self.say("Vote missing (timeout/crash) -> Log GLOBAL_ABORT")
        with self.mu:
            self.log(tx, f"GLOBAL_{decision}")             # WAL TRƯỚC khi multicast
            self.decisions[tx] = decision
            self.state[tx] = decision
        self.maybe_crash("C_AFTER_DECISION_LOGGED")      # đã log, chưa gửi
        self.say(f"Multicast GLOBAL_{decision}")
        self._deliver(tx, first_round=True)
        if self._all_acked(tx):
            self._finish(tx)
        else:
            self._start_completion(tx)
        return decision

    def _deliver(self, tx, first_round):
        decision = self.decisions[tx]
        mtype = GLOBAL_COMMIT if decision == COMMIT else GLOBAL_ABORT
        with self.mu:
            acked = self.acked.setdefault(tx, set())
            parts = dict(self.parts[tx])
        for n, addr in parts.items():
            with self.mu:
                if n in acked:
                    continue
            TRACE.mark(self.name, "SEND:" + mtype, tx)
            try:
                r = rpc(addr, {"type": mtype, "tx": tx}, self.rpc_timeout)
            except RpcFail as e:
                with self.mu:
                    already_reported = (tx, n) in self.reported
                    if not already_reported:
                        self.reported.add((tx, n))
                if not already_reported:
                    self.say(f"{n} did not ACK ({e.reason}) -> will keep re-transmitting {mtype}")
                continue
            if r.get("type") == ACK:
                with self.mu:
                    acked.add(n)
                    ack_len = len(acked)
                if not first_round:
                    self.say(f"Re-transmit {mtype} -> {n}: ACK")
                if first_round:
                    self.maybe_crash(f"C_AFTER_DECISION_SENT_{ack_len}")

    def _all_acked(self, tx):
        with self.mu:
            return set(self.parts[tx]) <= self.acked.get(tx, set())

    def _finish(self, tx):
        with self.mu:
            if tx in self.done:
                return
            self.log(tx, "END_TX")
            self.done.add(tx)
        TRACE.say("SYSTEM", f"Tx {tx} {'Committed' if self.decisions[tx] == COMMIT else 'Aborted'} Cleanly.")

    def _start_completion(self, tx):
        with self.mu:
            if tx in self.completing or tx in self.done:
                return
            self.completing.add(tx)
        threading.Thread(target=self._complete, args=(tx,), daemon=True).start()

    def _complete(self, tx):
        try:
            while self.alive and tx not in self.done:
                time.sleep(self.retry)
                if not self.alive:
                    break
                self._deliver(tx, first_round=False)
                if self._all_acked(tx):
                    self._finish(tx)
        except NodeCrashed:
            pass

    # ------------------------------------------------------------------ trả lời truy vấn
    def handle(self, m):
        if not self.alive:
            raise NodeCrashed()
        if m["type"] == DECISION_REQUEST:
            tx = m["tx"]
            with self.mu:
                d = self.decisions.get(tx)
                if d:
                    out = d
                elif self.state.get(tx) == WAIT:
                    out = "UNKNOWN"          # đang chờ vote, chưa quyết định
                else:
                    out = ABORT              # không có bản ghi nào -> presumed abort
            self.say(f"Participant {m.get('from')} asks about Tx {tx} -> reply {out}")
            return {"type": DECISION_REPLY, "tx": tx, "decision": out}
        return {"type": "ERR", "tx": m.get("tx")}
