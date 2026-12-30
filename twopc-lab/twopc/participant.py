"""Participant: FSM INIT -> READY -> COMMIT/ABORT (slide 31), WAL, lock table, termination protocol."""
import threading
import time

from .common import (ABORT, ACK, COMMIT, DECISION_REPLY, DECISION_REQUEST, GLOBAL_ABORT,
                     GLOBAL_COMMIT, INIT, READY, TRACE, VOTE_ABORT, VOTE_COMMIT, VOTE_REQUEST,
                     NodeCrashed, RpcFail, rpc)
from .node import Node


class Participant(Node):
    def __init__(self, name, port, wal_path, coord_addr, ready_timeout=1.0, retry=0.5,
                 rpc_timeout=0.8, sync=True):
        super().__init__(name, port, wal_path, sync)
        self.coord_addr = tuple(coord_addr)
        self.ready_timeout, self.retry, self.rpc_timeout = ready_timeout, retry, rpc_timeout
        self.mu = threading.RLock()
        self.state = {}              # tx -> INIT/READY/COMMIT/ABORT   (volatile, dựng lại từ WAL)
        self.meta = {}               # tx -> {"writes":..., "peers":...}
        self.locks = {}              # key -> tx (khóa độc quyền)
        self.store = {}              # "database" cục bộ (volatile, redo từ WAL)
        self.vote_delay = 0.0        # injection: trễ trả lời vote (timing failure)
        self.force_abort = set()     # injection: tx bị ép vote ABORT
        self.blocked_reported = set()

    # ------------------------------------------------------------------ tiện ích
    def state_of(self, tx):
        return self.state.get(tx, INIT)

    def hold_lock(self, key, owner="T_other"):
        """Injection: một giao dịch khác đang giữ khóa -> sẽ gây Lock Conflict."""
        with self.mu:
            self.locks[key] = owner

    def _try_lock(self, tx, writes):
        for k in writes:
            owner = self.locks.get(k)
            if owner not in (None, tx):
                return k, owner
        for k in writes:
            self.locks[k] = tx
        return None

    def _unlock(self, tx):
        self.locks = {k: v for k, v in self.locks.items() if v != tx}

    # ------------------------------------------------------------------ recovery từ WAL
    def rebuild(self):
        recs = self.wal.records
        if self.is_reboot:
            if recs:
                self.say(f"REBOOT -> scan WAL ({len(recs)} record(s))")
            else:
                self.say("REBOOT -> WAL empty: no record for any tx (all tx in INIT)")
        votes = {}
        for r in recs:                                   # REDO theo thứ tự log
            if r["type"] == "VOTE_COMMIT":
                votes[r["tx"]] = r
            elif r["type"] == "GLOBAL_COMMIT":
                self.store.update(votes[r["tx"]]["writes"])
        per = {}
        for r in recs:
            per.setdefault(r["tx"], []).append(r["type"])
        for tx, types in per.items():
            if "GLOBAL_COMMIT" in types:
                self.state[tx] = COMMIT
                self.say(f"  Tx {tx}: GLOBAL_COMMIT in log -> COMMIT, REDO writes {votes[tx]['writes']}") \
                    if self.is_reboot else None
            elif "GLOBAL_ABORT" in types or "VOTE_ABORT" in types:
                self.state[tx] = ABORT
                self.say(f"  Tx {tx}: {'GLOBAL_ABORT' if 'GLOBAL_ABORT' in types else 'VOTE_ABORT'} in log -> ABORT, nothing to redo") \
                    if self.is_reboot else None
            elif "VOTE_COMMIT" in types:
                v = votes[tx]
                self.state[tx] = READY
                self.meta[tx] = {"writes": v["writes"], "peers": v["peers"]}
                for k in v["writes"]:
                    self.locks[k] = tx                    # in-doubt: phải giữ lại khóa
                self.say(f"  Tx {tx}: VOTE_COMMIT in log, no decision -> READY (in-doubt), locks re-acquired")

    def after_boot(self):
        for tx, st in list(self.state.items()):
            if st == READY:
                threading.Thread(target=self._watch, args=(tx, True), daemon=True).start()

    # ------------------------------------------------------------------ xử lý thông điệp
    def handle(self, m):
        if not self.alive:
            raise NodeCrashed()
        t, tx = m["type"], m["tx"]
        if t == VOTE_REQUEST:
            return self._on_vote_request(m)
        if t == GLOBAL_COMMIT:
            return self._on_decision(tx, COMMIT, None)
        if t == GLOBAL_ABORT:
            return self._on_decision(tx, ABORT, None)
        if t == DECISION_REQUEST:
            return self._on_decision_request(m)
        return {"type": "ERR", "tx": tx}

    def _on_vote_request(self, m):
        tx, writes = m["tx"], m["writes"]
        with self.mu:
            st = self.state_of(tx)
            if st in (READY, COMMIT):                    # VOTE_REQUEST trùng lặp
                return {"type": VOTE_COMMIT, "tx": tx}
            if st == ABORT:
                return {"type": VOTE_ABORT, "tx": tx}
            self.maybe_crash("P_INIT_BEFORE_VOTE")       # crash khi còn INIT: chưa ghi gì
            conflict = self._try_lock(tx, writes)
            if conflict or tx in self.force_abort:
                reason = (f"lock conflict on {conflict[0]} held by {conflict[1]}" if conflict
                          else "local constraint violated")
                self.log(tx, "VOTE_ABORT", reason=reason)  # WAL trước khi trả lời
                self.state[tx] = ABORT
                self.say("Lock Conflict! -> Log VOTE_ABORT -> Reply VOTE_ABORT" if conflict
                         else "Constraint violated -> Log VOTE_ABORT -> Reply VOTE_ABORT")
                return {"type": VOTE_ABORT, "tx": tx}
            self.log(tx, "VOTE_COMMIT", writes=writes, peers=m["peers"])   # WAL trước khi trả lời
            self.state[tx] = READY
            self.meta[tx] = {"writes": writes, "peers": m["peers"]}
            self.say("Log VOTE_COMMIT -> Reply VOTE_COMMIT")
            if "P_READY_AFTER_REPLY" in self.crash_points:
                self.crash_points.discard("P_READY_AFTER_REPLY")
                self._post_crash = "P_READY_AFTER_REPLY"
        threading.Thread(target=self._watch, args=(tx, False), daemon=True).start()
        if self.vote_delay:
            self.say(f"(injected) slow node: delaying vote reply by {self.vote_delay}s")
            time.sleep(self.vote_delay)
        return {"type": VOTE_COMMIT, "tx": tx}

    def _on_decision(self, tx, decision, src):
        """src=None: quyết định do coordinator đẩy xuống; src=tên: học được qua termination protocol."""
        with self.mu:
            st = self.state_of(tx)
            if decision == COMMIT:
                if st == COMMIT:
                    self.say(f"Recv GLOBAL_COMMIT (already COMMIT) -> Reply ACK")
                    return {"type": ACK, "tx": tx}
                if st != READY:
                    self.say(f"PROTOCOL VIOLATION: GLOBAL_COMMIT while in {st}")
                    return {"type": "ERR", "tx": tx}
                self.log(tx, "GLOBAL_COMMIT")
                self.maybe_crash("P_AFTER_DECISION_LOGGED")   # đã log nhưng chưa áp dụng
                writes = self.meta[tx]["writes"]
                self.store.update(writes)
                self._unlock(tx)
                self.state[tx] = COMMIT
                if src is None:
                    self.say(f"Recv GLOBAL_COMMIT -> Commit (apply {writes}) -> Reply ACK")
                else:
                    self.say(f"Learned COMMIT from {src} -> Log GLOBAL_COMMIT -> Commit (apply {writes})")
            else:
                if st == ABORT:
                    self.say("Recv GLOBAL_ABORT (already ABORT) -> Reply ACK")
                    return {"type": ACK, "tx": tx}
                if st == COMMIT:
                    self.say("PROTOCOL VIOLATION: GLOBAL_ABORT while in COMMIT")
                    return {"type": "ERR", "tx": tx}
                self.log(tx, "GLOBAL_ABORT")
                self._unlock(tx)
                self.state[tx] = ABORT
                if src is None:
                    extra = " (was INIT: never voted)" if st == INIT else ""
                    self.say(f"Recv GLOBAL_ABORT -> Rollback -> Reply ACK{extra}")
                else:
                    self.say(f"Learned ABORT from {src} -> Log GLOBAL_ABORT -> Rollback")
        return {"type": ACK, "tx": tx}

    def _on_decision_request(self, m):
        tx = m["tx"]
        with self.mu:
            st = self.state_of(tx)
            if st == INIT:
                # Chưa bỏ phiếu: abort đơn phương và GHI NHỚ, để sau này không bao giờ vote COMMIT
                self.log(tx, "VOTE_ABORT", reason=f"unilateral abort (asked by {m.get('from')})")
                self.state[tx] = ABORT
                st = ABORT
                self.say(f"Asked by {m.get('from')} about Tx {tx} while INIT -> unilateral ABORT (logged)")
            return {"type": DECISION_REPLY, "tx": tx, "state": st}

    # ------------------------------------------------------------------ termination protocol
    def _watch(self, tx, immediate):
        try:
            if not immediate:
                end = time.time() + self.ready_timeout
                while self.alive and time.time() < end:
                    time.sleep(0.05)
            first = True
            while self.alive:
                with self.mu:
                    if self.state_of(tx) != READY:
                        return
                if self._terminate(tx, first):
                    return
                first = False
                end = time.time() + self.retry
                while self.alive and time.time() < end:
                    time.sleep(0.05)
        except NodeCrashed:
            return

    def _terminate(self, tx, first):
        if first:
            self.say(f"Tx {tx} in READY without decision -> termination protocol: ask COORD, then peers")
        status = {}
        try:
            r = rpc(self.coord_addr, {"type": DECISION_REQUEST, "tx": tx, "from": self.name}, self.rpc_timeout)
            d = r.get("decision")
            status["COORD"] = d
            if d in (COMMIT, ABORT):
                self._on_decision(tx, d, "COORD")
                return True
        except RpcFail as e:
            status["COORD"] = "unreachable" if e.reason == "unreachable" else e.reason
        for pname, paddr in self.meta[tx]["peers"].items():
            if pname == self.name:
                continue
            try:
                r = rpc(paddr, {"type": DECISION_REQUEST, "tx": tx, "from": self.name}, self.rpc_timeout)
                st = r.get("state")
                status[pname] = st
                if st in (COMMIT, ABORT):
                    self._on_decision(tx, st, pname)
                    return True
            except RpcFail:
                status[pname] = "unreachable"
        if tx not in self.blocked_reported:
            self.blocked_reported.add(tx)
            peers = ", ".join(f"{k}={v}" for k, v in status.items())
            self.say(f"BLOCKED Tx {tx} [{peers}] -> cannot COMMIT (a down node may have voted ABORT), "
                     f"cannot ABORT (a down node may have committed); locks still held")
        return False
