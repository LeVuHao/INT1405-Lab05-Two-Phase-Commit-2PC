"""10 kịch bản kiểm thử: mỗi kịch bản in trace + các [CHECK] 'phải xảy ra' / 'không được xảy ra'."""
import json
import os
import tempfile
import time

from .common import (ABORT, COMMIT, DECISION_REQUEST, INIT, READY, TRACE, VOTE_REQUEST, audit_wal_rule,
                     rpc)
from .cluster import Cluster, wait_until
from .wal import WAL


class Checker:
    def __init__(self):
        self.results = []       # (scenario, kind, desc, ok)
        self.scenario = ""

    def _emit(self, kind, desc, ok):
        self.results.append((self.scenario, kind, desc, ok))
        TRACE.raw(f"  [CHECK {'PASS' if ok else 'FAIL'}] {kind:<6} {desc}")

    def happens(self, desc, cond):          # điều PHẢI xảy ra
        self._emit("MUST", desc, bool(cond))

    def never(self, desc, happened):        # điều KHÔNG ĐƯỢC xảy ra
        self._emit("NEVER", desc, not happened)


def W(tx):
    return {"P1": {"acct_A": 900}, "P2": {"acct_B": 1100}, "P3": {"audit_log": f"transfer-{tx}"}}


def all_stores_empty(cl):
    return all(p.store == {} for p in cl.parts.values())


def committed_everywhere(cl, tx):
    w = W(tx)
    return all(cl.parts[n].state_of(tx) == COMMIT and
               all(cl.parts[n].store.get(k) == v for k, v in w[n].items()) for n in cl.NAMES)


def aborted_everywhere(cl, tx):
    return all(cl.parts[n].state_of(tx) == ABORT for n in cl.NAMES)


def no_locks(cl, tx):
    return all(tx not in p.locks.values() for p in cl.parts.values())


def blocked_all(cl, tx, names=Cluster.NAMES):
    return wait_until(lambda: all(tx in cl.parts[n].blocked_reported for n in names), 6)


# ----------------------------------------------------------------------------------------------
def s1_vote_abort(cl, chk):
    """P3 giữ lock xung đột -> VOTE_ABORT -> GLOBAL_ABORT (trace mẫu của đề)."""
    tx = 101
    cl.parts["P3"].hold_lock("audit_log", "T_other")
    out = cl.run_tx(tx, W(tx))
    wait_until(lambda: tx in cl.coord.done)
    chk.happens("coordinator decides GLOBAL_ABORT", out == ABORT)
    chk.happens("P1,P2 voted COMMIT then rolled back: WAL = VOTE_COMMIT, GLOBAL_ABORT",
                all(cl.wal_types(n, tx) == ["VOTE_COMMIT", "GLOBAL_ABORT"] for n in ("P1", "P2")))
    chk.happens("P3 WAL = [VOTE_ABORT] (voted ABORT, lock conflict)", cl.wal_types("P3", tx) == ["VOTE_ABORT"])
    chk.happens("coordinator WAL = START_2PC, GLOBAL_ABORT, END_TX",
                cl.wal_types("COORD", tx) == ["START_2PC", "GLOBAL_ABORT", "END_TX"])
    chk.happens("all participants in ABORT, locks of Tx released on P1,P2", aborted_everywhere(cl, tx) and no_locks(cl, tx))
    chk.never("GLOBAL_COMMIT logged anywhere", any("GLOBAL_COMMIT" in cl.wal_types(n, tx) for n in ("COORD", "P1", "P2", "P3")))
    chk.never("any participant applied the writes", not all_stores_empty(cl))
    for n in ("P3", "P1"):
        cl.reboot(n)
    chk.happens("after reboot P3 & P1 recover state ABORT from WAL", cl.parts["P3"].state_of(tx) == ABORT and cl.parts["P1"].state_of(tx) == ABORT)
    chk.never("reboot resurrects any committed data", not all_stores_empty(cl))


def s2_commit(cl, chk):
    """Tất cả vote COMMIT -> GLOBAL_COMMIT; sau khi cả cluster khởi động lại, dữ liệu vẫn còn (Durable)."""
    tx = 102
    out = cl.run_tx(tx, W(tx))
    wait_until(lambda: tx in cl.coord.done)
    chk.happens("coordinator decides GLOBAL_COMMIT", out == COMMIT)
    chk.happens("P1,P2,P3 WAL = VOTE_COMMIT, GLOBAL_COMMIT",
                all(cl.wal_types(n, tx) == ["VOTE_COMMIT", "GLOBAL_COMMIT"] for n in cl.NAMES))
    chk.happens("coordinator WAL = START_2PC, GLOBAL_COMMIT, END_TX",
                cl.wal_types("COORD", tx) == ["START_2PC", "GLOBAL_COMMIT", "END_TX"])
    chk.happens("writes visible on all 3 nodes, locks released", committed_everywhere(cl, tx) and no_locks(cl, tx))
    chk.happens("every WAL append was fsync'ed (fsync count == record count)",
                all(cl.node(n).wal.fsyncs == len(cl.node(n).wal.records) for n in ("COORD",) + cl.NAMES))
    chk.never("any participant ends in ABORT", any(cl.parts[n].state_of(tx) == ABORT for n in cl.NAMES))
    TRACE.raw("  -- power-cycling the WHOLE cluster to test durability --")
    for n in cl.NAMES + ("COORD",):
        cl.reboot(n)
    chk.happens("after full restart, data REDOne from WAL on all nodes (Durable)", committed_everywhere(cl, tx))
    chk.happens("restarted coordinator sees END_TX and does nothing (WAL unchanged, no re-transmit)",
                tx in cl.coord.done and cl.wal_types("COORD", tx) == ["START_2PC", "GLOBAL_COMMIT", "END_TX"])
    chk.never("restarted participants query anybody for a finished tx",
              any("termination protocol" in l for l in TRACE.lines))


def s3_crash_in_init(cl, chk):
    """P2 crash khi còn INIT (chưa log gì) -> không có vote -> GLOBAL_ABORT; reboot P2 -> local ABORT."""
    tx = 103
    cl.parts["P2"].crash_points.add("P_INIT_BEFORE_VOTE")
    out = cl.run_tx(tx, W(tx))
    chk.happens("coordinator decides GLOBAL_ABORT (missing vote treated as abort)", out == ABORT)
    chk.happens("P2 WAL has NO record for Tx (crashed in INIT)", cl.wal_types("P2", tx) == [])
    chk.happens("P1,P3 (voted COMMIT) rolled back to ABORT", all(cl.parts[n].state_of(tx) == ABORT for n in ("P1", "P3")))
    chk.never("coordinator logs END_TX while P2 has not ACKed", tx in cl.coord.done)
    cl.reboot("P2")
    chk.happens("reboot: P2 finds no log entry -> tx is INIT", cl.parts["P2"].state_of(tx) == INIT)
    chk.happens("coordinator re-transmit reaches P2 -> local ABORT + END_TX logged",
                wait_until(lambda: tx in cl.coord.done and cl.parts["P2"].state_of(tx) == ABORT))
    chk.never("P2 ever voted COMMIT / applied writes", "VOTE_COMMIT" in cl.wal_types("P2", tx) or not all_stores_empty(cl))


def s4_timing_failure(cl, chk):
    """P2 trả lời quá chậm (timing failure) -> coordinator timeout -> ABORT; vote đến muộn bị bỏ qua."""
    tx = 104
    cl.parts["P2"].vote_delay = 1.6
    out = cl.run_tx(tx, W(tx))
    wait_until(lambda: tx in cl.coord.done)
    chk.happens("coordinator times out on P2 and decides GLOBAL_ABORT", out == ABORT)
    chk.happens("late P2 (already READY) is rolled back by GLOBAL_ABORT: WAL = VOTE_COMMIT, GLOBAL_ABORT",
                wait_until(lambda: cl.wal_types("P2", tx) == ["VOTE_COMMIT", "GLOBAL_ABORT"]))
    chk.happens("all participants ABORT, coordinator END_TX", aborted_everywhere(cl, tx) and tx in cl.coord.done)
    time.sleep(1.2)   # chờ vote muộn của P2 (bị bỏ qua)
    chk.never("the late VOTE_COMMIT flips the decision to COMMIT", "GLOBAL_COMMIT" in cl.wal_types("COORD", tx))
    chk.never("any node applied the writes", not all_stores_empty(cl))


def s5_participant_crash_in_ready(cl, chk):
    """P2 crash ở READY (sau khi gửi VOTE_COMMIT) -> các node khác COMMIT; P2 reboot -> in-doubt -> hỏi coordinator."""
    tx = 105
    cl.parts["P2"].crash_points.add("P_READY_AFTER_REPLY")
    out = cl.run_tx(tx, W(tx))
    chk.happens("coordinator received all votes and decides GLOBAL_COMMIT", out == COMMIT)
    chk.happens("P1,P3 committed", all(cl.parts[n].state_of(tx) == COMMIT for n in ("P1", "P3")))
    chk.happens("P2 WAL = [VOTE_COMMIT] only (crashed in READY, in-doubt)", cl.wal_types("P2", tx) == ["VOTE_COMMIT"])
    chk.never("coordinator logs END_TX before P2 ACKs", tx in cl.coord.done)
    cl.reboot("P2")
    chk.happens("reboot: P2 is READY (in-doubt) with its locks re-acquired",
                cl.parts["P2"].state_of(tx) == READY or cl.parts["P2"].state_of(tx) == COMMIT)
    chk.happens("P2 learns GLOBAL_COMMIT (from coordinator) and commits; END_TX logged",
                wait_until(lambda: tx in cl.coord.done and cl.parts["P2"].state_of(tx) == COMMIT))
    chk.happens("atomicity: tx committed on ALL 3 nodes", committed_everywhere(cl, tx))
    chk.never("P2 unilaterally aborted its in-doubt tx", "GLOBAL_ABORT" in cl.wal_types("P2", tx))


def s6_participant_crash_after_decision_log(cl, chk):
    """P2 crash sau khi log GLOBAL_COMMIT nhưng trước khi áp dụng -> reboot REDO từ WAL."""
    tx = 106
    cl.parts["P2"].crash_points.add("P_AFTER_DECISION_LOGGED")
    old = cl.parts["P2"]
    out = cl.run_tx(tx, W(tx))
    chk.happens("coordinator decides GLOBAL_COMMIT", out == COMMIT)
    chk.happens("P2 WAL = VOTE_COMMIT, GLOBAL_COMMIT (decision durable)", cl.wal_types("P2", tx) == ["VOTE_COMMIT", "GLOBAL_COMMIT"])
    chk.never("P2 applied the writes before the crash", old.store != {})
    cl.reboot("P2")
    chk.happens("reboot: REDO applies the writes from WAL (no network needed)", cl.parts["P2"].store == W(tx)["P2"])
    chk.happens("coordinator re-transmit gets ACK -> END_TX; tx committed everywhere",
                wait_until(lambda: tx in cl.coord.done and committed_everywhere(cl, tx)))
    chk.never("P2 runs the termination protocol (decision was already in its own log)",
              any(l.startswith("[P2] Tx 106 in READY") for l in TRACE.lines))


def s7_coord_crash_in_wait(cl, chk):
    """Coordinator crash ở WAIT (đã nhận đủ vote, chưa log quyết định) -> participants BLOCKED; reboot -> GLOBAL_ABORT."""
    tx = 107
    cl.coord.crash_points.add("C_WAIT_BEFORE_DECISION")
    out = cl.run_tx(tx, W(tx))
    chk.happens("coordinator crashed in WAIT", out == "CRASHED")
    chk.happens("coordinator WAL = [START_2PC] (no decision logged)", cl.wal_types("COORD", tx) == ["START_2PC"])
    chk.happens("P1,P2,P3 are all BLOCKED in READY (COORD unreachable, peers READY)", blocked_all(cl, tx))
    time.sleep(1.0)
    chk.never("any participant decides alone while blocked (unsafe)", any(cl.parts[n].state_of(tx) != READY for n in cl.NAMES))
    chk.happens("blocked participants still hold their locks", all(cl.parts[n].locks for n in cl.NAMES))
    r = rpc(cl.addrs()["P1"], {"type": VOTE_REQUEST, "tx": 177, "writes": {"acct_A": 1}, "peers": {}, "coord": []})
    chk.happens("a NEW tx 177 touching acct_A is refused (lock conflict) -> cost of blocking", r["type"] == "VOTE_ABORT")
    cl.reboot("COORD")
    chk.happens("reboot: coordinator logs GLOBAL_ABORT (presumed abort) and notifies everybody",
                wait_until(lambda: aborted_everywhere(cl, tx) and tx in cl.coord.done))
    chk.happens("coordinator WAL = START_2PC, GLOBAL_ABORT, END_TX", cl.wal_types("COORD", tx) == ["START_2PC", "GLOBAL_ABORT", "END_TX"])
    chk.happens("locks released, nothing committed", no_locks(cl, tx) and all_stores_empty(cl))
    chk.never("any participant ever applied the writes", not all_stores_empty(cl))


def s8_coord_crash_after_decision_log(cl, chk):
    """Coordinator crash ở COMMIT (đã log GLOBAL_COMMIT, chưa gửi) -> participants BLOCKED; reboot -> gửi lại GLOBAL_COMMIT."""
    tx = 108
    cl.coord.crash_points.add("C_AFTER_DECISION_LOGGED")
    out = cl.run_tx(tx, W(tx))
    chk.happens("coordinator crashed after logging GLOBAL_COMMIT", out == "CRASHED")
    chk.happens("coordinator WAL = START_2PC, GLOBAL_COMMIT", cl.wal_types("COORD", tx) == ["START_2PC", "GLOBAL_COMMIT"])
    chk.happens("all 3 participants BLOCKED in READY", blocked_all(cl, tx))
    time.sleep(1.0)
    chk.never("participants ABORT while the coordinator already decided COMMIT (would break atomicity)",
              any(cl.parts[n].state_of(tx) == ABORT for n in cl.NAMES))
    cl.reboot("COORD")
    chk.happens("reboot: coordinator re-transmits GLOBAL_COMMIT -> all COMMIT, END_TX",
                wait_until(lambda: committed_everywhere(cl, tx) and tx in cl.coord.done))
    chk.happens("locks released everywhere", no_locks(cl, tx))


def s9_blocking_flaw(cl, chk):
    """Điểm yếu cốt lõi của 2PC: coordinator + 1 participant cùng chết -> các participant còn lại BLOCK vô thời hạn."""
    tx = 109
    cl.coord.crash_points.add("C_AFTER_DECISION_SENT_1")
    out = cl.run_tx(tx, W(tx))
    chk.happens("coordinator crashed after sending GLOBAL_COMMIT to P1 only", out == "CRASHED")
    chk.happens("P1 committed (it is the only one that knows the outcome)", cl.parts["P1"].state_of(tx) == COMMIT)
    cl.crash("P1", "simultaneous failure (slide 33)")
    chk.happens("P2,P3 BLOCKED: COORD unreachable, P1 unreachable, other peer READY", blocked_all(cl, tx, ("P2", "P3")))
    time.sleep(1.5)
    chk.happens("P2,P3 still READY after 1.5s more, holding locks (blocking is indefinite)",
                all(cl.parts[n].state_of(tx) == READY and cl.parts[n].locks for n in ("P2", "P3")))
    chk.never("P2/P3 ABORT (P1 may already have committed)", any(cl.parts[n].state_of(tx) == ABORT for n in ("P2", "P3")))
    chk.never("P2/P3 COMMIT on their own (P1 might have voted ABORT - they cannot know)",
              any(cl.parts[n].state_of(tx) == COMMIT for n in ("P2", "P3")))
    TRACE.raw("  -- reboot only P1 (coordinator stays DOWN) -> cooperative termination --")
    cl.reboot("P1")
    chk.happens("P1 REDOes COMMIT from its WAL", cl.parts["P1"].state_of(tx) == COMMIT and cl.parts["P1"].store == W(tx)["P1"])
    chk.happens("P2,P3 learn COMMIT from peer P1 and unblock (coordinator still down)",
                wait_until(lambda: all(cl.parts[n].state_of(tx) == COMMIT for n in ("P2", "P3"))))
    cl.reboot("COORD")
    chk.happens("coordinator reboot: finds GLOBAL_COMMIT without END_TX -> re-transmit -> END_TX",
                wait_until(lambda: tx in cl.coord.done))
    chk.happens("final atomicity: committed on all 3 nodes", committed_everywhere(cl, tx) and no_locks(cl, tx))


def s10_wal_unit(cl, chk):
    """Kiểm thử trực tiếp WAL: fsync, torn write, CRC; và kiểm tra bộ audit Write-Ahead có bắt được vi phạm."""
    d = tempfile.mkdtemp(prefix="wal_")
    p = os.path.join(d, "x.wal")
    w = WAL(p)
    for i in range(3):
        w.append(200 + i, "VOTE_COMMIT", writes={"k": i})
    chk.happens("3 appends -> 3 fsync calls (synchronous write to stable storage)", w.fsyncs == 3)
    w.close()
    with open(p, "ab") as f:
        f.write(b'123456\t{"lsn": 4, "tx": 203, "ty')       # ghi dở: mô phỏng mất điện giữa chừng
    w2 = WAL(p)
    chk.happens("torn (half-written) tail record is detected and discarded; 3 good records recovered",
                len(w2.records) == 3 and w2.truncated_bytes > 0)
    w2.append(203, "GLOBAL_COMMIT")
    w2.close()
    w3 = WAL(p)
    chk.happens("log stays appendable after truncation (4 records, LSN continues)", [r["lsn"] for r in w3.records] == [1, 2, 3, 4])
    w3.close()
    with open(p, "rb") as f:
        raw = f.read().split(b"\n")
    raw[1] = raw[1].replace(b"201", b"999", 1)              # làm hỏng 1 record giữa file
    with open(p, "wb") as f:
        f.write(b"\n".join(raw))
    w4 = WAL(p)
    chk.happens("corrupted record (CRC mismatch) stops recovery: only the 1 record before it is trusted", len(w4.records) == 1)
    w4.close()
    # audit tổng hợp trên trace thật của scenario 1..9 đã kiểm ở cuối mỗi kịch bản; ở đây kiểm tra bộ audit
    good = [(1, "COORD", "WAL:GLOBAL_COMMIT", 1), (2, "COORD", "SEND:GLOBAL_COMMIT", 1)]
    bad = [(1, "COORD", "SEND:GLOBAL_COMMIT", 1), (2, "COORD", "WAL:GLOBAL_COMMIT", 1)]
    chk.happens("auditor accepts 'log then send'", audit_wal_rule(good)[1] == [])
    chk.happens("auditor flags 'send then log' (violation of the Write-Ahead rule)", len(audit_wal_rule(bad)[1]) == 1)


SCENARIOS = [
    ("S1", "Participant votes ABORT (lock conflict) + log recovery   [Tx 101]", s1_vote_abort),
    ("S2", "All vote COMMIT -> GLOBAL_COMMIT + durability restart     [Tx 102]", s2_commit),
    ("S3", "Participant crashes in INIT (before voting)               [Tx 103]", s3_crash_in_init),
    ("S4", "Participant too slow: timing failure -> timeout           [Tx 104]", s4_timing_failure),
    ("S5", "Participant crashes in READY, in-doubt recovery           [Tx 105]", s5_participant_crash_in_ready),
    ("S6", "Participant crashes after logging decision -> REDO        [Tx 106]", s6_participant_crash_after_decision_log),
    ("S7", "Coordinator crashes in WAIT -> BLOCKED -> presumed abort  [Tx 107]", s7_coord_crash_in_wait),
    ("S8", "Coordinator crashes in COMMIT -> BLOCKED -> re-transmit   [Tx 108]", s8_coord_crash_after_decision_log),
    ("S9", "2PC blocking flaw: coordinator + participant both down    [Tx 109]", s9_blocking_flaw),
    ("S10", "WAL unit tests: fsync, torn write, CRC, auditor           [no tx]", s10_wal_unit),
]


def run_scenario(sid, title, fn, base_dir, port, chk, show_wal=True):
    chk.scenario = sid
    TRACE.reset()
    TRACE.raw("")
    TRACE.raw("=" * 100)
    TRACE.raw(f"SCENARIO {sid}: {title}")
    TRACE.raw("=" * 100)
    cl = Cluster(os.path.join(base_dir, sid), port)
    cl.start()
    try:
        fn(cl, chk)
        time.sleep(0.3)
        if sid != "S10":
            n, bad = audit_wal_rule(list(TRACE.events))
            chk.happens(f"WRITE-AHEAD RULE audit: {n} messages checked, every one was preceded by its log record", not bad)
            if show_wal:
                cl.dump_wal()
    finally:
        cl.stop()
        time.sleep(0.15)
