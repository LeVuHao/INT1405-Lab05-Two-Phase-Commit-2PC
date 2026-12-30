"""Hạ tầng dùng chung: hằng số thông điệp/trạng thái, Trace, RPC qua TCP, audit WAL."""
import json
import socket
import threading

HOST = "127.0.0.1"

# ---- Message types (đúng tên trong slide) ----
VOTE_REQUEST = "VOTE_REQUEST"
VOTE_COMMIT = "VOTE_COMMIT"
VOTE_ABORT = "VOTE_ABORT"
GLOBAL_COMMIT = "GLOBAL_COMMIT"
GLOBAL_ABORT = "GLOBAL_ABORT"
ACK = "ACK"
DECISION_REQUEST = "DECISION_REQUEST"   # termination / recovery query
DECISION_REPLY = "DECISION_REPLY"

# ---- FSM states (slide 31) ----
INIT, WAIT, READY, COMMIT, ABORT = "INIT", "WAIT", "READY", "COMMIT", "ABORT"


class NodeCrashed(Exception):
    """Ném ra khi node bị crash giữa chừng (mất toàn bộ trạng thái volatile)."""


class RpcFail(Exception):
    """RPC thất bại: reason in {'unreachable', 'timeout', 'connection closed'}."""

    def __init__(self, reason):
        super().__init__(reason)
        self.reason = reason


class Trace:
    """Ghi (1) các dòng người đọc thấy, (2) các sự kiện có số thứ tự để audit WAL."""

    def __init__(self):
        self.lock = threading.Lock()
        self.lines = []
        self.events = []      # (seq, node, kind, tx)
        self.seq = 0
        self.echo = True

    def reset(self):
        with self.lock:
            self.lines, self.events, self.seq = [], [], 0

    def say(self, node, text):
        line = f"[{node}] {text}"
        with self.lock:
            self.lines.append(line)
            if self.echo:
                print(line, flush=True)

    def raw(self, text):
        with self.lock:
            self.lines.append(text)
            if self.echo:
                print(text, flush=True)

    def mark(self, node, kind, tx):
        with self.lock:
            self.seq += 1
            self.events.append((self.seq, node, kind, tx))

    def has(self, line):
        with self.lock:
            return line in self.lines


TRACE = Trace()


def rpc(addr, msg, timeout=0.8):
    """Gửi 1 JSON-line, nhận 1 JSON-line. Ném RpcFail nếu lỗi/timeout."""
    try:
        s = socket.create_connection(tuple(addr), timeout=timeout)
    except socket.timeout:
        raise RpcFail("timeout")
    except OSError:
        raise RpcFail("unreachable")
    try:
        s.settimeout(timeout)
        s.sendall((json.dumps(msg) + "\n").encode())
        buf = b""
        while not buf.endswith(b"\n"):
            chunk = s.recv(4096)
            if not chunk:
                break
            buf += chunk
        if not buf.endswith(b"\n"):
            raise RpcFail("connection closed")
        return json.loads(buf)
    except socket.timeout:
        raise RpcFail("timeout")
    except (OSError, ValueError):
        raise RpcFail("connection closed")
    finally:
        s.close()


# ---- Audit "Write-Ahead Rule": mọi message gửi đi phải có log record đã ghi TRƯỚC ----
_COORD_REQ = {
    "SEND:VOTE_REQUEST": {"WAL:START_2PC"},
    "SEND:GLOBAL_COMMIT": {"WAL:GLOBAL_COMMIT"},
    "SEND:GLOBAL_ABORT": {"WAL:GLOBAL_ABORT"},
}
_PART_REQ = {
    "SEND:VOTE_COMMIT": {"WAL:VOTE_COMMIT"},
    "SEND:VOTE_ABORT": {"WAL:VOTE_ABORT"},
    "SEND:ACK": {"WAL:GLOBAL_COMMIT", "WAL:GLOBAL_ABORT", "WAL:VOTE_ABORT"},
}


def audit_wal_rule(events):
    """Trả về (số message đã kiểm, danh sách vi phạm)."""
    first_wal = {}
    for seq, node, kind, tx in events:
        if kind.startswith("WAL:"):
            first_wal.setdefault((node, tx, kind), seq)
    checked, bad = 0, []
    for seq, node, kind, tx in events:
        if not kind.startswith("SEND:"):
            continue
        table = _COORD_REQ if node == "COORD" else _PART_REQ
        need = table.get(kind)
        if not need:
            continue
        checked += 1
        if not any(first_wal.get((node, tx, r), 1 << 60) < seq for r in need):
            bad.append((node, kind, tx, seq))
    return checked, bad
