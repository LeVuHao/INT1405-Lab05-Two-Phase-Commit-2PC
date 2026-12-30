"""Lớp cơ sở cho Coordinator/Participant: TCP socket server + cơ chế crash injection."""
import json
import os
import socket
import threading

from .common import HOST, TRACE, NodeCrashed
from .wal import WAL


class Node:
    def __init__(self, name, port, wal_path, sync=True):
        self.name, self.port, self.wal_path, self.sync = name, port, wal_path, sync
        self.alive = False
        self.is_reboot = False
        self.crash_points = set()
        self.on_crash = None          # hook (chế độ đa tiến trình: os._exit)
        self.wal = None
        self._srv = None
        self._thr = None
        self._post_crash = None

    @property
    def addr(self):
        return (HOST, self.port)

    # ---- hooks cho lớp con ----
    def rebuild(self):    # dựng lại trạng thái từ WAL (trước khi nhận kết nối)
        pass

    def after_boot(self):  # chạy sau khi đã lắng nghe (resume các việc dang dở)
        pass

    def handle(self, msg):
        raise NotImplementedError

    # ---- vòng đời ----
    def start(self):
        self.wal = WAL(self.wal_path, self.sync)
        if self.wal.truncated_bytes:
            TRACE.say(self.name, f"WAL torn tail detected -> {self.wal.truncated_bytes} byte(s) discarded")
        self.rebuild()
        srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        if os.name != "nt":
            srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        srv.bind(self.addr)
        srv.listen(32)
        srv.settimeout(0.2)
        self._srv = srv
        self.alive = True
        self._thr = threading.Thread(target=self._accept_loop, daemon=True)
        self._thr.start()
        self.after_boot()

    def _accept_loop(self):
        srv = self._srv
        while self.alive:
            try:
                conn, _ = srv.accept()
            except socket.timeout:
                continue
            except OSError:
                break
            threading.Thread(target=self._serve, args=(conn,), daemon=True).start()

    def _serve(self, conn):
        try:
            conn.settimeout(5)
            line = conn.makefile("rb").readline()
            if not line:
                return
            reply = self.handle(json.loads(line))
            if not self.alive:
                return                                   # crash giữa chừng: KHÔNG trả lời
            TRACE.mark(self.name, "SEND:" + reply["type"], reply.get("tx"))
            conn.sendall((json.dumps(reply) + "\n").encode())
            pc, self._post_crash = self._post_crash, None
            if pc:
                self.crash(pc)                           # crash NGAY SAU khi gửi reply
        except NodeCrashed:
            pass
        except (OSError, ValueError):
            pass
        finally:
            try:
                conn.close()
            except OSError:
                pass

    def _close_server(self):
        self.alive = False
        srv = self._srv
        if srv is not None:
            try:
                srv.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            try:
                srv.close()
            except OSError:
                pass
        if self._thr and self._thr is not threading.current_thread():
            self._thr.join(timeout=1.0)
        if self.wal:
            self.wal.close()

    def crash(self, where="injected"):
        """Giả lập crash: mất RAM, đóng socket, WAL đã fsync vẫn còn trên đĩa."""
        if not self.alive:
            return
        TRACE.say(self.name, f"*** CRASH at {where} *** (volatile state lost, WAL on disk survives)")
        self._close_server()
        if self.on_crash:
            self.on_crash()

    def shutdown(self):
        """Dừng êm (dọn dẹp cuối kịch bản) - không in CRASH."""
        self._close_server()

    def maybe_crash(self, point):
        if point in self.crash_points:
            self.crash_points.discard(point)
            self.crash(point)
            raise NodeCrashed()

    def log(self, tx, rtype, **data):
        lsn = self.wal.append(tx, rtype, **data)
        TRACE.mark(self.name, "WAL:" + rtype, tx)
        return lsn

    def say(self, text):
        TRACE.say(self.name, text)
