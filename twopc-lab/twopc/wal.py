"""Write-Ahead Log trên stable storage (file) - append-only, CRC32 mỗi record, fsync đồng bộ.

Định dạng 1 dòng:  <crc32 của payload>\t<payload JSON>\n
Recovery: đọc từ đầu, dừng ở record đầu tiên hỏng/đứt (torn write) và cắt bỏ phần đuôi.
"""
import json
import os
import threading
import zlib

from .common import NodeCrashed


class WAL:
    def __init__(self, path, sync=True):
        self.path = path
        self.sync = sync
        self.lock = threading.Lock()
        self.fsyncs = 0
        self.truncated_bytes = 0
        os.makedirs(os.path.dirname(os.path.abspath(path)), exist_ok=True)
        self.records = self._recover()
        self.lsn = self.records[-1]["lsn"] if self.records else 0
        self.f = open(path, "ab")

    def _recover(self):
        recs, good = [], 0
        if not os.path.exists(self.path):
            return recs
        with open(self.path, "rb") as fh:
            data = fh.read()
        for line in data.splitlines(keepends=True):
            if not line.endswith(b"\n"):
                break                                    # đứt giữa chừng (torn write)
            crc, _, payload = line[:-1].partition(b"\t")
            try:
                if int(crc) != zlib.crc32(payload):
                    break                                # sai checksum
                recs.append(json.loads(payload))
            except ValueError:
                break
            good += len(line)
        if good < len(data):
            self.truncated_bytes = len(data) - good
            with open(self.path, "r+b") as fh:
                fh.truncate(good)
        return recs

    def append(self, tx, rtype, **data):
        """Ghi 1 record và fsync trước khi return (WRITE-AHEAD: gọi hàm này TRƯỚC khi gửi message)."""
        with self.lock:
            if self.f.closed:
                raise NodeCrashed()
            self.lsn += 1
            rec = {"lsn": self.lsn, "tx": tx, "type": rtype}
            rec.update(data)
            payload = json.dumps(rec, sort_keys=True).encode()
            self.f.write(b"%d\t" % zlib.crc32(payload) + payload + b"\n")
            self.f.flush()
            if self.sync:
                os.fsync(self.f.fileno())
                self.fsyncs += 1
            self.records.append(rec)
            return self.lsn

    def types(self, tx):
        return [r["type"] for r in self.records if r["tx"] == tx]

    def close(self):
        with self.lock:
            if not self.f.closed:
                self.f.close()
