import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from twopc.common import TRACE   # noqa: E402
from twopc.scenarios import SCENARIOS, Checker, run_scenario   # noqa: E402

BASE = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "runtime", "unittest")


class TestScenarios(unittest.TestCase):
    """Mỗi kịch bản = 1 test; mọi [CHECK] của kịch bản phải PASS."""


def _make(i, sid, title, fn):
    def t(self):
        TRACE.echo = False
        chk = Checker()
        run_scenario(sid, title, fn, BASE, 23000 + 10 * i, chk, show_wal=False)
        bad = [r for r in chk.results if not r[3]]
        self.assertEqual(bad, [], f"failed checks: {bad}")
    return t


for i, (sid, title, fn) in enumerate(SCENARIOS):
    setattr(TestScenarios, f"test_{sid}", _make(i, sid, title, fn))

if __name__ == "__main__":
    unittest.main(verbosity=2)
