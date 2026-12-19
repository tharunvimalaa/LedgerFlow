import os
import sys
import tempfile
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, ".."))                         # benchmarks/ (ledgerbench)
sys.path.append(os.path.join(HERE, "..", "..", "ledgersim", "tests"))  # LedgerSim's stand-in API (after ours: both have helpers)

import ledgerbench  # noqa: E402,F401  (puts ledgersim on sys.path)
from ledgersim.config import Workload  # noqa: E402
from ledgersim.generate import generate  # noqa: E402


def pairs_of(dataset):
    import json
    with open(os.path.join(dataset, "events.jsonl")) as ef, open(os.path.join(dataset, "expected.jsonl")) as xf:
        for e, x in zip(ef, xf):
            yield json.loads(e), json.loads(x)


class DatasetCase(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.tmp = self._tmp.name

    def dataset(self, events=400, seed=5, tenants=3, name="d"):
        out = os.path.join(self.tmp, name)
        generate(Workload(events=events, seed=seed, tenants=tenants).validate(), out)
        return out
