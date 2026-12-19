import json
import os
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from ledgersim.config import Workload  # noqa: E402
from ledgersim.generate import generate  # noqa: E402


def lines(path):
    with open(path, "r", encoding="utf-8") as f:
        for line in f:
            yield json.loads(line)


def read_bytes(path):
    with open(path, "rb") as f:
        return f.read()


def load_json(path):
    with open(path, "r", encoding="utf-8") as f:
        return json.load(f)


class TempDirCase(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.tmp = self._tmp.name

    def dataset(self, name="d", **kw):
        kw.setdefault("events", 1000)
        cfg = Workload(**kw).validate()
        out = os.path.join(self.tmp, name)
        manifest = generate(cfg, out)
        return out, manifest
