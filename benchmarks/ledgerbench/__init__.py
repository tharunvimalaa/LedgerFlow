"""LedgerBench: a reusable open-loop benchmark harness for LedgerFlow (Stage 1H.0; distributed system 2H.0). Python
standard library only.

It drives a system through its HTTP ingestion API with a constant arrival rate, using LedgerSim datasets, and checks
the resulting ledger against LedgerSim's ground truth and the Java audits. It is target-agnostic: a system is an
object with the small interface of `systems.SystemUnderTest`, so a Kafka-backed variant can later be compared
with the synchronous baseline using the same generator, metrics and checks.
"""

import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "ledgersim"))      # LedgerSim is a sibling package; it is the only shared code

HARNESS_VERSION = "2.0.0"      # 2H.0: distributed system, committed-state progress, pairing
RESULT_SCHEMA = "ledgerbench.result.v3"   # v2 + system, progress, distributed, host, protocol
