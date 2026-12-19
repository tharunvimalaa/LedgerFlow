import unittest

from helpers import TempDirCase  # noqa: F401  (adds the package to sys.path)
from ledgersim.config import ConfigError, Workload, parse_count
from ledgersim.rng import Rng, mix, threshold


class RngTest(unittest.TestCase):
    def test_splitmix64_reference_vectors(self):
        # Published SplitMix64 outputs for seed 0 (Vigna): the generator is the standard one, not a lookalike.
        r = Rng(0)
        self.assertEqual([r.u64() for _ in range(3)],
                         [0xE220A8397B1DCDAF, 0x6E789E6AA1B965F4, 0x06C45D188009454F])

    def test_streams_are_independent_and_reproducible(self):
        self.assertEqual(mix(1, 1, 5), mix(1, 1, 5))
        self.assertNotEqual(mix(1, 1, 5), mix(1, 1, 6))
        self.assertNotEqual(mix(1, 1, 5), mix(2, 1, 5))
        self.assertNotEqual(mix(1, 1, 5), mix(1, 2, 5))

    def test_bounds_and_probability_edges(self):
        r = Rng(7)
        self.assertTrue(all(0 <= r.below(10) < 10 for _ in range(1000)))
        self.assertTrue(all(5 <= r.between(5, 9) <= 9 for _ in range(1000)))
        self.assertFalse(any(r.chance(threshold(0.0)) for _ in range(1000)))
        self.assertTrue(all(r.chance(threshold(1.0)) for _ in range(1000)))


class ConfigTest(unittest.TestCase):
    def test_counts(self):
        self.assertEqual([parse_count(t) for t in ("100", "1k", "10K", "100k", "1m", "10M", "1_000")],
                         [100, 1000, 10_000, 100_000, 1_000_000, 10_000_000, 1000])
        with self.assertRaises(ConfigError):
            parse_count("ten")

    def test_invalid_workloads_are_refused(self):
        bad = [dict(events=0), dict(tenants=0), dict(tenant_prefix="Bad_Prefix"), dict(distribution="zipf"),
               dict(early_rate=1.5), dict(min_amount_minor=10, max_amount_minor=5), dict(reorder_window=-1),
               dict(max_amount_minor=(1 << 62) + 1), dict(invoice_sources=("Billing",)),
               dict(invoice_sources=("a", "a")), dict(kind_weights=(("nonsense", 1),)),
               dict(kind_weights=(("exact", 0),)), dict(start="2026-01-01"), dict(seed=-1)]
        for kw in bad:
            with self.subTest(kw=kw), self.assertRaises(ConfigError):
                Workload(**kw).validate()

    def test_round_trip_and_hash_are_stable(self):
        w = Workload(seed=9, events=500).validate()
        self.assertEqual(Workload.from_dict(w.to_dict()), w)
        self.assertEqual(w.sha256(), Workload(seed=9, events=500).sha256())
        self.assertNotEqual(w.sha256(), Workload(seed=10, events=500).sha256())


if __name__ == "__main__":
    unittest.main()
