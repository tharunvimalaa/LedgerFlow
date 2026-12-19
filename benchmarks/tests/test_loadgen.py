import json
import os
import unittest
from collections import defaultdict

from benchhelpers import DatasetCase, pairs_of

from fake_api import FakeApi
from ledgerbench.histogram import LatencyHistogram
from ledgersim.replay import Client
from ledgerbench.loadgen import LoadConfig, backlog_summary, run_load


class HistogramTest(unittest.TestCase):
    def test_percentiles_are_within_the_stated_precision_and_max_is_exact(self):
        h = LatencyHistogram(0.01)
        values = [i / 1000.0 for i in range(1, 10001)]                  # 1 ms .. 10 s, uniform
        for v in values:
            h.record(v)
        for p in (50, 95, 99):
            exact = values[int(len(values) * p / 100) - 1]
            got = h.percentile(p)
            self.assertGreaterEqual(got, exact * 0.999)
            self.assertLessEqual(got, exact * 1.0101, p)
        self.assertEqual(h.percentile(100), 10.0)
        self.assertEqual(h.max, 10.0)
        self.assertEqual(h.count, 10000)

    def test_memory_is_bounded_whatever_the_sample_count(self):
        h = LatencyHistogram()
        for i in range(200000):
            h.record(0.001 + (i % 1000) * 0.0001)
        self.assertLess(len(h.buckets), 400)

    def test_merge_equals_recording_everything_in_one(self):
        a, b, c = LatencyHistogram(), LatencyHistogram(), LatencyHistogram()
        for i in range(1, 500):
            (a if i % 2 else b).record(i / 100.0)
            c.record(i / 100.0)
        a.merge(b)
        self.assertEqual((a.count, a.max, a.buckets), (c.count, c.max, c.buckets))


class LoadGeneratorTest(DatasetCase):
    def run_against(self, out, cfg, **api_kw):
        with FakeApi(out, **api_kw) as api:
            total = sum(1 for _ in pairs_of(out))
            result = run_load(pairs_of(out), total, cfg, "127.0.0.1", api.port)
            return result, api

    def test_the_arrival_rate_is_constant_and_measured_correctly(self):
        out = self.dataset(events=600)
        cfg = LoadConfig(rate=200, warmup_s=1, duration_s=2, workers=8)       # 200 + 400 + 0 tail = 600
        result, _ = self.run_against(out, cfg)
        self.assertTrue(result["complete"])
        self.assertEqual(result["arrivals"], {"scheduled": 600, "warmup": 200, "measure": 400, "tail": 0})
        t = result["throughput"]
        self.assertAlmostEqual(t["cohort_arrivals_per_s"], 200, delta=0.01)
        self.assertAlmostEqual(t["completed_in_window_per_s"], 200, delta=20)   # 10% on a loaded laptop
        self.assertFalse(result["shed"]["saturated"])
        lag = result["coordinated_omission"]["generator_lag_ms"]
        self.assertEqual(lag["count"], 600)            # every arrival's lateness is measured; whether it warns depends on
        self.assertLess(lag["p50"], 50)                # machine load (it fires on a busy host, by design), so it is not asserted
        self.assertEqual(result["delivery_accounting"]["accounting"]["genuine_failure"], 0)
        self.assertEqual(result["delivery_accounting"]["accounting"]["mismatch"], 0)

    def test_phases_split_warmup_measurement_and_tail_and_only_the_window_is_in_the_latency(self):
        out = self.dataset(events=500)
        cfg = LoadConfig(rate=250, warmup_s=0.4, duration_s=1.0, workers=4)    # 100 / 250 / 150 tail
        result, _ = self.run_against(out, cfg)
        self.assertEqual(result["arrivals"], {"scheduled": 500, "warmup": 100, "measure": 250, "tail": 150})
        self.assertEqual(result["delivered"]["by_phase"], {"warmup": 100, "measure": 250, "tail": 150, "catchup": 0})
        self.assertEqual(result["latency_ms"]["service_cohort"]["count"], 250)

    def test_a_stall_is_charged_to_the_arrivals_that_waited_behind_it(self):
        """Coordinated omission: a closed-loop tool would report only the stalled request; the open loop reports
        the 100 arrivals that were due during the stall."""
        out = self.dataset(events=300)
        cfg = LoadConfig(rate=100, warmup_s=0, duration_s=3, workers=1)
        result, _ = self.run_against(out, cfg, delay=lambda seq: 1.0 if seq == 100 else 0)
        co = result["coordinated_omission"]
        lat = result["latency_ms"]
        self.assertGreaterEqual(lat["service_cohort"]["max"], 1000)
        self.assertLess(lat["service_cohort"]["p99"], 200)                    # what a closed-loop tool would print
        self.assertGreaterEqual(lat["scheduled_cohort"]["p99"], 800)          # what the arrivals actually experienced
        self.assertGreater(co["understatement_factor_p99"], 4)
        self.assertGreaterEqual(lat["dispatch_lag_cohort"]["max"], 900)
        self.assertTrue(result["complete"])

    def test_overload_sheds_boundedly_and_the_catch_up_still_completes_the_dataset_in_order(self):
        out = self.dataset(events=400)
        cfg = LoadConfig(rate=400, warmup_s=0, duration_s=1, workers=2, max_backlog=4)    # 2 queued per worker
        result, api = self.run_against(out, cfg, delay=lambda seq: 0.02)
        shed = result["shed"]
        self.assertTrue(shed["saturated"])
        self.assertGreater(shed["arrivals_shed"], 0)
        self.assertEqual(shed["delivered_in_catchup"], shed["arrivals_shed"])
        self.assertEqual(result["delivered"]["total"], 400)                    # nothing lost, nothing sent twice
        self.assertEqual(sum(result["delivered"]["by_phase"].values()), 400)
        self.assertTrue(result["complete"])
        self.assertEqual(result["delivery_accounting"]["accounting"]["mismatch"], 0)   # per-scenario order preserved
        order = defaultdict(list)
        for _t, _p, body in api.requests:
            order[(body.get("external_ref") or body["payment_ref"]).split("-")[1]].append(body)
        want = defaultdict(list)
        for ev, _ in pairs_of(out):
            b = ev["body"]
            want[(b.get("external_ref") or b["payment_ref"]).split("-")[1]].append(b)
        self.assertEqual(order, want)
        self.assertLess(result["throughput"]["completed_in_window_per_s"], 400)
        self.assertGreater(result["shed"]["shed_in_measure_window"], 0)

    def test_more_shedding_than_the_cap_aborts_the_run_as_invalid_instead_of_growing_memory(self):
        out = self.dataset(events=400)
        cfg = LoadConfig(rate=400, warmup_s=0, duration_s=1, workers=2, max_backlog=2, max_shed=10)
        result, _ = self.run_against(out, cfg, delay=lambda seq: 0.05)
        self.assertTrue(result["aborted_for_overload"])
        self.assertFalse(result["complete"])
        self.assertLessEqual(result["shed"]["arrivals_shed"], 11)

    def test_failures_are_reported_and_too_many_abort_the_run(self):
        out = self.dataset(events=300)
        faults = {seq: ("status", 500) for seq in range(1, 301)}
        cfg = LoadConfig(rate=300, warmup_s=0, duration_s=1, workers=2, max_problems=5)
        result, _ = self.run_against(out, cfg, faults=faults)
        acc = result["delivery_accounting"]["accounting"]
        self.assertGreater(acc["genuine_failure"], 0)
        self.assertTrue(result["aborted"])
        self.assertFalse(result["complete"])
        self.assertEqual(result["http_status_measure"].get("500", 0) > 0, True)
        self.assertEqual(result["throughput"]["completed_as_expected_in_window_per_s"], 0)

    # ---- deadline and worker failure ------------------------------------------------------------------
    def timed(self, out, cfg, factory=None, **api_kw):
        import time
        started = time.monotonic()
        with FakeApi(out, **api_kw) as api:
            total = sum(1 for _ in pairs_of(out))
            kw = {"client_factory": factory(api)} if factory else {}
            result = run_load(pairs_of(out), total, cfg, "127.0.0.1", api.port, **kw)
        return result, time.monotonic() - started

    def test_the_deadline_stops_a_run_that_is_still_scheduling(self):
        out = self.dataset(events=400)
        cfg = LoadConfig(rate=20, warmup_s=0, duration_s=20, workers=2, max_run_s=1.0)      # 400 arrivals would take 20 s
        result, elapsed = self.timed(out, cfg)
        self.assertLess(elapsed, 6)
        self.assertTrue(result["deadline"]["exceeded"])
        self.assertEqual(result["deadline"]["exceeded_during"], "scheduling")
        self.assertTrue(result["aborted"] and not result["complete"])
        self.assertLess(result["arrivals"]["scheduled"], 400)

    def test_the_deadline_stops_a_queue_drain_that_would_take_far_too_long(self):
        out = self.dataset(events=200)
        cfg = LoadConfig(rate=2000, warmup_s=0, duration_s=0.1, workers=1, max_backlog=1000, max_run_s=0.6, timeout=5)
        result, elapsed = self.timed(out, cfg, delay=lambda seq: 0.1)        # 200 x 0.1 s = 20 s of queued work
        self.assertLess(elapsed, 4)                                          # not 20 s: the queue is discarded at the deadline
        self.assertTrue(result["deadline"]["exceeded"])
        self.assertEqual(result["deadline"]["exceeded_during"], "queue drain")
        self.assertFalse(result["complete"])
        self.assertLess(result["delivered"]["total"], 200)
        self.assertEqual(result["deadline"]["stuck_workers_after_grace"], 0)

    def test_the_deadline_stops_the_catch_up_of_shed_arrivals(self):
        out = self.dataset(events=200)
        cfg = LoadConfig(rate=2000, warmup_s=0, duration_s=0.1, workers=1, max_backlog=1, max_shed=10000, max_run_s=0.8,
                         timeout=5)
        result, elapsed = self.timed(out, cfg, delay=lambda seq: 0.05)
        self.assertLess(elapsed, 5)
        self.assertGreater(result["shed"]["arrivals_shed"], 0)
        self.assertTrue(result["deadline"]["exceeded"])
        self.assertIn(result["deadline"]["exceeded_during"], ("queue drain", "catch-up"))
        self.assertFalse(result["complete"])

    def test_a_worker_that_raises_aborts_the_run_without_hanging_and_is_reported(self):
        out = self.dataset(events=300)

        def factory(api):
            class Exploding(Client):
                calls = 0

                def send(self, *a, **kw):
                    Exploding.calls += 1
                    if Exploding.calls == 20:
                        raise RuntimeError("boom")
                    return super().send(*a, **kw)
            return lambda: Exploding("127.0.0.1", api.port, 5.0, 0, 0.2)

        cfg = LoadConfig(rate=300, warmup_s=0, duration_s=1, workers=3, max_run_s=30)
        result, elapsed = self.timed(out, cfg, factory)
        self.assertLess(elapsed, 10)
        self.assertTrue(result["aborted"] and not result["complete"])
        self.assertTrue(any("boom" in e for e in result["errors"]), result["errors"])
        self.assertFalse(result["deadline"]["exceeded"])
        self.assertEqual(result["deadline"]["stuck_workers_after_grace"], 0)

    def test_a_worker_that_cannot_create_its_client_does_not_hang_the_queue_join(self):
        out = self.dataset(events=100)

        def factory(api):
            def make():
                raise OSError("no sockets")
            return make
        cfg = LoadConfig(rate=200, warmup_s=0, duration_s=0.5, workers=2, max_run_s=30)
        result, elapsed = self.timed(out, cfg, factory)
        self.assertLess(elapsed, 10)
        self.assertTrue(result["aborted"] and not result["complete"])
        self.assertTrue(any("no sockets" in e for e in result["errors"]))

    def test_a_failing_dataset_iterator_is_reported_and_shuts_down_cleanly(self):
        out = self.dataset(events=100)
        good = list(pairs_of(out))

        def broken():
            for k, pair in enumerate(good):
                if k == 30:
                    raise ValueError("corrupt line")
                yield pair
        with FakeApi(out) as api:
            result = run_load(broken(), 100, LoadConfig(rate=300, warmup_s=0, duration_s=0.3, workers=2),
                              "127.0.0.1", api.port)
        self.assertTrue(any("corrupt line" in e for e in result["errors"]))
        self.assertFalse(result["complete"])

    # ---- backlog ----------------------------------------------------------------------------------------
    def test_backlog_summary_distinguishes_a_stable_queue_from_a_growing_one(self):
        def series(f):
            return [(t / 4.0, f(t / 4.0), 0) for t in range(0, 4 * 30)]          # 0..30 s, window 5..25 s
        stable = backlog_summary(series(lambda t: 3 + (t % 2)), 5, 25, workers=16, measure_n=8000, rate=400)
        self.assertTrue(stable["stable"])
        growing = backlog_summary(series(lambda t: max(0, (t - 5) * 40)), 5, 25, workers=16, measure_n=8000, rate=400)
        self.assertFalse(growing["stable"])
        self.assertAlmostEqual(growing["slope_per_s"], 40, delta=1)
        self.assertEqual(growing["at_window_start"], 0)
        self.assertGreater(growing["at_window_end"], 700)
        # a backlog that is high but flat is stable by this criterion (it is a queue, not a trend)
        flat = backlog_summary(series(lambda t: 10), 5, 25, workers=16, measure_n=8000, rate=400)
        self.assertTrue(flat["stable"])
        self.assertFalse(backlog_summary([(0, 0, 0)], 5, 25, 16, 8000, 400)["stable"])           # too few samples

    def test_a_run_slower_than_its_offered_rate_has_a_growing_backlog_and_a_fast_one_does_not(self):
        out = self.dataset(events=250)
        fast, _ = self.run_against(out, LoadConfig(rate=50, warmup_s=1, duration_s=4, workers=8))
        self.assertTrue(fast["backlog"]["stable"], fast["backlog"])
        self.assertLessEqual(fast["backlog"]["at_window_end"], 8)
        # 1 worker at ~20/s service vs 50/s offered: the queue must grow through the window
        slow, _ = self.run_against(out, LoadConfig(rate=50, warmup_s=1, duration_s=4, workers=1, max_backlog=500,
                                                   max_run_s=60), delay=lambda seq: 0.05)
        b = slow["backlog"]
        self.assertFalse(b["stable"], b)
        self.assertGreater(b["at_window_end"], b["at_window_start"] + 40)
        self.assertGreater(b["slope_per_s"], 15)

    def test_cohort_and_in_window_throughput_are_reported_separately(self):
        out = self.dataset(events=250)
        result, _ = self.run_against(out, LoadConfig(rate=50, warmup_s=1, duration_s=4, workers=1, max_backlog=500,
                                                     max_run_s=60), delay=lambda seq: 0.03)     # ~33/s capacity
        t = result["throughput"]
        self.assertAlmostEqual(t["cohort_arrivals_per_s"], 50, delta=0.01)
        self.assertAlmostEqual(t["cohort_completed_per_s"], 50, delta=0.01)        # every cohort request finishes eventually
        self.assertLess(t["sent_in_window_per_s"], 42)                              # but fewer were SENT inside the window
        self.assertLess(t["completed_in_window_per_s"], 42)
        self.assertNotIn("achieved_responses_per_s", t)

    def test_invalid_configurations_are_refused(self):
        for kw in ({"rate": 0}, {"duration_s": 0}, {"workers": 0}, {"max_backlog": 1, "workers": 4}, {"max_run_s": 0}):
            args = dict(rate=10, warmup_s=0, duration_s=1, workers=2)
            args.update(kw)
            with self.assertRaises(ValueError, msg=kw):
                LoadConfig(**args)


if __name__ == "__main__":
    unittest.main()
