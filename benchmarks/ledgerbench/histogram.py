"""A fixed-memory latency histogram with geometric buckets.

Memory is bounded (about 1,500 buckets for 1 microsecond to 1,000 seconds) whatever the number of samples, so a
benchmark of any length cannot exhaust memory. A reported percentile is the upper edge of the bucket holding
that rank, so it overstates the true value by at most `precision` (default 1%); the maximum and the minimum
are exact. Values are in seconds.
"""

import math


class LatencyHistogram:
    LOW = 1e-6

    def __init__(self, precision=0.01):
        self.precision = precision
        self._log_factor = math.log1p(precision)
        self.buckets = {}
        self.count = 0
        self.total = 0.0
        self.max = 0.0
        self.min = math.inf

    def record(self, seconds):
        v = max(seconds, 0.0)
        self.count += 1
        self.total += v
        if v > self.max:
            self.max = v
        if v < self.min:
            self.min = v
        idx = 0 if v <= self.LOW else int(math.log(v / self.LOW) / self._log_factor) + 1
        self.buckets[idx] = self.buckets.get(idx, 0) + 1

    def merge(self, other):
        assert other.precision == self.precision
        self.count += other.count
        self.total += other.total
        self.max = max(self.max, other.max)
        self.min = min(self.min, other.min)
        for k, v in other.buckets.items():
            self.buckets[k] = self.buckets.get(k, 0) + v

    def _upper(self, idx):
        return self.LOW if idx == 0 else self.LOW * math.exp(idx * self._log_factor)

    def percentile(self, p):
        """Upper bucket edge of the p-th percentile (0 < p <= 100); the exact maximum for p == 100."""
        if self.count == 0:
            return None
        if p >= 100:
            return self.max
        rank = max(1, math.ceil(self.count * p / 100.0))
        seen = 0
        for idx in sorted(self.buckets):
            seen += self.buckets[idx]
            if seen >= rank:
                return min(self._upper(idx), self.max)
        return self.max

    def summary_ms(self):
        if self.count == 0:
            return {"count": 0}
        ms = lambda x: round(x * 1000.0, 3)
        return {"count": self.count, "min": ms(self.min), "mean": ms(self.total / self.count),
                "p50": ms(self.percentile(50)), "p95": ms(self.percentile(95)), "p99": ms(self.percentile(99)),
                "max": ms(self.max), "precision": self.precision}
