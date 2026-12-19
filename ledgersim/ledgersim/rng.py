"""A small, integer-only, seedable PRNG (SplitMix64).

Python's ``random`` module only promises the same ``random()`` stream across versions, not the
same ``randrange``/``choice`` results. Dataset bytes must be reproducible from (generator version,
workload), so every draw here uses integer arithmetic only and is identical on every platform and
Python version. Each scenario (and each reorder jitter) has its own stream derived from the seed,
so any scenario can be regenerated without generating the ones before it.
"""

MASK64 = (1 << 64) - 1
_GAMMA = 0x9E3779B97F4A7C15

STREAM_SCENARIO = 1
STREAM_JITTER = 2


def splitmix64(x):
    x = (x + _GAMMA) & MASK64
    z = x
    z = ((z ^ (z >> 30)) * 0xBF58476D1CE4E5B9) & MASK64
    z = ((z ^ (z >> 27)) * 0x94D049BB133111EB) & MASK64
    return z ^ (z >> 31)


def mix(*parts):
    """Derive a stream seed from integers (seed, stream id, index, ...)."""
    h = 0x243F6A8885A308D3
    for p in parts:
        h = splitmix64(h ^ (p & MASK64))
    return h


def threshold(p):
    """Probability p in [0, 1] as an integer compared against 53 random bits."""
    return int(p * (1 << 53))


class Rng:
    __slots__ = ("_s",)

    def __init__(self, seed):
        self._s = seed & MASK64

    def u64(self):
        self._s = (self._s + _GAMMA) & MASK64
        z = self._s
        z = ((z ^ (z >> 30)) * 0xBF58476D1CE4E5B9) & MASK64
        z = ((z ^ (z >> 27)) * 0x94D049BB133111EB) & MASK64
        return z ^ (z >> 31)

    def below(self, n):
        """Uniform-ish integer in [0, n). The modulo bias is irrelevant here; determinism is the point."""
        return self.u64() % n

    def between(self, lo, hi):
        """Integer in [lo, hi], inclusive."""
        return lo + self.u64() % (hi - lo + 1)

    def chance(self, thresh):
        return (self.u64() >> 11) < thresh
