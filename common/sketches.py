"""Streaming-algorithm building blocks used by the stages.

Bloom filter, HyperLogLog, DGIM, reservoir sampling and MinHash are implemented here so that every
parameter is visible and reportable.  HLL and the hashing helpers are vectorised with numpy.
"""
import math
import random
import numpy as np
import mmh3

MASK64 = np.uint64(0xFFFFFFFFFFFFFFFF)


def splitmix64(x):
    """Vectorised SplitMix64 mixer: uint64 array -> well-mixed uint64 array."""
    x = np.asarray(x, dtype=np.uint64)
    with np.errstate(over="ignore"):
        x = x + np.uint64(0x9E3779B97F4A7C15)
        z = x
        z = (z ^ (z >> np.uint64(30))) * np.uint64(0xBF58476D1CE4E5B9)
        z = (z ^ (z >> np.uint64(27))) * np.uint64(0x94D049BB133111EB)
        return z ^ (z >> np.uint64(31))


# ----------------------------------------------------------------------------- Bloom filter
class BloomFilter:
    """Standard Bloom filter, m bits / k hashes sized from (expected items, target FP rate).
    Positions come from double hashing of one 128-bit MurmurHash3 (h1 + i*h2 mod m)."""

    def __init__(self, expected_items, fp_target):
        self.n_expected = expected_items
        self.fp_target = fp_target
        self.m = int(math.ceil(-expected_items * math.log(fp_target) / (math.log(2) ** 2)))
        self.k = max(1, int(round(self.m / expected_items * math.log(2))))
        self.bits = np.zeros(self.m, dtype=np.uint8)   # one byte per bit for speed (m is ~2M)
        self.inserted = 0

    def _positions(self, item: str):
        h1, h2 = mmh3.hash64(item, signed=False)
        h2 |= 1
        return [(h1 + i * h2) % self.m for i in range(self.k)]

    def check_and_add(self, item: str) -> bool:
        """Returns True if the item was (probably) already present, then inserts it."""
        pos = self._positions(item)
        present = bool(self.bits[pos].all())
        if not present:
            self.bits[pos] = 1
            self.inserted += 1
        return present

    def theoretical_fp(self, n=None):
        n = self.inserted if n is None else n
        return (1 - math.exp(-self.k * n / self.m)) ** self.k

    def params(self):
        return {"bit_array_size": self.m, "num_hashes": self.k, "inserted_ids": self.inserted,
                "expected_items": self.n_expected, "fp_target": self.fp_target,
                "fill_ratio": round(float(self.bits.mean()), 4),
                "theoretical_fp_now": round(self.theoretical_fp(), 5)}


# ----------------------------------------------------------------------------- HyperLogLog
class HyperLogLog:
    """HyperLogLog with 2^p registers; input are non-negative integers (route keys)."""

    def __init__(self, p=12):
        assert 10 <= p <= 16, "this implementation supports precision 10..16"
        self.p = p
        self.m = 1 << p
        self.reg = np.zeros(self.m, dtype=np.uint8)
        self.alpha = 0.7213 / (1 + 1.079 / self.m)

    def add_many(self, ints):
        if len(ints) == 0:
            return
        h = splitmix64(np.asarray(ints, dtype=np.uint64))
        idx = (h >> np.uint64(64 - self.p)).astype(np.int64)
        rest = h & np.uint64((1 << (64 - self.p)) - 1)
        rest = rest >> np.uint64(max(0, (64 - self.p) - 52))      # keep <= 52 bits -> exact in float64
        nbits = min(52, 64 - self.p)
        _, e = np.frexp(rest.astype(np.float64))                   # e = bit_length(rest) (0 for rest==0)
        rho = (nbits - e + 1).astype(np.uint8)
        np.maximum.at(self.reg, idx, rho)

    def estimate(self):
        z = np.sum(np.power(2.0, -self.reg.astype(np.float64)))
        e = self.alpha * self.m * self.m / z
        v = int(np.count_nonzero(self.reg == 0))
        if e <= 2.5 * self.m and v > 0:
            e = self.m * math.log(self.m / v)                      # linear counting for small ranges
        return e

    def memory_bytes(self):
        return self.m  # one byte per register as stored (6 bits/register would suffice -> 0.75 * m)

    def params(self):
        return {"precision_p": self.p, "registers_m": self.m,
                "expected_rel_std_err_pct": round(100 * 1.04 / math.sqrt(self.m), 3)}


# ----------------------------------------------------------------------------- DGIM
class DGIM:
    """DGIM counting of 1s in the last N bits of a binary stream (Datar-Gionis-Indyk-Motwani).

    Buckets are stored by size: levels[i] holds the end-timestamps of buckets covering 2^i ones,
    newest first.  At most `r` buckets of each size are kept (r=2 is the classic version), when a
    size has r+1 buckets the two OLDEST are merged into one bucket of the next size whose timestamp
    is the more recent of the two.  Only 1-bits create work; 0-bits just advance the clock.
    Error for a query is at most 1/(r-1)... for r=2 the worst case is 50% of the true count.
    """

    def __init__(self, N=10000, r=2):
        self.N = N
        self.r = r
        self.t = 0
        self.levels = []          # list of lists, each newest -> oldest
        # exact baseline: ring buffer with cumulative number of ones
        self._cum = np.zeros(N + 1, dtype=np.int64)
        self._ones_total = 0

    # -- update
    def add_bits(self, bits):
        r = self.r
        levels = self.levels
        t = self.t
        cum = self._cum
        total = self._ones_total
        Np1 = self.N + 1
        N = self.N
        for b in bits:
            t += 1
            if b:
                # expire the oldest bucket(s) BEFORE merging, otherwise an expired bucket could be
                # merged with a live one and its ones would wrongly stay inside the window
                limit = t - N
                for lv in reversed(levels):
                    while lv and lv[-1] <= limit:
                        lv.pop()
                    if lv:
                        break
                total += 1
                levels_idx = 0
                if not levels:
                    levels.append([])
                levels[0].insert(0, t)
                while len(levels[levels_idx]) > r:
                    lv = levels[levels_idx]
                    lv.pop()                       # oldest of the two oldest ...
                    newer = lv.pop()               # ... is dropped, the more recent timestamp survives
                    levels_idx += 1
                    if levels_idx == len(levels):
                        levels.append([])
                    levels[levels_idx].insert(0, newer)
            cum[t % Np1] = total
        self.t = t
        self._ones_total = total
        self._expire()

    def _expire(self):
        limit = self.t - self.N
        for lv in self.levels:
            while lv and lv[-1] <= limit:
                lv.pop()

    # -- queries
    def estimate(self, k):
        """Estimated number of 1s among the last k bits (k <= N)."""
        limit = self.t - k
        items = []
        for i, lv in enumerate(self.levels):
            sz = 1 << i
            for ts in lv:
                if ts > limit:
                    items.append((ts, sz))
        if not items:
            return 0.0
        items.sort()                                   # oldest first
        total = sum(sz for _, sz in items)
        return total - items[0][1] / 2.0

    def exact(self, k):
        if self.t == 0:
            return 0
        k = min(k, self.t)
        return int(self._ones_total - self._cum[(self.t - k) % (self.N + 1)])

    def n_buckets(self):
        return sum(len(lv) for lv in self.levels)


# ----------------------------------------------------------------------------- reservoir sampling
class Reservoir:
    """Algorithm R over (fare, distance) pairs plus exact running sums for the baseline."""

    def __init__(self, k, seed=0):
        self.k = k
        self.rng = random.Random(seed)
        self.fare = []
        self.dist = []
        self.n = 0
        self.sum_fare = 0.0
        self.sum_dist = 0.0

    def add_many(self, fares, dists):
        k = self.k
        rnd = self.rng.random
        n = self.n
        F, D = self.fare, self.dist
        for f, d in zip(fares, dists):
            n += 1
            if n <= k:
                F.append(f)
                D.append(d)
            else:
                j = int(rnd() * n)
                if j < k:
                    F[j] = f
                    D[j] = d
        self.n = n
        self.sum_fare += float(np.sum(fares))
        self.sum_dist += float(np.sum(dists))

    def report(self):
        if self.n == 0:
            return None
        ef, ed = self.sum_fare / self.n, self.sum_dist / self.n
        sf, sd = float(np.mean(self.fare)), float(np.mean(self.dist))
        return {"k": self.k, "sample_size": len(self.fare),
                "exact_mean_fare": round(ef, 4), "sample_mean_fare": round(sf, 4),
                "error_pct": round(abs(sf - ef) / ef * 100, 3) if ef else None,
                "exact_mean_distance": round(ed, 4), "sample_mean_distance": round(sd, 4),
                "distance_error_pct": round(abs(sd - ed) / ed * 100, 3) if ed else None}


# ----------------------------------------------------------------------------- MinHash / LSH helpers
MINHASH_PRIME = (1 << 61) - 1


class MinHasher:
    """MinHash with `num_hashes` universal hash functions h(x) = (a*x + b) mod p over small ints."""

    def __init__(self, num_hashes=100, seed=1234):
        rng = np.random.default_rng(seed)
        self.a = rng.integers(1, 1 << 31, size=num_hashes, dtype=np.int64)
        self.b = rng.integers(0, 1 << 31, size=num_hashes, dtype=np.int64)
        self.n = num_hashes

    def signature(self, items):
        x = np.fromiter(items, dtype=np.int64)
        # values stay < 2^31 * 2^9 + 2^31 -> no int64 overflow; mod a prime larger than the domain
        h = (self.a[:, None] * x[None, :] + self.b[:, None]) % 2147483647
        return h.min(axis=1)


def jaccard(a, b):
    inter = len(a & b)
    union = len(a) + len(b) - inter
    return inter / union if union else 0.0


def lsh_candidates(sigs, bands, rows):
    """sigs: dict zone -> signature (np array). Returns set of (z1,z2) pairs sharing a bucket in >=1 band."""
    cands = set()
    zones = list(sigs)
    for bnd in range(bands):
        buckets = {}
        lo, hi = bnd * rows, (bnd + 1) * rows
        for z in zones:
            key = sigs[z][lo:hi].tobytes()
            buckets.setdefault(key, []).append(z)
        for members in buckets.values():
            if len(members) > 1:
                members.sort()
                for i in range(len(members)):
                    for j in range(i + 1, len(members)):
                        cands.add((members[i], members[j]))
    return cands
