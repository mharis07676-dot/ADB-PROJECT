"""A miniature client database and backup agent.

The real agents are out of scope (section 1.3), but integrity (Test 5) and
point-in-time restore (Test 7) are only meaningful if there are real artifacts
with real checksums. This module provides:

  SimDatabase  - a key/value store whose writes are timestamped (the "WAL")
  Vault        - writes full / incremental / log artifacts as files, returns
                 their SHA-256, and re-verifies them on read
  restore()    - rebuilds the database state at a target time from a recovery
                 chain returned by the catalog (recovery_chain())

Times are integer seconds since T0 so expected results are exact.
"""
import datetime as dt
import hashlib
import json
import os
import random
import stat

T0 = dt.datetime(2026, 12, 1, tzinfo=dt.timezone.utc)


def at(seconds):
    return T0 + dt.timedelta(seconds=seconds)


class ChecksumError(Exception):
    pass


class SimDatabase:
    def __init__(self, seed=1, keys=40):
        self.rng = random.Random(seed)
        self.keys = [f"k{i}" for i in range(keys)]
        self.ops = []                                    # (t, key, value), t strictly increasing

    def write(self, t_from, t_to, n):
        times = sorted(self.rng.sample(range(t_from + 1, t_to + 1), n))
        for t in times:
            self.ops.append((t, self.rng.choice(self.keys), self.rng.randrange(10 ** 9)))

    def state_at(self, t):
        state = {}
        for ts, k, v in self.ops:
            if ts <= t:
                state[k] = v
        return state

    def ops_between(self, t0, t1):
        return [[ts, k, v] for ts, k, v in self.ops if t0 < ts <= t1]


def sha256_bytes(b):
    return hashlib.sha256(b).hexdigest()


class Vault:
    """Directory of backup artifacts. `immutable=True` mimics the off-site WORM copy."""

    def __init__(self, root):
        self.root = root
        os.makedirs(root, exist_ok=True)

    def _write(self, name, payload):
        data = json.dumps(payload, sort_keys=True).encode()
        path = os.path.join(self.root, name)
        with open(path, "wb") as f:
            f.write(data)
        return path, sha256_bytes(data)

    def full(self, name, sim, t):
        return self._write(name, {"type": "full", "at": t, "state": sim.state_at(t)})

    def incremental(self, name, sim, t_prev, t):
        changes = {}
        for ts, k, v in sim.ops:
            if t_prev < ts <= t:
                changes[k] = v
        return self._write(name, {"type": "incremental", "from": t_prev, "at": t, "changes": changes})

    def log(self, name, sim, t_prev, t):
        return self._write(name, {"type": "log", "from": t_prev, "at": t,
                                  "ops": sim.ops_between(t_prev, t)})

    def checksum(self, path):
        with open(path, "rb") as f:
            return sha256_bytes(f.read())

    def read_verified(self, path, expected):
        with open(path, "rb") as f:
            data = f.read()
        got = sha256_bytes(data)
        if got != expected:
            raise ChecksumError(f"{os.path.basename(path)}: expected {expected[:12]}..., got {got[:12]}...")
        return json.loads(data)

    @staticmethod
    def corrupt(path, offset=10):
        """Flip one byte of the artifact - what bit-rot or tampering looks like."""
        os.chmod(path, stat.S_IWRITE | stat.S_IREAD)
        with open(path, "r+b") as f:
            f.seek(offset)
            b = f.read(1)
            f.seek(offset)
            f.write(bytes([b[0] ^ 0xFF]))

    @staticmethod
    def make_immutable(path):
        os.chmod(path, stat.S_IREAD)


def restore(vault, chain, target_t):
    """Apply a recovery chain (rows from recovery_chain()) up to target_t.
    Every artifact is checksum-verified before it is used."""
    state, covered = {}, 0
    for link in chain:                                   # already ordered by seq
        doc = vault.read_verified(link["locator"], link["checksum"].strip())
        if doc["type"] == "full":
            state, covered = dict(doc["state"]), doc["at"]
        elif doc["type"] == "incremental":
            state.update(doc["changes"])
            covered = doc["at"]
        else:                                            # replay only what is not yet covered
            for ts, k, v in doc["ops"]:
                if covered < ts <= target_t:
                    state[k] = v
    return state
