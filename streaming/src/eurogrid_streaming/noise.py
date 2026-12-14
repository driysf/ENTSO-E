"""Randomness that only depends on a key, so that a simulation can be repeated and resumed."""

from hashlib import blake2b


def uniform(*key: object) -> float:
    """Return a number in [0, 1) that is always the same for the same key."""
    digest = blake2b("|".join(map(str, key)).encode(), digest_size=8).digest()
    return int.from_bytes(digest) / 2**64


def between(low: float, high: float, *key: object) -> float:
    """Return a number in [low, high) that is always the same for the same key."""
    return low + (high - low) * uniform(*key)


class SmoothNoise:
    """Values in [0, 1) with mean 0.5 that drift to a new random value every `period_s`."""

    def __init__(self, period_s: float, *key: object) -> None:
        self._period_s = period_s
        self._key = key
        self._step: int | None = None
        self._from = self._to = 0.0

    def at(self, timestamp: float) -> float:
        """Return the value at a moment."""
        step, seconds = divmod(timestamp, self._period_s)
        if step != self._step:
            self._step = int(step)
            self._from = uniform(*self._key, self._step)
            self._to = uniform(*self._key, self._step + 1)
        return self._from + (self._to - self._from) * seconds / self._period_s
