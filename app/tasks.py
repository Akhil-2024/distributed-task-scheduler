"""Bounded, side-effect-free task handlers."""
import hashlib
import json
import math
import time


def fingerprint(data):
    return hashlib.sha256(json.dumps(data, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()).hexdigest()


def backoff(attempts):
    return 2 ** min(10, max(1, attempts))


def execute(kind, payload):
    if kind == "sum":
        numbers = payload.get("numbers")
        if not isinstance(numbers, list) or not 1 <= len(numbers) <= 10000:
            raise ValueError("numbers must contain 1..10000 values")
        if any(type(n) not in (int, float) or not math.isfinite(n) for n in numbers):
            raise ValueError("numbers must be finite numeric values")
        result = math.fsum(numbers)
        if not math.isfinite(result):
            raise ValueError("result must be finite")
        return {"sum": result}
    if kind == "sleep":
        ms = payload.get("duration_ms")
        if type(ms) is not int or not 1 <= ms <= 30000:
            raise ValueError("duration_ms must be 1..30000")
        time.sleep(ms / 1000)
        return {"slept": True}
    if kind == "noop":
        return {"ok": True}
    if kind == "send_email":
        return {"simulated_email": True}
    if kind in ("fail", "fail_email"):
        raise ValueError("intentional simulated failure")
    raise ValueError("unsupported job type")
