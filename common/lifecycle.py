"""The shared shutdown budget for best-effort, nonfinancial work."""

import math
import os


def background_close_timeout_sec() -> float:
    name = "NDA_BACKGROUND_CLOSE_TIMEOUT_SEC"
    raw = os.environ.get(name, "5")
    try:
        value = float(raw)
    except ValueError as exc:
        raise ValueError(f"{name} must be a positive finite number") from exc
    if not math.isfinite(value) or value <= 0:
        raise ValueError(f"{name} must be a positive finite number")
    return value
