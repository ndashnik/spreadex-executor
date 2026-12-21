"""GRVT wire conventions shared by market data and execution."""
from executor.retry import venue_ms

# Both use HTTP 429. Only the request limit applies to the other trading accounts.
RATE_LIMIT = 1006
MAX_OPEN_ORDERS_EXCEEDED = 2090


def array_field(row, name) -> list | None:
    """GRVT encodes empty collections as [] or null. Missing or malformed fields are invalid."""
    if not isinstance(row, dict) or name not in row:
        return None
    value = row[name]
    if value is None:
        return []
    return value if isinstance(value, list) else None


def decimal_field(row, name) -> str:
    """Full API decimals are strings. Keep their precision and never coerce a JSON boolean to 0 or 1."""
    value = row[name]
    if not isinstance(value, str):
        raise ValueError(f"invalid GRVT decimal field {name}")
    return value


def orderbook_status(row) -> str | None:
    """Only these books can be listed for trading or used for an IOC."""
    if "ORDERBOOK" in (array_field(row, "venues") or ()) and row.get("status") in ("ACTIVE", "REDUCE_ONLY"):
        return row["status"]
    return None


def subscribe(stream, selector, request_id=1, *, method="subscribe"):
    return {"jsonrpc": "2.0", "method": method, "id": request_id,
            "params": {"stream": stream, "selectors": [selector], "use_global_sequence_number": False}}


def _sequence(value):
    if type(value) is int and value >= 0:
        return value
    if isinstance(value, str) and value.isascii() and value.isdecimal():
        return int(value)
    raise ValueError("invalid GRVT sequence number")


class StreamSequence:
    """Gateway numbering starts after the advertised zero-numbered snapshots."""

    def __init__(self, request, reply):
        result = reply["result"]
        self.stream = request["params"]["stream"]
        self.selector, = request["params"]["selectors"]
        if (reply["id"] != request["id"] or reply.get("error") or reply["method"] != "subscribe"
                or result["stream"] != self.stream or result["subs"] != [self.selector]):
            raise ValueError("GRVT subscription mismatch")
        if not isinstance(result["num_snapshots"], list) or not isinstance(result["first_sequence_number"], list):
            raise ValueError("invalid GRVT sequence metadata")
        count, = result["num_snapshots"]
        first, = result["first_sequence_number"]
        self.snapshots = _sequence(count)
        self.first = self.expected = _sequence(first)
        if not self.first:
            raise ValueError("invalid GRVT first sequence")

    def accept(self, message):
        if message["stream"] != self.stream or message["selector"] != self.selector:
            raise ValueError("GRVT stream mismatch")
        seq = _sequence(message["sequence_number"])
        if self.snapshots and seq == 0:
            self.snapshots -= 1
            return True
        if seq >= self.first and seq == self.expected - 1:
            return False  # retransmission must not refresh a stale quote
        if self.snapshots or seq != self.expected or _sequence(message["prev_sequence_number"]) != seq - 1:
            raise ValueError("GRVT sequence gap")
        self.expected += 1
        return True


def event_ms(row):
    return venue_ms(row.get("event_time"), units_per_ms=1_000_000)
