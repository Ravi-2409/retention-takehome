"""The one definition of a well-formed event."""
import json
from datetime import datetime, timezone
from typing import NamedTuple

TYPES = ("order_placed", "order_refunded")
MAX_AMOUNT = 10**12  # rupees; anything above is a broken sender, and could overflow a BIGINT sum


class Event(NamedTuple):
    event_id: str
    brand_id: str
    customer_id: str
    type: str
    occurred_at: datetime
    order_id: str
    amount: int


def _is_text(value):
    """A non-empty string that Postgres can store (no NUL, no lone surrogates)."""
    if not isinstance(value, str) or not value or "\x00" in value:
        return False
    try:
        value.encode("utf-8")
    except UnicodeEncodeError:
        return False
    return True


def parse(body: bytes):
    """Return (event, None) for a well-formed event, else (None, reason). Never raises."""
    try:
        doc = json.loads(body.decode("utf-8"))
    except (ValueError, RecursionError):  # ValueError covers bad UTF-8 and bad JSON
        return None, "invalid_json"
    if not isinstance(doc, dict):
        return None, "not_an_object"

    # event_id is any string, not strictly a UUID: the assignment's own curl example sends "t-1".
    for field in ("event_id", "brand_id", "customer_id"):
        if not _is_text(doc.get(field)):
            return None, "bad_" + field
    if doc.get("type") not in TYPES:
        return None, "unknown_type"
    try:
        occurred_at = datetime.strptime(doc.get("occurred_at"), "%Y-%m-%dT%H:%M:%SZ")
    except (TypeError, ValueError):
        return None, "bad_occurred_at"

    payload = doc.get("payload")
    if not isinstance(payload, dict):
        return None, "bad_payload"
    if not _is_text(payload.get("order_id")):
        return None, "bad_order_id"
    amount = payload.get("amount")
    if type(amount) is not int:  # not isinstance: True is an int in Python
        return None, "bad_amount"
    if not 0 <= amount <= MAX_AMOUNT:
        return None, "amount_out_of_range"
    if payload.get("currency") != "INR":  # summing dollars into rupees would be silently wrong
        return None, "bad_currency"

    return Event(doc["event_id"], doc["brand_id"], doc["customer_id"], doc["type"],
                 occurred_at.replace(tzinfo=timezone.utc), payload["order_id"], amount), None
