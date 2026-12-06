"""Canonical form and SHA-256 checksums of documents.

Verification compares the document the pipeline would write with the document
MongoDB holds. The two come from different paths (a Python value on one side, a
value read back by PyMongo on the other), so both are first turned into one
canonical form that ignores representation: field order, Decimal versus
Decimal128, aware versus naive UTC datetimes, Int64 versus int.
"""

from __future__ import annotations

import datetime as dt
import hashlib
import json
import uuid
from collections.abc import Mapping
from decimal import Decimal
from typing import Any

from bson import Decimal128, ObjectId

DIGEST_HEX_LENGTH = 64
EMPTY_AGGREGATE = "0" * DIGEST_HEX_LENGTH
_MODULUS = 1 << 256
_EPOCH = dt.datetime(1970, 1, 1, tzinfo=dt.timezone.utc)


def _millis(value: dt.datetime) -> int:
    if value.tzinfo is None:  # PyMongo returns naive datetimes, in UTC
        value = value.replace(tzinfo=dt.timezone.utc)
    return (value - _EPOCH) // dt.timedelta(milliseconds=1)


def canonical(value: Any) -> Any:
    """A JSON-friendly, tagged form of a value; two equal values always give the same form."""
    if value is None:
        return ["null"]
    if isinstance(value, bool):  # before int: bool is a subclass of int
        return ["bool", value]
    if isinstance(value, int):
        return ["int", str(value)]
    if isinstance(value, float):
        return ["double", repr(value)]
    if isinstance(value, str):
        return ["str", value]
    if isinstance(value, Decimal128):
        return ["decimal", str(value.to_decimal())]
    if isinstance(value, Decimal):
        return ["decimal", str(value)]
    if isinstance(value, dt.datetime):  # before date: datetime is a subclass of date
        return ["date", _millis(value)]
    if isinstance(value, dt.date):
        return ["day", value.isoformat()]
    if isinstance(value, dt.time):
        return ["time", value.isoformat()]
    if isinstance(value, (bytes, bytearray, memoryview)):
        return ["bytes", bytes(value).hex()]
    if isinstance(value, uuid.UUID):
        return ["uuid", str(value)]
    if isinstance(value, ObjectId):
        return ["objectid", str(value)]
    if isinstance(value, Mapping):
        # Sorted by key: the order of fields is not part of the content.
        pairs = sorted(([str(key), canonical(item)] for key, item in value.items()), key=lambda p: p[0])
        return ["doc", pairs]
    if isinstance(value, (list, tuple)):
        return ["list", [canonical(item) for item in value]]
    return ["other", type(value).__name__, str(value)]


def canonical_json(value: Any) -> str:
    """Compact, pure-ASCII JSON of the canonical form."""
    return json.dumps(canonical(value), separators=(",", ":"), ensure_ascii=True)


def digest(value: Any) -> str:
    """SHA-256 (hex) of a value's canonical form."""
    return hashlib.sha256(canonical_json(value).encode("ascii")).hexdigest()


document_hash = digest


def field_digests(document: Mapping[str, Any]) -> dict[str, str]:
    """One digest per top-level field, so a mismatch can name the fields that differ."""
    return {str(name): digest(value) for name, value in document.items()}


def differing_fields(expected: Mapping[str, Any], actual: Mapping[str, Any]) -> list[str]:
    """Names (never values) of the top-level fields that differ, or exist on one side only."""
    left, right = field_digests(expected), field_digests(actual)
    return sorted(name for name in left.keys() | right.keys() if left.get(name) != right.get(name))


def combine(total: str, document_digest: str) -> str:
    """Add a digest to an aggregate. The sum is order-independent (mod 2^256)."""
    return format((int(total, 16) + int(document_digest, 16)) % _MODULUS, f"0{DIGEST_HEX_LENGTH}x")


def id_key(value: Any) -> str:
    """A stable text key for a document id (used to match both sides and in SQLite)."""
    return canonical_json(value)


def _display_default(value: Any) -> Any:
    if isinstance(value, Decimal128):
        return str(value.to_decimal())
    return str(value)


def display_id(value: Any) -> str:
    """A readable form of a document id for reports."""
    if isinstance(value, str):
        return value
    return json.dumps(value, default=_display_default, ensure_ascii=True)