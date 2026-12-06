import datetime as dt
import re
import uuid
from decimal import Decimal
from zoneinfo import ZoneInfo

import pytest
from bson import Decimal128

from polymorph.checksum import (
    EMPTY_AGGREGATE,
    canonical_json,
    combine,
    differing_fields,
    digest,
    display_id,
    document_hash,
    id_key,
)

UTC = dt.timezone.utc


def test_digests_are_64_hex_characters():
    assert re.fullmatch(r"[0-9a-f]{64}", digest({"a": 1}))


def test_aware_and_naive_utc_datetimes_hash_equally():
    aware = dt.datetime(2024, 1, 1, 12, 0, tzinfo=UTC)
    naive = dt.datetime(2024, 1, 1, 12, 0)  # what PyMongo returns
    assert digest(aware) == digest(naive)


def test_time_zone_offsets_are_normalised_to_the_same_instant():
    ist = dt.datetime(2024, 1, 1, 17, 30, tzinfo=ZoneInfo("Asia/Kolkata"))
    assert digest(ist) == digest(dt.datetime(2024, 1, 1, 12, 0, tzinfo=UTC))


def test_datetimes_are_compared_in_milliseconds():
    base = dt.datetime(2024, 1, 1, tzinfo=UTC)
    assert digest(base.replace(microsecond=123000)) != digest(base.replace(microsecond=124000))


def test_decimal_and_decimal128_hash_equally_and_trailing_zeros_count():
    assert digest(Decimal128(Decimal("19.9900"))) == digest(Decimal("19.9900"))
    assert digest(Decimal("19.99")) != digest(Decimal("19.9900"))


def test_values_of_different_types_do_not_collide():
    values = [1, "1", True, 1.0, None, b"1", [1], {"1": 1}]
    assert len({digest(value) for value in values}) == len(values)


def test_field_order_does_not_matter_but_list_order_does():
    assert document_hash({"a": 1, "b": {"x": 1, "y": 2}}) == document_hash({"b": {"y": 2, "x": 1}, "a": 1})
    assert digest([1, 2]) != digest([2, 1])


def test_nested_documents_and_bytes_and_uuids():
    value = {"u": uuid.UUID(int=1), "b": b"\x00\xff", "n": [{"k": None}]}
    assert digest(value) == digest({"n": [{"k": None}], "b": b"\x00\xff", "u": uuid.UUID(int=1)})


def test_the_canonical_json_is_pure_ascii_even_for_odd_text():
    assert canonical_json({"name": "नाम \ud800"}).isascii()


def test_differing_fields_name_the_fields_and_never_the_values():
    expected = {"_id": 1, "a": 1, "b": 2, "c": 3}
    actual = {"_id": 1, "a": 1, "b": "secret", "d": 4}

    result = differing_fields(expected, actual)

    assert result == ["b", "c", "d"]
    assert "secret" not in repr(result)


def test_the_aggregate_does_not_depend_on_order():
    digests = [digest(i) for i in range(5)]
    forward = backward = EMPTY_AGGREGATE
    for item in digests:
        forward = combine(forward, item)
    for item in reversed(digests):
        backward = combine(backward, item)

    assert forward == backward
    assert forward != EMPTY_AGGREGATE
    assert len(forward) == 64


def test_the_aggregate_changes_when_one_document_changes():
    one = combine(combine(EMPTY_AGGREGATE, digest("a")), digest("b"))
    two = combine(combine(EMPTY_AGGREGATE, digest("a")), digest("c"))
    assert one != two


def test_id_keys_and_display_ids():
    assert id_key({"a": 1, "b": 2}) == id_key({"b": 2, "a": 1})
    assert id_key(1) != id_key("1")
    assert display_id(5) == "5"
    assert display_id("abc") == "abc"
    assert display_id({"student_id": 1, "course_id": 2}) == '{"student_id": 1, "course_id": 2}'
    assert display_id(Decimal128(Decimal("1.50"))) == '"1.50"'


@pytest.mark.parametrize("value", [float("nan"), float("inf"), -0.0, 2**70, "", [], {}])
def test_unusual_values_have_a_stable_digest(value):
    assert digest(value) == digest(value)