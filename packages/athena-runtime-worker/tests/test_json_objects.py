"""Exact JSON runtime-worker envelope conformance."""

from __future__ import annotations

from athena_runtime_worker._pb import pb
from athena_runtime_worker.json_objects import decode_json_object, encode_json_object


def test_arbitrary_size_integers_round_trip_without_coercion() -> None:
    positive = 10**100 + 123
    negative = -(10**100 + 456)
    encoded = encode_json_object({"negative": negative, "positive": positive})

    assert encoded.utf8_json == (f'{{"negative":{negative},"positive":{positive}}}'.encode())
    assert decode_json_object(encoded) == {
        "negative": negative,
        "positive": positive,
    }


def test_exact_json_rejects_nonfinite_numbers() -> None:
    try:
        encode_json_object({"invalid": float("nan")})
    except ValueError:
        pass
    else:
        raise AssertionError("NaN must not cross the ExactJson boundary")

    invalid = pb.JsonObject(utf8_json=b'{"invalid":NaN}')
    try:
        decode_json_object(invalid)
    except ValueError:
        pass
    else:
        raise AssertionError("non-standard NaN input must be rejected")
