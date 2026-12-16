"""손상된 계약과 모드 혼합을 안전하게 거절하는 경계를 검증합니다."""

import json

import pytest

from tradeflow_common.messaging import ContractError, EventEnvelope


def test_round_trip_preserves_identity_time_and_decimal_string(event):
    decoded = EventEnvelope.from_json(event.to_json())
    assert decoded == event
    assert decoded.payload["amount"] == "0.00000001"
    assert "amount" not in repr(decoded)


@pytest.mark.parametrize("field,value", [
    ("schema_version", 2), ("schema_version", True), ("schema_version", 1.0),
    ("mode", "unknown"), ("event_id", "bad-id"), ("occurred_at", "2026-12-16T00:00:00"),
    ("extra", "sensitive-input"), ("event_type", "bad event"),
])
def test_invalid_contract_has_no_input_in_error_or_context(event, field, value):
    raw = event.model_dump(mode="json")
    raw[field] = value
    with pytest.raises(ContractError) as error:
        EventEnvelope.from_json(json.dumps(raw))
    assert error.value.__context__ is None
    assert "sensitive-input" not in str(error.value)


def test_duplicate_keys_are_rejected_including_nested_payload(event):
    body = event.to_json().replace('"user_id": 1', '"user_id": 1, "user_id": 2')
    with pytest.raises(ContractError):
        EventEnvelope.from_json(body)


def test_mutated_payload_cannot_publish_non_json_numbers(event):
    event.payload["bad"] = float("nan")
    with pytest.raises(ContractError):
        event.to_json()


def test_timezone_normalization(event):
    body = event.to_json().replace("2026-12-16T00:00:00Z", "2026-12-16T09:00:00+09:00")
    assert EventEnvelope.from_json(body).occurred_at == event.occurred_at


@pytest.mark.parametrize("constant", ["NaN", "Infinity", "-Infinity"])
def test_non_json_numbers_in_received_payload_are_rejected(event, constant):
    body = event.to_json().replace('"user_id": 1', '"user_id": ' + constant)
    with pytest.raises(ContractError):
        EventEnvelope.from_json(body)
