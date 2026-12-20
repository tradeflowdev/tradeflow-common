"""환경·모드 격리, 잘못된 수신, 오류 응답에서 자동 성공 처리하지 않는지 확인합니다."""

from dataclasses import replace
from unittest.mock import Mock

import pytest
from botocore.exceptions import EndpointConnectionError, NoCredentialsError, ParamValidationError, PartialCredentialsError
from botocore.stub import Stubber

from tradeflow_common.messaging import ContractError, SqsQueue, SqsSettings, SqsTransportError


def receive_response(body, group=None):
    attributes = {"ApproximateReceiveCount": "1"}
    if group:
        attributes["MessageGroupId"] = group
    return {"Messages": [{"MessageId": "message-1", "ReceiptHandle": "secret-receipt",
                           "Body": body, "Attributes": attributes}]}


@pytest.mark.parametrize("url,endpoint,environment", [
    ("https://sqs.ap-northeast-2.amazonaws.com/123456789012/tradeflow-live-test", None, "local"),
    ("http://example.com:4566/000000000000/tradeflow-live-test", "http://example.com:4566", "local"),
    ("http://127.0.0.1:4566/000000000000/tradeflow-paper-test", "http://127.0.0.1:4566", "local"),
    ("http://127.0.0.1:4566/000000000000/tradeflow-live-test", "http://127.0.0.1:4566", "production"),
    ("https://sqs.us-east-1.amazonaws.com/123456789012/tradeflow-live-test", None, "production"),
    ("http://127.0.0.1:4566/000000000000/tradeflow-live-test?token=secret", "http://127.0.0.1:4566", "local"),
    ("http://@127.0.0.1:4566/000000000000/tradeflow-live-test", "http://127.0.0.1:4566", "local"),
])
def test_settings_reject_cross_environment_or_mode_before_sdk(url, endpoint, environment):
    with pytest.raises(ValueError):
        SqsSettings(environment, "live", "ap-northeast-2", url, endpoint)


def test_localstack_dynamic_queue_url_keeps_region_and_mode_boundary():
    endpoint = "http://127.0.0.1:4566"
    path = "/queue/ap-northeast-2/000000000000/tradeflow-live-test"
    SqsSettings("local", "live", "ap-northeast-2", endpoint + path, endpoint)
    with pytest.raises(ValueError):
        SqsSettings("local", "live", "ap-northeast-2", endpoint + path.replace("ap-northeast-2", "us-east-1"), endpoint)


def test_credentials_and_endpoint_overrides_are_separate(monkeypatch):
    factory = Mock()
    monkeypatch.setattr("tradeflow_common.messaging.sqs.boto3.client", factory)
    for environment, url, endpoint in [
        ("local", "http://127.0.0.1:4566/000000000000/tradeflow-live-test", "http://127.0.0.1:4566"),
        ("production", "https://sqs.ap-northeast-2.amazonaws.com/123456789012/tradeflow-live-test", None),
    ]:
        SqsQueue(SqsSettings(environment, "live", "ap-northeast-2", url, endpoint), event_types={"ContractProbe"})
        options = factory.call_args.kwargs
        assert options["config"].ignore_configured_endpoint_urls is True
        if environment == "local":
            assert options["aws_access_key_id"] == options["aws_secret_access_key"] == "test"
            assert options["config"].proxies == {}
        else:
            assert "endpoint_url" not in options
            assert not any(k.startswith("aws_") for k in options)


def test_publish_rejects_wrong_mode_and_type_without_network(queue, event):
    with Stubber(queue._client):
        for changes in ({"mode": "paper"}, {"event_type": "Unexpected"}):
            with pytest.raises(ContractError):
                queue.publish(event.model_copy(update=changes))


@pytest.mark.parametrize("body_kind", ["malformed", "wrong-mode", "unknown-type"])
def test_invalid_received_event_is_not_deleted(queue, event, body_kind):
    body = {"malformed": '{"secret":"do-not-log"}',
            "wrong-mode": event.model_copy(update={"mode": "paper"}).to_json(),
            "unknown-type": event.model_copy(update={"event_type": "Unexpected"}).to_json()}[body_kind]
    with Stubber(queue._client) as stub:
        stub.add_response("receive_message", receive_response(body))
        deliveries = queue.receive(wait_seconds=0, visibility_seconds=2)
        assert len(deliveries) == 1
        assert "secret" not in repr(deliveries[0])
        with pytest.raises(ContractError):
            deliveries[0].event()
        stub.assert_no_pending_responses()


def test_other_client_cannot_acknowledge_delivery(queue, event):
    other = SqsQueue(queue.settings, event_types={"ContractProbe"})
    try:
        with Stubber(queue._client) as stub, Stubber(other._client):
            stub.add_response("receive_message", receive_response(event.to_json()))
            delivery = queue.receive(wait_seconds=0, visibility_seconds=2)[0]
            with pytest.raises(ValueError):
                other.delete(delivery)
    finally:
        other.close()


def test_fifo_requires_explicit_stable_identifiers_and_mode(queue, event):
    fifo = SqsQueue(replace(queue.settings, queue_url=queue.settings.queue_url + ".fifo"), event_types={"ContractProbe"})
    try:
        with Stubber(fifo._client):
            with pytest.raises(ValueError):
                fifo.publish(event)
            with pytest.raises(ValueError):
                fifo.publish(event, group_id="paper:account-1", deduplication_id=str(event.event_id))
            with pytest.raises(ValueError):
                queue.publish(event, group_id="live:account-1", deduplication_id=str(event.event_id))
    finally:
        fifo.close()


@pytest.mark.parametrize("code,status,kind,unknown", [
    ("AccessDenied", 403, "authorization", False),
    ("InternalError", 500, "unavailable", True),
    ("UnknownServerError", 503, "unavailable", True),
])
def test_service_errors_preserve_uncertain_send_without_leaking_body(queue, event, code, status, kind, unknown):
    with Stubber(queue._client) as stub:
        stub.add_client_error("send_message", code, "sensitive-server-message", http_status_code=status)
        with pytest.raises(SqsTransportError) as error:
            queue.publish(event)
        assert error.value.kind == kind
        assert error.value.outcome_unknown is unknown
        assert error.value.__context__ is None
        assert "sensitive" not in str(error.value)


def test_network_failure_does_not_become_empty_receive(queue, monkeypatch):
    def fail(**kwargs):
        raise EndpointConnectionError(endpoint_url="http://secret.invalid")
    monkeypatch.setattr(queue._client, "receive_message", fail)
    with pytest.raises(SqsTransportError) as error:
        queue.receive(wait_seconds=0, visibility_seconds=2)
    assert error.value.operation == "receive_message"
    assert "secret" not in str(error.value)


def test_malformed_sdk_response_is_not_an_empty_batch(queue):
    with Stubber(queue._client) as stub:
        stub.add_response("receive_message", {"Messages": [{"MessageId": "id"}]})
        with pytest.raises(SqsTransportError):
            queue.receive(wait_seconds=0, visibility_seconds=2)


@pytest.mark.parametrize("failure,kind", [
    (NoCredentialsError(), "authorization"),
    (PartialCredentialsError(provider="test", cred_var="sensitive-name"), "authorization"),
    (ParamValidationError(report="sensitive-parameter"), "rejected"),
])
def test_local_sdk_configuration_error_is_not_temporary_network_failure(queue, event, monkeypatch, failure, kind):
    def fail(**kwargs):
        raise failure
    monkeypatch.setattr(queue._client, "send_message", fail)
    with pytest.raises(SqsTransportError) as error:
        queue.publish(event)
    assert error.value.kind == kind and not error.value.outcome_unknown
    assert "sensitive" not in str(error.value)
    assert error.value.__context__ is None


def test_delivery_exposes_read_only_message_group_without_body_or_receipt():
    from dataclasses import FrozenInstanceError
    from tradeflow_common.messaging.sqs import Delivery
    delivery = Delivery("message", 1, "hidden-body", "hidden-receipt", object(), "live",
                        frozenset({"ContractProbe"}), "live:user:42", True)
    assert delivery.message_group_id == "live:user:42"
    with pytest.raises((FrozenInstanceError, AttributeError, TypeError)):
        delivery.message_group_id = "live:user:99"
