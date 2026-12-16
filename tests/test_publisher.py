"""실제 외부 요청 없이 설정·재시도 스케줄·종료 신호의 경계를 검증합니다."""

from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from threading import Event
from unittest.mock import Mock

import pytest
from sqlalchemy import MetaData, create_engine

from tradeflow_common.messaging import SqsQueue, SqsTransportError
from tradeflow_common.messaging.publisher import OutboxPublisher, Published
from tradeflow_common.messaging.storage import MessagingStorageError, MessagingStore, MessagingTables


@pytest.fixture
def worker(queue):
    # Engine 객체만 만들며 이 테스트에서는 DB 연결·SQS 요청을 실행하지 않습니다.
    engine = create_engine("postgresql+psycopg://test:test@127.0.0.1:5432/postgres")
    store = MessagingStore(MessagingTables.register(MetaData()), mode="live")
    yield OutboxPublisher(engine, store, routes={"asset-live": queue})
    engine.dispose()


@pytest.mark.parametrize("kind", ["mode", "fifo", "duplicate", "environment"])
def test_invalid_route_configuration_is_rejected(worker, queue, kind, monkeypatch):
    settings = queue.settings
    if kind == "mode":
        settings = replace(settings, mode="paper", queue_url=settings.queue_url.replace("-live-", "-paper-"))
    if kind == "fifo":
        settings = replace(settings, queue_url=settings.queue_url + ".fifo")
    if kind == "environment":
        settings = replace(settings, environment="production", endpoint_url=None,
                           queue_url="https://sqs.ap-northeast-2.amazonaws.com/123456789012/tradeflow-live-other")
        # 실제 운영 인증·네트워크 요청 없이 환경 혼합 설정만 검증합니다.
        monkeypatch.setattr("tradeflow_common.messaging.sqs.boto3.client", Mock())
    other = SqsQueue(settings, event_types={"ContractProbe"})
    try:
        routes = {"asset-live": other}
        if kind == "duplicate":
            routes["notification"] = queue
        if kind == "environment":
            routes["notification"] = queue
        with pytest.raises(ValueError):
            OutboxPublisher(worker.engine, worker.store, routes=routes)
    finally:
        other.close()


def test_retry_reuses_target_and_reports_uncertainty(worker, event, monkeypatch):
    stop, calls, notices = Event(), [], []
    def attempt(destination):
        calls.append(destination)
        if len(calls) == 1:
            raise SqsTransportError("send_message", "unavailable", True)
        stop.set()
        return Published(event.event_id, destination, "message-id")
    monkeypatch.setattr(worker, "run_once", attempt)
    worker.run(stop, idle_seconds=1, retry_seconds=0.001, on_failure=notices.append)
    assert calls == ["asset-live", "asset-live"]
    assert len(notices) == 1 and notices[0].outcome_unknown


def test_storage_failure_is_reported_as_potentially_published(worker, event, monkeypatch):
    stop, calls, notices = Event(), [], []
    def attempt(destination):
        calls.append(destination)
        if len(calls) == 1:
            raise MessagingStorageError()
        stop.set()
        return Published(event.event_id, destination, "message-id")
    monkeypatch.setattr(worker, "run_once", attempt)
    worker.run(stop, idle_seconds=1, retry_seconds=0.001, on_failure=notices.append)
    assert notices[0].kind == "storage" and notices[0].outcome_unknown


def test_authorization_failure_is_not_silently_retried(worker, monkeypatch):
    def denied(destination):
        raise SqsTransportError("send_message", "authorization", False)
    monkeypatch.setattr(worker, "run_once", denied)
    with pytest.raises(SqsTransportError):
        worker.run(Event(), idle_seconds=1, retry_seconds=1, on_failure=lambda notice: None)


def test_failure_cooldown_does_not_delay_other_destination(worker, queue, event, monkeypatch):
    other = SqsQueue(replace(queue.settings, queue_url=queue.settings.queue_url + "-other"), event_types={"ContractProbe"})
    try:
        publisher = OutboxPublisher(worker.engine, worker.store, routes={"asset-live": queue, "notification": other})
        stop, calls, notices = Event(), [], []
        def attempt(destination):
            calls.append(destination)
            if destination == "asset-live":
                raise SqsTransportError("send_message", "unavailable", False)
            stop.set()
            return Published(event.event_id, destination, "message-id")
        monkeypatch.setattr(publisher, "run_once", attempt)
        publisher.run(stop, idle_seconds=60, retry_seconds=600, on_failure=notices.append)
        assert calls == ["asset-live", "notification"]
    finally:
        other.close()


def test_stop_interrupts_idle_wait(worker, monkeypatch):
    stop, polled = Event(), Event()
    def idle(destination):
        polled.set()
        return None
    monkeypatch.setattr(worker, "run_once", idle)
    with ThreadPoolExecutor(max_workers=1) as executor:
        future = executor.submit(worker.run, stop, idle_seconds=3600, retry_seconds=3600, on_failure=lambda notice: None)
        try:
            assert polled.wait(timeout=2)
        finally:
            stop.set()
        future.result(timeout=2)


@pytest.mark.parametrize("delay", [0, -1, True, float("nan"), float("inf")])
def test_retry_delay_requires_explicit_positive_finite_value(worker, delay):
    with pytest.raises(ValueError):
        worker.run(Event(), idle_seconds=1, retry_seconds=delay, on_failure=lambda notice: None)
