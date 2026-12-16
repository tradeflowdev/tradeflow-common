"""소비 설정·오류 관찰·중단 경계는 실제 외부 요청 없이 검증합니다."""

from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from threading import Event

import pytest
from sqlalchemy import MetaData, create_engine

from tradeflow_common.messaging import SqsQueue, SqsTransportError
from tradeflow_common.messaging.consumer import Consumed, ConsumerFailure, ConsumptionError, InboxConsumer
from tradeflow_common.messaging.storage import MessagingStore, MessagingTables


@pytest.fixture
def consumer(queue):
    engine = create_engine("postgresql+psycopg://test:test@127.0.0.1:5432/postgres")
    store = MessagingStore(MessagingTables.register(MetaData()), mode="live")
    yield InboxConsumer(engine, store, queue, consumer="asset-live", handlers={"ContractProbe": lambda connection, event: None})
    engine.dispose()


@pytest.mark.parametrize("kind", ["mode", "fifo", "missing-handler", "extra-handler", "invalid-handler",
                                  "async", "async-object", "generator", "async-generator"])
def test_invalid_consumer_configuration_is_rejected(consumer, queue, kind):
    settings = queue.settings
    if kind == "mode":
        settings = replace(settings, mode="paper", queue_url=settings.queue_url.replace("-live-", "-paper-"))
    if kind == "fifo":
        settings = replace(settings, queue_url=settings.queue_url + ".fifo")
    other = SqsQueue(settings, event_types={"ContractProbe"})
    try:
        handlers = {"ContractProbe": lambda connection, event: None}
        if kind == "missing-handler":
            handlers = {}
        if kind == "extra-handler":
            handlers["Unexpected"] = lambda connection, event: None
        if kind == "invalid-handler":
            handlers["ContractProbe"] = None
        async def async_handler(connection, event):
            pass
        class AsyncObject:
            async def __call__(self, connection, event):
                pass
        def generator_handler(connection, event):
            yield None
        async def async_generator_handler(connection, event):
            yield None
        delayed = {"async": async_handler, "async-object": AsyncObject(), "generator": generator_handler,
                   "async-generator": async_generator_handler}
        if kind in delayed:
            handlers["ContractProbe"] = delayed[kind]
        with pytest.raises(ValueError):
            InboxConsumer(consumer.engine, consumer.store, other, consumer="asset-live", handlers=handlers)
    finally:
        other.close()


def test_empty_receive_does_not_open_business_transaction(consumer, monkeypatch):
    monkeypatch.setattr(consumer.queue, "receive", lambda **kwargs: [])
    monkeypatch.setattr(consumer.engine, "begin", lambda: pytest.fail("빈 수신의 DB 처리"))
    assert consumer.run_once(wait_seconds=0, visibility_seconds=1) is None


def test_receive_failure_is_not_an_empty_result(consumer, monkeypatch):
    def failed(**kwargs):
        raise SqsTransportError("receive_message", "unavailable", False)
    monkeypatch.setattr(consumer.queue, "receive", failed)
    with pytest.raises(ConsumptionError) as error:
        consumer.run_once(wait_seconds=0, visibility_seconds=1)
    assert error.value.notice.stage == "receive" and error.value.continue_polling
    assert not error.value.notice.db_commit_confirmed
    assert error.value.__context__ is None


def test_poison_message_does_not_stop_polling_and_is_reported(consumer, event, monkeypatch):
    stop, calls, notices = Event(), [], []
    def attempt(**kwargs):
        calls.append(1)
        if len(calls) == 1:
            raise ConsumptionError(ConsumerFailure("contract", "invalid", False, False), continue_polling=True)
        stop.set()
        return Consumed(event.event_id, "message-id", False)
    monkeypatch.setattr(consumer, "run_once", attempt)
    consumer.run(stop, wait_seconds=0, visibility_seconds=1, idle_seconds=1, retry_seconds=0.001, on_failure=notices.append)
    assert len(calls) == 2 and notices[0].kind == "invalid"


def test_permanent_ack_error_reports_committed_db_and_stops(consumer, monkeypatch):
    def denied(**kwargs):
        raise ConsumptionError(ConsumerFailure("ack", "authorization", True, False), continue_polling=False)
    monkeypatch.setattr(consumer, "run_once", denied)
    notices = []
    with pytest.raises(ConsumptionError):
        consumer.run(Event(), wait_seconds=0, visibility_seconds=1, idle_seconds=1, retry_seconds=1, on_failure=notices.append)
    assert notices[0].db_commit_confirmed


def test_stop_interrupts_consumer_idle_wait(consumer, monkeypatch):
    stop, polled = Event(), Event()
    def idle(**kwargs):
        polled.set()
        return None
    monkeypatch.setattr(consumer, "run_once", idle)
    with ThreadPoolExecutor(max_workers=1) as executor:
        future = executor.submit(consumer.run, stop, wait_seconds=0, visibility_seconds=1,
                                 idle_seconds=3600, retry_seconds=3600, on_failure=lambda notice: None)
        try:
            assert polled.wait(timeout=2)
        finally:
            stop.set()
        future.result(timeout=2)


def test_zero_visibility_is_rejected_before_receive(consumer, monkeypatch):
    monkeypatch.setattr(consumer.queue, "receive", lambda **kwargs: pytest.fail("잘못된 설정으로 수신"))
    with pytest.raises(ValueError):
        consumer.run_once(wait_seconds=0, visibility_seconds=0)
