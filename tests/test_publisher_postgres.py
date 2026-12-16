"""실제 PostgreSQL 잠금·발행 실패·DB 실패가 Outbox 상태에 미치는 영향을 검증합니다."""

from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from threading import Event
from uuid import uuid4

import pytest
from sqlalchemy import event as sql_event, select
from sqlalchemy.exc import OperationalError

from tradeflow_common.messaging import SqsQueue, SqsTransportError
from tradeflow_common.messaging.publisher import OutboxPublisher
from tradeflow_common.messaging.storage import MessagingStorageError, MessagingStore

pytestmark = pytest.mark.postgres


def seed(db, event, destinations=("asset-live",)):
    with db.engine.begin() as connection:
        db.store.append_outbox(connection, event, destinations=destinations)


def states(db):
    with db.engine.connect() as connection:
        return list(connection.execute(select(db.tables.deliveries)).mappings())


def test_publish_records_destination_only_after_success(db, queue, event, monkeypatch):
    seed(db, event)
    sent = []
    def send(message):
        sent.append(message.to_json())
        return "message-id"
    monkeypatch.setattr(queue, "publish", send)
    publisher = OutboxPublisher(db.engine, db.store, routes={"asset-live": queue})
    result = publisher.run_once("asset-live")
    assert result.event_id == event.event_id
    assert publisher.run_once("asset-live") is None
    assert len(sent) == 1 and states(db)[0]["sqs_message_id"] == "message-id"


def test_uncommitted_outbox_is_not_published(db, queue, event, monkeypatch):
    monkeypatch.setattr(queue, "publish", lambda event: pytest.fail("미커밋 이벤트 발행"))
    publisher = OutboxPublisher(db.engine, db.store, routes={"asset-live": queue})
    with db.engine.begin() as connection:
        db.store.append_outbox(connection, event, destinations={"asset-live"})
        assert publisher.run_once("asset-live") is None


@pytest.mark.parametrize("two_events", [False, True])
def test_concurrent_workers_skip_locked_target(db, queue, event, monkeypatch, two_events):
    seed(db, event)
    if two_events:
        seed(db, event.model_copy(update={"event_id": uuid4()}))
    held, release = Event(), Event()
    def send(message):
        if not held.is_set():
            held.set()
            assert release.wait(timeout=5)
        return str(message.event_id)
    monkeypatch.setattr(queue, "publish", send)
    first = OutboxPublisher(db.engine, db.store, routes={"asset-live": queue})
    second = OutboxPublisher(db.engine, db.store, routes={"asset-live": queue})
    with ThreadPoolExecutor(max_workers=2) as executor:
        primary = executor.submit(first.run_once, "asset-live")
        try:
            assert held.wait(timeout=5)
            other = executor.submit(second.run_once, "asset-live").result(timeout=3)
            assert (other is not None) is two_events
        finally:
            release.set()
        result = primary.result(timeout=5)
    if two_events:
        assert result.event_id != other.event_id
    assert all(row["published_at"] is not None for row in states(db))


def test_transient_failure_rolls_back_and_retries_same_event(db, queue, event, monkeypatch):
    seed(db, event)
    bodies = []
    def send(message):
        bodies.append(message.to_json())
        if len(bodies) == 1:
            raise SqsTransportError("send_message", "unavailable", True)
        return "message-id"
    monkeypatch.setattr(queue, "publish", send)
    publisher = OutboxPublisher(db.engine, db.store, routes={"asset-live": queue})
    with pytest.raises(SqsTransportError):
        publisher.run_once("asset-live")
    assert states(db)[0]["published_at"] is None
    publisher.run_once("asset-live")
    assert len(bodies) == 2 and bodies[0] == bodies[1]


def test_other_destination_survives_one_target_failure(db, queue, event, monkeypatch):
    seed(db, event, {"asset-live", "notification"})
    other = SqsQueue(replace(queue.settings, queue_url=queue.settings.queue_url + "-other"), event_types={"ContractProbe"})
    try:
        def failed(message):
            raise SqsTransportError("send_message", "unavailable", False)
        monkeypatch.setattr(queue, "publish", failed)
        monkeypatch.setattr(other, "publish", lambda event: "notification-id")
        publisher = OutboxPublisher(db.engine, db.store, routes={"asset-live": queue, "notification": other})
        with pytest.raises(SqsTransportError):
            publisher.run_once("asset-live")
        publisher.run_once("notification")
        rows = {row["destination"]: row for row in states(db)}
        assert rows["asset-live"]["published_at"] is None
        assert rows["notification"]["sqs_message_id"] == "notification-id"
    finally:
        other.close()


def test_database_commit_failure_after_send_republishes_same_identity(db, queue, event, monkeypatch):
    seed(db, event)
    sent = []
    def send(message):
        sent.append(message.to_json())
        return "message-" + str(len(sent))
    monkeypatch.setattr(queue, "publish", send)
    def fail_commit(connection):
        raise OperationalError("sensitive-query", {"body": "sensitive-body"}, Exception("private-error"))
    publisher = OutboxPublisher(db.engine, db.store, routes={"asset-live": queue})
    sql_event.listen(db.engine, "commit", fail_commit, once=True)
    try:
        with pytest.raises(MessagingStorageError) as error:
            publisher.run_once("asset-live")
        assert "sensitive" not in str(error.value)
        assert error.value.__context__ is None
    finally:
        sql_event.remove(db.engine, "commit", fail_commit)
    assert states(db)[0]["published_at"] is None
    publisher.run_once("asset-live")
    assert len(sent) == 2 and sent[0] == sent[1]
    assert states(db)[0]["sqs_message_id"] == "message-2"


def test_different_mode_outbox_is_not_selected(db, queue, event, monkeypatch):
    with db.engine.begin() as connection:
        MessagingStore(db.tables, mode="paper").append_outbox(connection, event.model_copy(update={"mode": "paper"}), destinations={"asset-live"})
    monkeypatch.setattr(queue, "publish", lambda event: pytest.fail("다른 모드 발행"))
    publisher = OutboxPublisher(db.engine, db.store, routes={"asset-live": queue})
    assert publisher.run_once("asset-live") is None
