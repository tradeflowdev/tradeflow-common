"""실제 PostgreSQL에서 commit/rollback·중복·삭제 실패의 경계를 검증합니다."""

from concurrent.futures import ThreadPoolExecutor
from threading import Barrier

import pytest
from sqlalchemy import event as sql_event, func, select, update
from sqlalchemy.exc import OperationalError

from tradeflow_common.messaging import Delivery, SqsTransportError
from tradeflow_common.messaging.consumer import ConsumptionError, InboxConsumer

pytestmark = pytest.mark.postgres


def delivery(queue, body):
    # SQS 전송은 모사하고 DB 경쟁과 트랜잭션은 실제 PostgreSQL에서 검증합니다.
    return Delivery("message-id", 1, body, "sensitive-receipt", queue._owner,
                    queue.settings.mode, queue.event_types, None, False)


def value(db):
    with db.engine.connect() as connection:
        return connection.scalar(select(db.business.c.value))


def inbox_count(db):
    with db.engine.connect() as connection:
        return connection.scalar(select(func.count()).select_from(db.tables.inbox))


def worker(db, queue, event, monkeypatch, handler=None):
    def apply(connection, message):
        connection.execute(update(db.business).values(value=db.business.c.value + 1))
        if handler:
            handler(connection, message)
    monkeypatch.setattr(queue, "receive", lambda **kwargs: [delivery(queue, event.to_json())])
    return InboxConsumer(db.engine, db.store, queue, consumer="asset-live", handlers={event.event_type: apply})


def test_ack_happens_after_visible_commit_and_duplicates_skip_business(db, queue, event, monkeypatch):
    consumer = worker(db, queue, event, monkeypatch)
    acknowledgements = []
    def ack(item):
        assert value(db) == inbox_count(db) == 1
        acknowledgements.append(item.message_id)
    monkeypatch.setattr(queue, "delete", ack)
    assert not consumer.run_once(wait_seconds=0, visibility_seconds=1).duplicate
    assert consumer.run_once(wait_seconds=0, visibility_seconds=1).duplicate
    assert value(db) == 1 and len(acknowledgements) == 2


def test_handler_failure_rolls_back_inbox_and_never_acknowledges(db, queue, event, monkeypatch):
    def fail(connection, message):
        raise ValueError("sensitive-input-body")
    consumer = worker(db, queue, event, monkeypatch, fail)
    monkeypatch.setattr(queue, "delete", lambda item: pytest.fail("실패 메시지 삭제"))
    with pytest.raises(ConsumptionError) as error:
        consumer.run_once(wait_seconds=0, visibility_seconds=1)
    assert error.value.notice.stage == "handler" and error.value.continue_polling
    assert "sensitive" not in str(error.value) and error.value.__context__ is None
    assert value(db) == inbox_count(db) == 0


@pytest.mark.parametrize("kind", ["coroutine", "unexpected-result"])
def test_deferred_or_non_completed_handler_rolls_back_without_ack(db, queue, event, monkeypatch, kind):
    async def deferred():
        return None
    def apply(connection, message):
        connection.execute(update(db.business).values(value=db.business.c.value + 1))
        return deferred() if kind == "coroutine" else "success"
    monkeypatch.setattr(queue, "receive", lambda **kwargs: [delivery(queue, event.to_json())])
    monkeypatch.setattr(queue, "delete", lambda item: pytest.fail("미완료 handler 삭제"))
    consumer = InboxConsumer(db.engine, db.store, queue, consumer="asset-live", handlers={event.event_type: apply})
    with pytest.raises(ConsumptionError):
        consumer.run_once(wait_seconds=0, visibility_seconds=1)
    assert value(db) == inbox_count(db) == 0


def test_commit_then_delete_failure_redelivers_without_repeating_business(db, queue, event, monkeypatch):
    consumer = worker(db, queue, event, monkeypatch)
    def failed_ack(item):
        raise SqsTransportError("delete_message", "unavailable", True)
    monkeypatch.setattr(queue, "delete", failed_ack)
    with pytest.raises(ConsumptionError) as error:
        consumer.run_once(wait_seconds=0, visibility_seconds=1)
    assert error.value.notice.stage == "ack" and error.value.notice.db_commit_confirmed
    assert value(db) == inbox_count(db) == 1
    monkeypatch.setattr(queue, "delete", lambda item: None)
    assert consumer.run_once(wait_seconds=0, visibility_seconds=1).duplicate
    assert value(db) == 1


def test_db_commit_failure_does_not_delete_and_can_retry(db, queue, event, monkeypatch):
    consumer = worker(db, queue, event, monkeypatch)
    acknowledgements = []
    monkeypatch.setattr(queue, "delete", lambda item: acknowledgements.append(item.message_id))
    def fail_commit(connection):
        raise OperationalError("sensitive-query", {"body": "sensitive-body"}, Exception("private-error"))
    sql_event.listen(db.engine, "commit", fail_commit, once=True)
    try:
        with pytest.raises(ConsumptionError) as error:
            consumer.run_once(wait_seconds=0, visibility_seconds=1)
        assert error.value.notice.stage == "commit" and error.value.notice.outcome_unknown
        assert not error.value.notice.db_commit_confirmed
        assert error.value.__context__ is None and "sensitive" not in str(error.value)
    finally:
        sql_event.remove(db.engine, "commit", fail_commit)
    assert not acknowledgements and value(db) == inbox_count(db) == 0
    assert not consumer.run_once(wait_seconds=0, visibility_seconds=1).duplicate
    assert value(db) == 1 and len(acknowledgements) == 1


def test_committed_database_with_lost_reply_redelivers_as_duplicate(db, queue, event, monkeypatch):
    consumer = worker(db, queue, event, monkeypatch)
    acknowledgements = []
    monkeypatch.setattr(queue, "delete", lambda item: acknowledgements.append(item.message_id))
    original_commit = db.engine.dialect.do_commit
    def committed_then_lost_reply(dbapi_connection):
        original_commit(dbapi_connection)
        raise OperationalError("private-commit-response", {}, Exception("reply-lost"))
    monkeypatch.setattr(db.engine.dialect, "do_commit", committed_then_lost_reply)
    try:
        with pytest.raises(ConsumptionError) as error:
            consumer.run_once(wait_seconds=0, visibility_seconds=1)
        assert error.value.notice.stage == "commit" and error.value.notice.outcome_unknown
        assert not error.value.notice.db_commit_confirmed
    finally:
        monkeypatch.setattr(db.engine.dialect, "do_commit", original_commit)
    # DB에는 이미 commit됐지만 Worker는 확인하지 못했으므로 SQS 삭제는 하지 않았습니다.
    assert value(db) == inbox_count(db) == 1 and not acknowledgements
    assert consumer.run_once(wait_seconds=0, visibility_seconds=1).duplicate
    assert value(db) == 1 and len(acknowledgements) == 1


@pytest.mark.parametrize("kind", ["mode", "version", "malformed"])
def test_invalid_contract_does_not_reach_handler_or_ack(db, queue, event, monkeypatch, kind):
    consumer = worker(db, queue, event, monkeypatch)
    body = {"mode": event.model_copy(update={"mode": "paper"}).to_json(),
            "version": event.to_json().replace('"schema_version": 1', '"schema_version": 2'),
            "malformed": '{"secret":"sensitive-body"}'}[kind]
    monkeypatch.setattr(queue, "receive", lambda **kwargs: [delivery(queue, body)])
    monkeypatch.setattr(queue, "delete", lambda item: pytest.fail("잘못된 계약 삭제"))
    with pytest.raises(ConsumptionError) as error:
        consumer.run_once(wait_seconds=0, visibility_seconds=1)
    assert error.value.notice.stage == "contract" and error.value.continue_polling
    assert "sensitive" not in str(error.value)
    assert value(db) == inbox_count(db) == 0


def test_same_event_id_different_body_is_not_acked_as_duplicate(db, queue, event, monkeypatch):
    consumer = worker(db, queue, event, monkeypatch)
    monkeypatch.setattr(queue, "delete", lambda item: None)
    consumer.run_once(wait_seconds=0, visibility_seconds=1)
    different = event.model_copy(update={"payload": {"different": True}}).to_json()
    monkeypatch.setattr(queue, "receive", lambda **kwargs: [delivery(queue, different)])
    monkeypatch.setattr(queue, "delete", lambda item: pytest.fail("충돌 본문 삭제"))
    with pytest.raises(ConsumptionError) as error:
        consumer.run_once(wait_seconds=0, visibility_seconds=1)
    assert error.value.notice.kind == "conflict"
    assert value(db) == inbox_count(db) == 1


def test_concurrent_consumers_ack_after_only_one_business_commit(db, queue, event, monkeypatch):
    consumer = worker(db, queue, event, monkeypatch)
    barrier = Barrier(2)
    def receive(**kwargs):
        barrier.wait(timeout=5)
        return [delivery(queue, event.to_json())]
    monkeypatch.setattr(queue, "receive", receive)
    monkeypatch.setattr(queue, "delete", lambda item: None)
    with ThreadPoolExecutor(max_workers=2) as executor:
        futures = [executor.submit(consumer.run_once, wait_seconds=0, visibility_seconds=1) for _ in range(2)]
        results = [future.result(timeout=10) for future in futures]
    assert sorted(result.duplicate for result in results) == [False, True]
    assert value(db) == inbox_count(db) == 1


def test_process_exit_rolls_back_without_swallowing_signal(db, queue, event, monkeypatch):
    def stop(connection, message):
        raise SystemExit(0)
    consumer = worker(db, queue, event, monkeypatch, stop)
    monkeypatch.setattr(queue, "delete", lambda item: pytest.fail("종료 중 삭제"))
    with pytest.raises(SystemExit):
        consumer.run_once(wait_seconds=0, visibility_seconds=1)
    assert value(db) == inbox_count(db) == 0


def test_invalid_db_configuration_stops_before_handler(db, queue, event, monkeypatch):
    consumer = worker(db, queue, event, monkeypatch)
    consumer.engine = db.engine.execution_options(isolation_level="AUTOCOMMIT")
    monkeypatch.setattr(queue, "delete", lambda item: pytest.fail("잘못된 DB 설정에서 삭제"))
    with pytest.raises(ConsumptionError) as error:
        consumer.run_once(wait_seconds=0, visibility_seconds=1)
    assert error.value.notice.kind == "configuration" and not error.value.continue_polling
    assert value(db) == inbox_count(db) == 0
