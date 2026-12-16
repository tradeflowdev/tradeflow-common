"""기존 업무 테이블을 건드리지 않는 임시 스키마에서 실제 트랜잭션·경쟁을 검증합니다."""

from concurrent.futures import ThreadPoolExecutor
import os
from threading import Barrier, Event
from types import SimpleNamespace
from uuid import uuid4

import pytest
from sqlalchemy import Column, Integer, MetaData, Table, create_engine, func, select, update
from sqlalchemy.engine import make_url
from sqlalchemy.orm import Session, registry
from sqlalchemy.schema import CreateSchema, DropSchema, DropTable

from tradeflow_common.messaging.storage import MessagingConflictError, MessagingStorageError, MessagingStore, MessagingTables

pytestmark = pytest.mark.postgres


@pytest.fixture
def db():
    # 실행 승인을 명시하고 로컬의 테스트 DB 또는 관리 DB에 고유한 스키마만 만듭니다.
    if os.environ.get("TRADEFLOW_COMMON_TEST_POSTGRES") != "1":
        pytest.skip("실제 PostgreSQL 검증은 명시적으로 활성화합니다.")
    raw_url = os.environ.get("TRADEFLOW_COMMON_TEST_DATABASE_URL")
    if not raw_url:
        pytest.fail("테스트 PostgreSQL URL을 설정해 주세요.")
    url = make_url(raw_url)
    if (url.drivername != "postgresql+psycopg" or url.host not in {"127.0.0.1", "localhost"}
        or url.database not in {"postgres", "tradeflow_common_test"}):
        pytest.fail("로컬의 명시적인 테스트 DB만 허용합니다.")
    engine = create_engine(url, hide_parameters=True, pool_pre_ping=True,
                           connect_args={"options": "-c statement_timeout=10000 -c lock_timeout=5000"})
    schema = "tf12_test_" + uuid4().hex
    metadata = MetaData(schema=schema)
    tables = MessagingTables.register(metadata)
    business = Table("business_counter", metadata, Column("id", Integer, primary_key=True), Column("value", Integer, nullable=False))
    with engine.begin() as connection:
        connection.execute(CreateSchema(schema))
        metadata.create_all(connection)
        connection.execute(business.insert().values(id=1, value=0))
    try:
        yield SimpleNamespace(engine=engine, tables=tables, business=business, store=MessagingStore(tables, mode="live"))
    finally:
        # 이 테스트가 만든 고유 스키마만 제거하며 public·서비스별 DB·PVC는 수정하지 않습니다.
        with engine.begin() as connection:
            connection.execute(DropSchema(schema, cascade=True))
        engine.dispose()


def increment(db, connection):
    connection.execute(update(db.business).values(value=db.business.c.value + 1))


def count(db, table):
    with db.engine.connect() as connection:
        return connection.scalar(select(func.count()).select_from(table))


def business_value(db):
    with db.engine.connect() as connection:
        return connection.scalar(select(db.business.c.value))


def consume(db, event, *, consumer="asset-live", fail=False):
    # 실제 서비스와 같이 Inbox와 업무 변경에 같은 트랜잭션을 사용합니다.
    with db.engine.begin() as connection:
        with db.store.inbox_once(connection, event, consumer=consumer) as fresh:
            if fresh:
                increment(db, connection)
                if fail:
                    raise RuntimeError("업무 실패 검증")
            return fresh


def test_outbox_and_business_rollback_together_then_commit(db, event):
    with pytest.raises(RuntimeError), db.engine.begin() as connection:
        increment(db, connection)
        db.store.append_outbox(connection, event, destinations={"asset-live", "notification"})
        raise RuntimeError("업무 실패 검증")
    assert count(db, db.tables.events) == count(db, db.tables.deliveries) == business_value(db) == 0
    with db.engine.begin() as connection:
        increment(db, connection)
        assert db.store.append_outbox(connection, event, destinations={"asset-live", "notification"})
    assert count(db, db.tables.events) == business_value(db) == 1
    assert count(db, db.tables.deliveries) == 2


def test_target_completion_is_independent_idempotent_and_rollback_safe(db, event):
    with db.engine.begin() as connection:
        db.store.append_outbox(connection, event, destinations={"asset-live", "notification"})
    with pytest.raises(RuntimeError), db.engine.begin() as connection:
        db.store.mark_published(connection, event.event_id, destination="asset-live", sqs_message_id="first-id")
        raise RuntimeError("상태 저장 실패 검증")
    with db.engine.begin() as connection:
        assert db.store.mark_published(connection, event.event_id, destination="asset-live", sqs_message_id="first-id")
        assert not db.store.mark_published(connection, event.event_id, destination="asset-live", sqs_message_id="second-id")
        # 대상 목록 순서와 payload 객체 키 순서가 달라도 동일한 발행 의도입니다.
        reordered = event.model_copy(update={"payload": dict(reversed(list(event.payload.items())))})
        assert not db.store.append_outbox(connection, reordered, destinations=["notification", "asset-live"])
        rows = {r.destination: r for r in connection.execute(select(db.tables.deliveries))}
        assert rows["asset-live"].sqs_message_id == "first-id"
        assert rows["notification"].published_at is None
        assert db.store.load_outbox(connection, event.event_id) == event


@pytest.mark.parametrize("change", ["payload", "type", "mode", "targets"])
def test_existing_outbox_cannot_change_body_mode_or_targets(db, event, change):
    with db.engine.begin() as connection:
        db.store.append_outbox(connection, event, destinations={"asset-live"})
    changed = {"payload": {"payload": {"amount": "different"}}, "type": {"event_type": "Different"},
               "mode": {"mode": "paper"}, "targets": {}}[change]
    with pytest.raises(MessagingConflictError), db.engine.begin() as connection:
        db.store.append_outbox(connection, event.model_copy(update=changed),
                               destinations={"notification"} if change == "targets" else {"asset-live"})
    assert count(db, db.tables.events) == count(db, db.tables.deliveries) == 1


def test_inbox_commit_before_lost_ack_skips_redelivery(db, event):
    assert consume(db, event)
    # SQS 삭제 전 장애로 같은 메시지를 다시 받더라도 DB 효과는 반복하지 않습니다.
    assert not consume(db, event)
    assert count(db, db.tables.inbox) == business_value(db) == 1


def test_inbox_business_failure_releases_identity_for_retry(db, event):
    with pytest.raises(RuntimeError):
        consume(db, event, fail=True)
    assert count(db, db.tables.inbox) == business_value(db) == 0
    assert consume(db, event)
    assert business_value(db) == 1


def test_caught_failure_rolls_back_inbox_and_block_effects(db, event):
    with db.engine.begin() as connection:
        try:
            with db.store.inbox_once(connection, event, consumer="asset-live") as fresh:
                assert fresh
                increment(db, connection)
                raise RuntimeError("내부 블록 실패 검증")
        except RuntimeError:
            pass
    assert count(db, db.tables.inbox) == business_value(db) == 0


def test_outer_rollback_is_not_committed_by_inbox_savepoint(db, event):
    with pytest.raises(RuntimeError), db.engine.begin() as connection:
        with db.store.inbox_once(connection, event, consumer="asset-live") as fresh:
            assert fresh
            increment(db, connection)
        raise RuntimeError("외부 업무 실패 검증")
    assert count(db, db.tables.inbox) == business_value(db) == 0


def test_independent_consumers_process_same_event(db, event):
    assert consume(db, event, consumer="asset-live")
    assert consume(db, event, consumer="notification")
    assert business_value(db) == count(db, db.tables.inbox) == 2


@pytest.mark.parametrize("mode", ["live", "paper"])
def test_inbox_same_id_different_payload_or_mode_is_not_successful_duplicate(db, event, mode):
    consume(db, event)
    altered = event.model_copy(update={"mode": mode, "payload": {"different": True}})
    store = MessagingStore(db.tables, mode=mode)
    with pytest.raises(MessagingConflictError), db.engine.begin() as connection:
        with store.inbox_once(connection, altered, consumer="asset-live"):
            pytest.fail("충돌 본문은 업무 블록에 도달하면 안 됩니다.")
    assert business_value(db) == 1


def test_concurrent_consumers_commit_business_once(db, event):
    barrier = Barrier(2)
    def worker():
        barrier.wait(timeout=5)
        return consume(db, event)
    with ThreadPoolExecutor(max_workers=2) as executor:
        futures = [executor.submit(worker) for _ in range(2)]
        assert sorted(f.result(timeout=10) for f in futures) == [False, True]
    assert count(db, db.tables.inbox) == business_value(db) == 1


def test_concurrent_inbox_payload_conflict_is_rejected(db, event):
    barrier = Barrier(2)
    altered = event.model_copy(update={"payload": {"different": True}})
    def worker(message):
        barrier.wait(timeout=5)
        try:
            return consume(db, message)
        except MessagingConflictError:
            return "conflict"
    with ThreadPoolExecutor(max_workers=2) as executor:
        futures = [executor.submit(worker, message) for message in (event, altered)]
        values = [future.result(timeout=10) for future in futures]
    assert values.count(True) == 1 and values.count("conflict") == 1
    assert business_value(db) == count(db, db.tables.inbox) == 1


def test_waiting_consumer_can_process_after_first_transaction_rolls_back(db, event):
    held, release, started = Event(), Event(), Event()
    def first():
        try:
            with db.engine.begin() as connection:
                with db.store.inbox_once(connection, event, consumer="asset-live") as fresh:
                    assert fresh
                    increment(db, connection)
                    held.set()
                    assert release.wait(timeout=5)
                    raise RuntimeError("첫 처리자 중단")
        except RuntimeError:
            return "rolled-back"
    def second():
        started.set()
        return consume(db, event)
    with ThreadPoolExecutor(max_workers=2) as executor:
        primary = executor.submit(first)
        try:
            assert held.wait(timeout=5)
            secondary = executor.submit(second)
            assert started.wait(timeout=5)
        finally:
            release.set()
        assert primary.result(timeout=10) == "rolled-back"
        assert secondary.result(timeout=10)
    assert business_value(db) == count(db, db.tables.inbox) == 1


@pytest.mark.parametrize("different", [False, True])
def test_concurrent_outbox_replay_keeps_one_complete_intent(db, event, different):
    barrier = Barrier(2)
    def worker(destination):
        barrier.wait(timeout=5)
        try:
            with db.engine.begin() as connection:
                return db.store.append_outbox(connection, event, destinations={destination})
        except MessagingConflictError:
            return "conflict"
    with ThreadPoolExecutor(max_workers=2) as executor:
        first = executor.submit(worker, "asset-live")
        second = executor.submit(worker, "notification" if different else "asset-live")
        values = [first.result(timeout=10), second.result(timeout=10)]
    assert values.count(True) == 1
    assert ("conflict" in values) if different else (False in values)
    assert count(db, db.tables.events) == count(db, db.tables.deliveries) == 1


def test_transaction_is_required_and_same_mode_is_checked_on_reads(db, event):
    with db.engine.connect() as connection, pytest.raises(ValueError):
        db.store.append_outbox(connection, event, destinations={"asset-live"})
    with db.engine.begin() as connection:
        db.store.append_outbox(connection, event, destinations={"asset-live"})
        paper = MessagingStore(db.tables, mode="paper")
        with pytest.raises(MessagingConflictError):
            paper.load_outbox(connection, event.event_id)
        with pytest.raises(MessagingConflictError):
            paper.mark_published(connection, event.event_id, destination="asset-live", sqs_message_id="id")


@pytest.mark.parametrize("isolation", ["AUTOCOMMIT", "REPEATABLE READ"])
def test_unsupported_isolation_is_rejected(db, event, isolation):
    with db.engine.connect().execution_options(isolation_level=isolation) as connection, connection.begin():
        with pytest.raises(ValueError):
            db.store.append_outbox(connection, event, destinations={"asset-live"})
    assert count(db, db.tables.events) == 0


def test_service_session_connection_has_no_hidden_commit(db, event):
    with Session(db.engine) as session, session.begin():
        connection = session.connection()
        increment(db, connection)
        db.store.append_outbox(connection, event, destinations={"asset-live"})
        with db.store.inbox_once(connection, event, consumer="asset-live") as fresh:
            assert fresh
        # 다른 연결에는 외부 업무 트랜잭션이 커밋되기 전까지 기록이 보이지 않습니다.
        assert count(db, db.tables.events) == count(db, db.tables.inbox) == business_value(db) == 0
    assert count(db, db.tables.events) == count(db, db.tables.inbox) == business_value(db) == 1


@pytest.mark.parametrize("fail", [False, True])
def test_actual_orm_flush_shares_commit_or_rollback_with_inbox(db, event, fail):
    # 서비스 ORM도 같은 Connection을 사용하고 savepoint 안에서 flush하도록 검증합니다.
    class BusinessCounter:
        pass
    mapper = registry()
    mapper.map_imperatively(BusinessCounter, db.business)
    try:
        def process():
            with Session(db.engine) as session, session.begin():
                with db.store.inbox_once(session.connection(), event, consumer="asset-live") as fresh:
                    assert fresh
                    record = session.get(BusinessCounter, 1)
                    record.value += 1
                    session.flush()
                    if fail:
                        raise RuntimeError("ORM 업무 실패 검증")
        if fail:
            with pytest.raises(RuntimeError):
                process()
        else:
            process()
        assert count(db, db.tables.inbox) == business_value(db) == (0 if fail else 1)
    finally:
        mapper.dispose()


def test_database_failure_does_not_expose_sql_parameters_or_original_exception(db, event):
    with pytest.raises(MessagingStorageError) as error, db.engine.begin() as connection:
        # 테스트 전용 테이블만 트랜잭션 안에서 잠시 제거하며 외부 rollback으로 복원합니다.
        connection.execute(DropTable(db.tables.inbox))
        with db.store.inbox_once(connection, event, consumer="asset-live"):
            pytest.fail("DB 오류는 업무 블록 전에 전달되어야 합니다.")
    assert error.value.__context__ is None
    assert "INSERT" not in str(error.value)
    assert "inbox_events" not in str(error.value)
    assert not error.value.retryable_transaction
    assert count(db, db.tables.inbox) == 0
