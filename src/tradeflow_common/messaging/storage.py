"""서비스 소유의 PostgreSQL Connection 안에서만 동작하는 Outbox/Inbox 저장 기반입니다."""

from collections.abc import Iterable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from hashlib import sha256
import json
import re
from uuid import UUID

from sqlalchemy import CheckConstraint, Column, DateTime, ForeignKey, MetaData, String, Table, Text, Uuid, func, select, update
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.engine import Connection
from sqlalchemy.exc import SQLAlchemyError

from .envelope import EventEnvelope


class MessagingConflictError(ValueError):
    """동일 이벤트 ID의 본문·모드·전달 대상 충돌입니다. 입력 원문을 포함하지 않습니다."""


class MessagingStorageError(RuntimeError):
    def __init__(self, *, retryable_transaction: bool = False):
        # 재시도 가능한 DB 오류도 개별 SQL만 재실행하지 않고 업무 트랜잭션 전체를 복구합니다.
        self.retryable_transaction = retryable_transaction
        super().__init__("메시지 저장 작업에 실패했습니다.")


def _db(operation):
    """SQL·인자·원본 DB 오류가 공통 모듈의 예외에 포함되지 않도록 경계를 둡니다."""
    try:
        result = operation()
    except SQLAlchemyError as exc:
        retryable = getattr(getattr(exc, "orig", None), "sqlstate", None) in {"40001", "40P01"}
    else:
        return result
    raise MessagingStorageError(retryable_transaction=retryable)


@dataclass(frozen=True)
class MessagingTables:
    events: Table
    deliveries: Table
    inbox: Table

    @classmethod
    def register(cls, metadata: MetaData) -> "MessagingTables":
        # 서비스 Base.metadata에 등록만 합니다. DB 연결·create_all·마이그레이션은 수행하지 않습니다.
        events = Table(
            "outbox_events", metadata,
            Column("event_id", Uuid, primary_key=True),
            Column("mode", String(5), nullable=False),
            Column("body", Text, nullable=False),
            Column("body_hash", String(64), nullable=False),
            Column("created_at", DateTime(timezone=True), nullable=False, server_default=func.now()),
            CheckConstraint("mode IN ('paper', 'live')", name="outbox_valid_mode"),
        )
        deliveries = Table(
            "outbox_deliveries", metadata,
            Column("event_id", Uuid, ForeignKey(events.c.event_id), primary_key=True),
            Column("destination", String(128), primary_key=True),
            Column("published_at", DateTime(timezone=True)),
            Column("sqs_message_id", String(128)),
            # SQS 접수 시각과 메시지 ID는 함께 기록하고 소비 완료 상태로 해석하지 않습니다.
            CheckConstraint(
                "(published_at IS NULL AND sqs_message_id IS NULL) OR "
                "(published_at IS NOT NULL AND sqs_message_id IS NOT NULL AND length(sqs_message_id) > 0)",
                name="delivery_publication_pair",
            ),
            CheckConstraint("length(destination) > 0", name="delivery_destination_present"),
        )
        inbox = Table(
            "inbox_events", metadata,
            Column("consumer", String(128), primary_key=True),
            Column("event_id", Uuid, primary_key=True),
            Column("mode", String(5), nullable=False),
            # 본문 대신 검증용 해시를 보관해 같은 ID의 다른 내용을 성공한 중복으로 인정하지 않습니다.
            Column("body_hash", String(64), nullable=False),
            Column("recorded_at", DateTime(timezone=True), nullable=False, server_default=func.now()),
            CheckConstraint("mode IN ('paper', 'live')", name="inbox_valid_mode"),
            CheckConstraint("length(consumer) > 0", name="inbox_consumer_present"),
        )
        return cls(events, deliveries, inbox)


class MessagingStore:
    def __init__(self, tables: MessagingTables, *, mode: str):
        if mode not in {"paper", "live"}:
            raise ValueError("메시지 저장소의 거래 모드를 확인해 주세요.")
        self.tables, self.mode = tables, mode

    def _require_transaction(self, connection: Connection) -> None:
        # 별도 세션을 만들지 않습니다. 호출자가 업무 변경에 사용하는 바로 그 Connection을 넘깁니다.
        if connection.dialect.name != "postgresql" or not connection.in_transaction():
            raise ValueError("진행 중인 PostgreSQL 업무 트랜잭션이 필요합니다.")
        isolation, autocommit = _db(lambda: (
            connection.get_isolation_level(), connection.connection.driver_connection.autocommit,
        ))
        # ON CONFLICT 이후 SELECT가 선행 커밋을 보도록 READ COMMITTED로 범위를 명확히 제한합니다.
        if isolation != "READ COMMITTED" or autocommit:
            raise ValueError("READ COMMITTED 트랜잭션만 지원하며 AUTOCOMMIT은 사용할 수 없습니다.")

    def _event_body(self, event: EventEnvelope) -> tuple[EventEnvelope, str, str]:
        # 재검증 후 JSON 객체 키 순서를 정규화합니다. 같은 의미의 payload 키 순서는 충돌이 아닙니다.
        checked = EventEnvelope.from_json(event.to_json())
        if checked.mode != self.mode:
            raise MessagingConflictError("이벤트와 저장소의 거래 모드가 다릅니다.")
        body = json.dumps(checked.model_dump(mode="json"), sort_keys=True, separators=(",", ":"), ensure_ascii=True, allow_nan=False)
        return checked, body, sha256(body.encode("utf-8")).hexdigest()

    @staticmethod
    def _name(value: str) -> str:
        if not isinstance(value, str) or not re.fullmatch(r"[a-z][a-z0-9_.:-]{0,127}", value):
            raise ValueError("메시지 전달 대상·소비자 식별자를 확인해 주세요.")
        return value

    @contextmanager
    def _savepoint(self, connection: Connection) -> Iterator[None]:
        # 호출자가 오류를 잡더라도 이 블록의 부분 기록은 남기지 않고 외부 commit도 수행하지 않습니다.
        transaction = _db(connection.begin_nested)
        try:
            yield
            _db(transaction.commit)
        except BaseException:
            if transaction.is_active:
                _db(transaction.rollback)
            raise

    def append_outbox(self, connection: Connection, event: EventEnvelope, *, destinations: Iterable[str]) -> bool:
        """이벤트와 대상별 전달 의도를 저장합니다. 동일한 재호출이면 False를 반환합니다."""
        self._require_transaction(connection)
        checked, body, digest = self._event_body(event)
        if isinstance(destinations, (str, bytes)):
            raise ValueError("전달 대상 목록이 필요합니다.")
        targets = frozenset(self._name(target) for target in destinations)
        if not targets:
            raise ValueError("전달 대상을 하나 이상 지정해 주세요.")
        events, deliveries = self.tables.events, self.tables.deliveries
        with self._savepoint(connection):
            # 유일성 충돌 시 선행 트랜잭션이 끝날 때까지 PostgreSQL이 대기합니다.
            statement = insert(events).values(event_id=checked.event_id, mode=self.mode, body=body, body_hash=digest)
            created = _db(lambda: connection.execute(statement.on_conflict_do_nothing(
                index_elements=[events.c.event_id],
            ).returning(events.c.event_id))).scalar_one_or_none()
            if created is not None:
                _db(lambda: connection.execute(insert(deliveries), [
                    {"event_id": checked.event_id, "destination": target} for target in sorted(targets)
                ]))
                return True
            existing = _db(lambda: connection.execute(select(events).where(events.c.event_id == checked.event_id))).mappings().one()
            actual = frozenset(_db(lambda: connection.execute(
                select(deliveries.c.destination).where(deliveries.c.event_id == checked.event_id)
            )).scalars())
            if existing["mode"] != self.mode or existing["body"] != body or existing["body_hash"] != digest or actual != targets:
                raise MessagingConflictError("기존 Outbox 이벤트의 본문 또는 전달 대상이 다릅니다.")
            # 재호출로 이미 발행된 대상의 상태를 초기화하거나 새 대상을 몰래 추가하지 않습니다.
            return False

    def load_outbox(self, connection: Connection, event_id: UUID) -> EventEnvelope:
        """발행 재시도는 저장한 원래 ID·시각·본문을 다시 읽어서 사용합니다."""
        self._require_transaction(connection)
        events = self.tables.events
        row = _db(lambda: connection.execute(select(events).where(events.c.event_id == event_id))).mappings().one_or_none()
        if row is None or row["mode"] != self.mode:
            raise MessagingConflictError("이 모드의 Outbox 이벤트를 찾을 수 없습니다.")
        event = EventEnvelope.from_json(row["body"])
        if event.event_id != event_id or event.mode != self.mode or sha256(row["body"].encode()).hexdigest() != row["body_hash"]:
            raise MessagingConflictError("저장된 Outbox 이벤트의 정합성이 올바르지 않습니다.")
        return event

    def mark_published(self, connection: Connection, event_id: UUID, *, destination: str, sqs_message_id: str) -> bool:
        """SQS 접수 후 대상 하나만 표시합니다. 발행 권한·소비 완료·임대 처리는 하지 않습니다."""
        self._require_transaction(connection)
        self._name(destination)
        if not isinstance(sqs_message_id, str) or not re.fullmatch(r"[A-Za-z0-9_-]{1,128}", sqs_message_id):
            raise ValueError("SQS 메시지 식별자를 확인해 주세요.")
        events, deliveries = self.tables.events, self.tables.deliveries
        mode_matches = select(events.c.event_id).where(events.c.event_id == event_id, events.c.mode == self.mode).exists()
        condition = (deliveries.c.event_id == event_id) & (deliveries.c.destination == destination) & mode_matches
        statement = update(deliveries).where(condition, deliveries.c.published_at.is_(None)).values(
            published_at=func.now(), sqs_message_id=sqs_message_id,
        ).returning(deliveries.c.event_id)
        if _db(lambda: connection.execute(statement)).scalar_one_or_none() is not None:
            return True
        exists = _db(lambda: connection.execute(select(deliveries.c.event_id).where(condition))).scalar_one_or_none()
        if exists is None:
            raise MessagingConflictError("이 모드의 전달 대상을 찾을 수 없습니다.")
        # 동시 완료·재시도는 최초 접수 기록을 보존합니다. Worker 실행 권한을 보장하는 API는 아닙니다.
        return False

    @contextmanager
    def inbox_once(self, connection: Connection, event: EventEnvelope, *, consumer: str) -> Iterator[bool]:
        """True인 블록 안에서만 업무를 반영하며, Inbox와 업무 변경은 외부 트랜잭션에 종속됩니다."""
        self._require_transaction(connection)
        checked, _, digest = self._event_body(event)
        consumer = self._name(consumer)
        inbox = self.tables.inbox
        with self._savepoint(connection):
            statement = insert(inbox).values(consumer=consumer, event_id=checked.event_id, mode=self.mode, body_hash=digest)
            fresh = _db(lambda: connection.execute(statement.on_conflict_do_nothing(
                index_elements=[inbox.c.consumer, inbox.c.event_id],
            ).returning(inbox.c.event_id))).scalar_one_or_none() is not None
            if not fresh:
                existing = _db(lambda: connection.execute(select(inbox.c.mode, inbox.c.body_hash).where(
                    inbox.c.consumer == consumer, inbox.c.event_id == checked.event_id,
                ))).one()
                if existing.mode != self.mode or existing.body_hash != digest:
                    raise MessagingConflictError("기존 Inbox 이벤트의 내용이 다릅니다.")
            # 새로운 이벤트만 업무를 실행합니다. 정상 종료해도 commit·SQS 삭제를 자동으로 하지 않습니다.
            yield fresh
