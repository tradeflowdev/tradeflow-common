"""Standard SQS로 Outbox를 발행하는 동기 Worker입니다. 순서 보장용 FIFO 경로와 구분합니다."""

from collections.abc import Callable, Mapping
from dataclasses import dataclass
import math
from threading import Event
from time import monotonic
from uuid import UUID

from sqlalchemy import select
from sqlalchemy.engine import Engine

from .sqs import SqsQueue, SqsTransportError
from .storage import MessagingConflictError, MessagingStorageError, MessagingStore, _db


@dataclass(frozen=True)
class Published:
    # 성공 결과에는 업무 본문이나 큐 인증정보를 넣지 않습니다.
    event_id: UUID
    destination: str
    sqs_message_id: str


@dataclass(frozen=True)
class PublisherFailure:
    destination: str
    kind: str
    outcome_unknown: bool


class OutboxPublisher:
    def __init__(self, engine: Engine, store: MessagingStore, *, routes: Mapping[str, SqsQueue]):
        # 엔진·큐 수명은 서비스가 관리합니다. Worker는 발행 전용 DB 트랜잭션을 엽니다.
        if engine.dialect.name != "postgresql" or not routes:
            raise ValueError("PostgreSQL 엔진과 전달 대상 구성이 필요합니다.")
        urls, environments = set(), set()
        for destination, queue in routes.items():
            store._name(destination)
            if not isinstance(queue, SqsQueue) or queue.settings.mode != store.mode:
                raise ValueError("저장소와 큐의 거래 모드가 일치해야 합니다.")
            if queue.settings.queue_url.endswith(".fifo"):
                raise ValueError("현재 발행 Worker는 Standard 큐만 지원합니다.")
            if queue.settings.queue_url in urls:
                raise ValueError("독립 전달 대상은 서로 다른 큐를 사용해야 합니다.")
            urls.add(queue.settings.queue_url)
            environments.add(queue.settings.environment)
        if len(environments) != 1:
            raise ValueError("하나의 발행 Worker에 로컬·운영 큐를 혼합할 수 없습니다.")
        self.engine, self.store, self._routes = engine, store, dict(routes)

    def run_once(self, destination: str) -> Published | None:
        """지정 대상 한 건을 발행·커밋합니다. 잠긴 행은 건너뛰고 없으면 None을 반환합니다."""
        if destination not in self._routes:
            raise ValueError("구성된 전달 대상만 처리할 수 있습니다.")

        def attempt():
            # SQS 요청 동안 행 잠금을 유지합니다. 장애 시 DB 기록은 rollback되고 재발행할 수 있습니다.
            with self.engine.begin() as connection:
                self.store._require_transaction(connection)
                events, deliveries = self.store.tables.events, self.store.tables.deliveries
                statement = (
                    select(deliveries.c.event_id)
                    .join(events, events.c.event_id == deliveries.c.event_id)
                    .where(events.c.mode == self.store.mode, deliveries.c.destination == destination,
                           deliveries.c.published_at.is_(None))
                    .order_by(events.c.created_at, events.c.event_id)
                    .with_for_update(of=deliveries, skip_locked=True).limit(1)
                )
                event_id = connection.execute(statement).scalar_one_or_none()
                if event_id is None:
                    return None
                event = self.store.load_outbox(connection, event_id)
                message_id = self._routes[destination].publish(event)
                if not self.store.mark_published(connection, event_id, destination=destination, sqs_message_id=message_id):
                    raise MessagingConflictError("처리 중인 Outbox 발행 상태가 일치하지 않습니다.")
                result = Published(event_id, destination, message_id)
            # 외부 DB commit까지 성공한 뒤에만 발행 완료를 반환합니다.
            return result

        # 연결·commit 오류도 SQL/인자를 노출하지 않습니다. 이 오류는 SQS 접수 후에도 발생할 수 있습니다.
        return _db(attempt)

    def run(self, stop: Event, *, idle_seconds: float, retry_seconds: float,
            on_failure: Callable[[PublisherFailure], None]) -> None:
        """전달 대상을 순환 처리합니다. 운영 간격은 호출자가 정하며 중단 신호를 기다릴 수 있습니다."""
        for value in (idle_seconds, retry_seconds):
            if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value) or value <= 0:
                raise ValueError("유휴·재시도 대기 시간을 양수로 명시해 주세요.")
        if not callable(on_failure):
            raise ValueError("발행 실패를 관찰할 콜백이 필요합니다.")
        ready_at = dict.fromkeys(self._routes, 0.0)
        while not stop.is_set():
            attempted = False
            for destination in self._routes:
                if stop.is_set():
                    return
                if ready_at[destination] > monotonic():
                    continue
                attempted = True
                failure = None
                try:
                    result = self.run_once(destination)
                except SqsTransportError as error:
                    # 권한·명확한 요청 거절은 설정을 고쳐야 하므로 무한 자동 재시도하지 않습니다.
                    if error.kind != "unavailable" and not error.outcome_unknown:
                        raise
                    failure = PublisherFailure(destination, error.kind, error.outcome_unknown)
                except MessagingStorageError:
                    # commit 응답 유실이면 발행·DB 반영 여부가 불확실합니다. 새 ID를 발급하지 않습니다.
                    failure = PublisherFailure(destination, "storage", True)
                else:
                    ready_at[destination] = monotonic() + (idle_seconds if result is None else 0)
                if failure is not None:
                    ready_at[destination] = monotonic() + retry_seconds
                    on_failure(failure)
            if not attempted:
                # 한 대상의 실패 대기 중에도 준비된 다른 대상은 처리하며 종료 신호에는 즉시 깨어납니다.
                stop.wait(max(0, min(ready_at.values()) - monotonic()))
