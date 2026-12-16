"""Standard SQS 수신과 Inbox/업무 commit 후 삭제 순서를 묶는 동기 Worker입니다."""

from collections.abc import Callable, Mapping
from dataclasses import dataclass
from inspect import isasyncgenfunction, iscoroutine, iscoroutinefunction, isgenerator, isgeneratorfunction
import math
from threading import Event
from uuid import UUID

from sqlalchemy.engine import Connection, Engine

from .envelope import ContractError, EventEnvelope
from .sqs import Delivery, SqsQueue, SqsTransportError
from .storage import MessagingConflictError, MessagingStorageError, MessagingStore, _db


def _sync_callback(function) -> bool:
    # async/generator 함수를 호출만 하고 업무 완료로 오인하지 않도록 시작 전에 거절합니다.
    return callable(function) and not any(
        check(candidate) for candidate in (function, getattr(function, "__call__", None))
        for check in (iscoroutinefunction, isasyncgenfunction, isgeneratorfunction)
    )


def _completed(result) -> None:
    # 동기 wrapper가 지연 실행 객체를 돌려준 경우에도 Inbox commit/ACK 전에 실패시킵니다.
    if result is not None:
        if iscoroutine(result) or isgenerator(result):
            result.close()
        raise ValueError("동기 callback은 작업 완료 후 None을 반환해야 합니다.")


@dataclass(frozen=True)
class Consumed:
    event_id: UUID
    message_id: str
    duplicate: bool


@dataclass(frozen=True)
class ConsumerFailure:
    # commit 확인 여부와 SQS 처리 결과 불확실성을 구분하며 본문·핸들을 담지 않습니다.
    stage: str
    kind: str
    db_commit_confirmed: bool
    outcome_unknown: bool


class ConsumptionError(RuntimeError):
    def __init__(self, notice: ConsumerFailure, *, continue_polling: bool):
        self.notice, self.continue_polling = notice, continue_polling
        super().__init__(f"SQS 소비 처리 실패 ({notice.stage}/{notice.kind})")


class InboxConsumer:
    def __init__(self, engine: Engine, store: MessagingStore, queue: SqsQueue, *, consumer: str,
                 handlers: Mapping[str, Callable[[Connection, EventEnvelope], None]]):
        # 서비스가 제공한 handler만 실행하며 DB·큐 수명과 업무 스키마는 서비스가 관리합니다.
        store._name(consumer)
        if engine.dialect.name != "postgresql" or queue.settings.mode != store.mode:
            raise ValueError("PostgreSQL 엔진과 일치하는 거래 모드의 큐가 필요합니다.")
        if queue.settings.queue_url.endswith(".fifo"):
            raise ValueError("현재 소비 Worker는 Standard 큐만 지원합니다.")
        if not handlers or set(handlers) != queue.event_types or any(not _sync_callback(h) for h in handlers.values()):
            raise ValueError("큐의 허용 이벤트와 handler 구성이 일치해야 합니다.")
        self.engine, self.store, self.queue = engine, store, queue
        self.consumer, self._handlers = consumer, dict(handlers)

    @staticmethod
    def _poll_options(wait_seconds: int, visibility_seconds: int) -> None:
        SqsQueue._seconds(wait_seconds, 20)
        SqsQueue._seconds(visibility_seconds, 43200)
        if visibility_seconds == 0:
            raise ValueError("소비 Worker의 가시성 제한은 양수여야 합니다.")

    def run_once(self, *, wait_seconds: int, visibility_seconds: int) -> Consumed | None:
        """한 메시지만 처리합니다. 성공은 DB commit과 SQS 삭제 요청 성공을 모두 확인한 상태입니다."""
        self._poll_options(wait_seconds, visibility_seconds)
        failure = None
        try:
            deliveries = self.queue.receive(wait_seconds=wait_seconds, visibility_seconds=visibility_seconds, max_messages=1)
        except SqsTransportError as error:
            failure = ConsumptionError(ConsumerFailure("receive", error.kind, False, error.outcome_unknown),
                                       continue_polling=error.kind == "unavailable" or error.outcome_unknown)
        if failure is not None:
            raise failure
        if not deliveries:
            return None
        return self._consume(deliveries[0])

    def _consume(self, delivery: Delivery) -> Consumed:
        failure = None
        try:
            self.queue._check_owner(delivery)
            event = delivery.event()
        except (ContractError, ValueError):
            # 잘못된 메시지는 Inbox/업무에 넣거나 삭제하지 않습니다. 재전달/DLQ는 큐 정책을 따릅니다.
            failure = ConsumptionError(ConsumerFailure("contract", "invalid", False, False), continue_polling=True)
        if failure is not None:
            raise failure

        stage = "database"
        def apply():
            nonlocal stage
            with self.engine.begin() as connection:
                self.store._require_transaction(connection)
                with self.store.inbox_once(connection, event, consumer=self.consumer) as fresh:
                    if fresh:
                        stage = "handler"
                        # handler는 이 Connection에서 DB 변경만 수행하며 자체 commit·외부 API를 호출하지 않습니다.
                        _completed(self._handlers[event.event_type](connection, event))
                stage = "commit"
            return fresh

        try:
            fresh = _db(apply)
        except MessagingConflictError:
            failure = ConsumptionError(ConsumerFailure("contract", "conflict", False, False), continue_polling=True)
        except MessagingStorageError:
            # commit 응답 유실이면 DB에 이미 반영됐을 수도 있습니다. 삭제하지 않고 Inbox로 재확인합니다.
            failure = ConsumptionError(ConsumerFailure(stage, "storage", False, True), continue_polling=True)
        except Exception:
            # 업무 검증 오류의 입력 본문·원본 예외를 노출하지 않습니다. 프로세스 종료 신호는 잡지 않습니다.
            failure = ConsumptionError(ConsumerFailure(stage, "handler" if stage == "handler" else "configuration", False, False),
                                       continue_polling=stage == "handler")
        if failure is not None:
            raise failure

        try:
            # 중복 이벤트도 기존 Inbox commit을 확인한 뒤 삭제합니다. DB 실패 경로에서는 호출하지 않습니다.
            self.queue.delete(delivery)
        except SqsTransportError as error:
            failure = ConsumptionError(ConsumerFailure("ack", error.kind, True, error.outcome_unknown),
                                       continue_polling=error.kind == "unavailable" or error.outcome_unknown)
        if failure is not None:
            raise failure
        return Consumed(event.event_id, delivery.message_id, duplicate=not fresh)

    def run(self, stop: Event, *, wait_seconds: int, visibility_seconds: int, idle_seconds: float,
            retry_seconds: float, on_failure: Callable[[ConsumerFailure], None]) -> None:
        """실패를 관찰하면서 polling합니다. 메시지 재전달 횟수·DLQ 정책을 임의 변경하지 않습니다."""
        self._poll_options(wait_seconds, visibility_seconds)
        for value in (idle_seconds, retry_seconds):
            if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value) or value <= 0:
                raise ValueError("유휴·재시도 대기 시간을 양수로 명시해 주세요.")
        if not _sync_callback(on_failure):
            raise ValueError("소비 실패를 관찰할 콜백이 필요합니다.")
        while not stop.is_set():
            try:
                result = self.run_once(wait_seconds=wait_seconds, visibility_seconds=visibility_seconds)
            except ConsumptionError as error:
                _completed(on_failure(error.notice))
                if not error.continue_polling:
                    raise
                delay = retry_seconds
            else:
                delay = idle_seconds if result is None else 0
            # 진행 중인 동기 요청/업무는 강제 취소하지 않고 대기·다음 수신만 중단합니다.
            if delay:
                stop.wait(delay)
