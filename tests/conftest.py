"""외부 인증 없이 공통 테스트 메시지와 로컬 SQS 클라이언트를 준비합니다."""

from datetime import UTC, datetime
from uuid import UUID

import pytest

from tradeflow_common.messaging import EventEnvelope, SqsQueue, SqsSettings


@pytest.fixture
def event():
    return EventEnvelope(event_id=UUID("c8342101-be75-4eb0-9311-e2cb14fcb435"), event_type="ContractProbe",
                         schema_version=1, mode="live", occurred_at=datetime(2026, 12, 16, tzinfo=UTC),
                         payload={"amount": "0.00000001", "user_id": 1})


@pytest.fixture
def queue():
    settings = SqsSettings("local", "live", "ap-northeast-2",
                           "http://127.0.0.1:4566/000000000000/tradeflow-live-test", "http://127.0.0.1:4566")
    instance = SqsQueue(settings, event_types={"ContractProbe"})
    yield instance
    instance.close()
