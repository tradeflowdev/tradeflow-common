"""외부 인증 없이 공통 테스트 메시지와 로컬 SQS 클라이언트를 준비합니다."""

from datetime import UTC, datetime
from uuid import UUID

import pytest

import os
from types import SimpleNamespace
from uuid import uuid4

from sqlalchemy import Column, Integer, MetaData, Table, create_engine
from sqlalchemy.engine import make_url
from sqlalchemy.schema import CreateSchema, DropSchema
from tradeflow_common.messaging.storage import MessagingStore, MessagingTables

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


# 저장소·발행 Worker가 실제 PostgreSQL 검증 경계를 공유합니다.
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
