"""실제 SQS 접수 후 DB 실패·재발행·Inbox의 업무 중복 방지를 함께 검증합니다."""

import os
from time import monotonic
from uuid import uuid4

import boto3
from botocore.config import Config
import pytest
from sqlalchemy import select, update

from tradeflow_common.messaging import SqsQueue, SqsSettings
from tradeflow_common.messaging.publisher import OutboxPublisher
from tradeflow_common.messaging.storage import MessagingStorageError

pytestmark = [pytest.mark.postgres, pytest.mark.localstack]


def test_real_publish_database_failure_republish_and_inbox_once(db, event, monkeypatch):
    endpoint = os.environ.get("TRADEFLOW_TEST_SQS_ENDPOINT")
    if not endpoint:
        pytest.skip("실제 LocalStack 주소를 명시해야 합니다.")
    name = "tradeflow-live-tf13-" + uuid4().hex
    SqsSettings("local", "live", "ap-northeast-2", endpoint + "/000000000000/" + name, endpoint)
    raw = boto3.client("sqs", endpoint_url=endpoint, region_name="ap-northeast-2",
                       aws_access_key_id="test", aws_secret_access_key="test", config=Config(proxies={}))
    url = raw.create_queue(QueueName=name)["QueueUrl"]
    queue = None
    try:
        queue = SqsQueue(SqsSettings("local", "live", "ap-northeast-2", url, endpoint), event_types={event.event_type})
        with db.engine.begin() as connection:
            db.store.append_outbox(connection, event, destinations={"asset-live"})
        publisher = OutboxPublisher(db.engine, db.store, routes={"asset-live": queue})
        original = db.store.mark_published
        def fail_after_send(*args, **kwargs):
            raise MessagingStorageError()
        monkeypatch.setattr(db.store, "mark_published", fail_after_send)
        with pytest.raises(MessagingStorageError):
            publisher.run_once("asset-live")
        monkeypatch.setattr(db.store, "mark_published", original)
        assert publisher.run_once("asset-live").event_id == event.event_id
        assert publisher.run_once("asset-live") is None
        received = []
        deadline = monotonic() + 10
        while len(received) < 2 and monotonic() < deadline:
            for delivery in queue.receive(wait_seconds=1, visibility_seconds=2, max_messages=10):
                message = delivery.event()
                assert message == event
                with db.engine.begin() as connection:
                    with db.store.inbox_once(connection, message, consumer="asset-live") as fresh:
                        if fresh:
                            connection.execute(update(db.business).values(value=db.business.c.value + 1))
                queue.delete(delivery)
                received.append(delivery.message_id)
        assert len(set(received)) == 2
        with db.engine.connect() as connection:
            assert connection.scalar(select(db.business.c.value)) == 1
    finally:
        # 이 검증이 만든 임시 큐·스키마만 정리하고 기존 업무 자원은 유지합니다.
        if queue:
            queue.close()
        raw.delete_queue(QueueUrl=url)
        raw.close()
