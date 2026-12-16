"""실제 Outbox→SQS→Inbox/업무 commit→삭제 및 잘못된 메시지의 DLQ 경로를 검증합니다."""

from contextlib import contextmanager
import json
import os
from time import monotonic
from uuid import uuid4

import boto3
from botocore.config import Config
import pytest
from sqlalchemy import func, select, update

from tradeflow_common.messaging import SqsQueue, SqsSettings, SqsTransportError
from tradeflow_common.messaging.consumer import ConsumptionError, InboxConsumer
from tradeflow_common.messaging.publisher import OutboxPublisher

pytestmark = [pytest.mark.postgres, pytest.mark.localstack]


@contextmanager
def local_queues(*, redrive=False):
    endpoint = os.environ.get("TRADEFLOW_TEST_SQS_ENDPOINT")
    if not endpoint:
        pytest.skip("실제 LocalStack 주소를 명시해야 합니다.")
    name = "tradeflow-live-tf14-" + uuid4().hex
    SqsSettings("local", "live", "ap-northeast-2", endpoint + "/000000000000/" + name, endpoint)
    raw = boto3.client("sqs", endpoint_url=endpoint, region_name="ap-northeast-2", aws_access_key_id="test",
                       aws_secret_access_key="test", config=Config(proxies={}))
    created, queue, dead = [], None, None
    try:
        attributes = {}
        if redrive:
            dead = raw.create_queue(QueueName=name + "-dlq")["QueueUrl"]
            created.append(dead)
            arn = raw.get_queue_attributes(QueueUrl=dead, AttributeNames=["QueueArn"])["Attributes"]["QueueArn"]
            # 2회는 실패 경로 검증 전용 값이며 운영 큐 정책을 확정하지 않습니다.
            attributes["RedrivePolicy"] = json.dumps({"deadLetterTargetArn": arn, "maxReceiveCount": "2"})
        url = raw.create_queue(QueueName=name, Attributes=attributes)["QueueUrl"]
        created.append(url)
        queue = SqsQueue(SqsSettings("local", "live", "ap-northeast-2", url, endpoint), event_types={"ContractProbe"})
        yield queue, raw, dead
    finally:
        if queue:
            queue.close()
        for url in reversed(created):
            raw.delete_queue(QueueUrl=url)
        raw.close()


def make_consumer(db, queue):
    def apply(connection, message):
        connection.execute(update(db.business).values(value=db.business.c.value + 1))
    return InboxConsumer(db.engine, db.store, queue, consumer="asset-live", handlers={"ContractProbe": apply})


def test_actual_pipeline_ack_failure_redelivery_does_not_repeat_business(db, event, monkeypatch):
    with local_queues() as (queue, raw, dead):
        with db.engine.begin() as connection:
            db.store.append_outbox(connection, event, destinations={"asset-live"})
        publisher = OutboxPublisher(db.engine, db.store, routes={"asset-live": queue})
        assert publisher.run_once("asset-live").event_id == event.event_id
        consumer = make_consumer(db, queue)
        original, captured = queue.delete, []
        def fail_ack(item):
            captured.append(item)
            raise SqsTransportError("delete_message", "unavailable", True)
        monkeypatch.setattr(queue, "delete", fail_ack)
        with pytest.raises(ConsumptionError) as error:
            consumer.run_once(wait_seconds=1, visibility_seconds=5)
        assert error.value.notice.db_commit_confirmed
        queue.change_visibility(captured[0], seconds=0)
        monkeypatch.setattr(queue, "delete", original)
        retried = consumer.run_once(wait_seconds=1, visibility_seconds=5)
        assert retried.duplicate and retried.event_id == event.event_id
        assert consumer.run_once(wait_seconds=1, visibility_seconds=5) is None
        with db.engine.connect() as connection:
            assert connection.scalar(select(db.business.c.value)) == 1
            assert connection.scalar(select(func.count()).select_from(db.tables.inbox)) == 1


def test_wrong_mode_is_not_committed_or_deleted_and_reaches_dlq(db, event, monkeypatch):
    with local_queues(redrive=True) as (queue, raw, dead):
        body = event.model_copy(update={"mode": "paper"}).to_json()
        raw.send_message(QueueUrl=queue.settings.queue_url, MessageBody=body)
        consumer = make_consumer(db, queue)
        original_receive, received = queue.receive, []
        def capture(**kwargs):
            batch = original_receive(**kwargs)
            received.extend(batch)
            return batch
        monkeypatch.setattr(queue, "receive", capture)
        monkeypatch.setattr(queue, "delete", lambda item: pytest.fail("잘못된 모드 메시지 삭제"))
        rejected, moved = 0, False
        deadline = monotonic() + 10
        while monotonic() < deadline:
            try:
                consumer.run_once(wait_seconds=1, visibility_seconds=5)
            except ConsumptionError as error:
                assert error.notice.stage == "contract"
                rejected += 1
                queue.change_visibility(received[-1], seconds=0)
            messages = raw.receive_message(QueueUrl=dead, WaitTimeSeconds=0).get("Messages", [])
            if messages:
                assert messages[0]["Body"] == body
                moved = True
                break
        assert moved and rejected >= 2
        with db.engine.connect() as connection:
            assert connection.scalar(select(db.business.c.value)) == 0
            assert connection.scalar(select(func.count()).select_from(db.tables.inbox)) == 0
