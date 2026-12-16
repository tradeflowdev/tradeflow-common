"""임시 모드별 큐에서 공통 패키지의 실제 SQS 경로만 선택적으로 검증합니다."""

import os
from uuid import uuid4

import boto3
import pytest
from botocore.config import Config

from tradeflow_common.messaging import ContractError, SqsQueue, SqsSettings


@pytest.mark.localstack
@pytest.mark.parametrize("fifo", [False, True])
def test_actual_delivery_acknowledgement_and_mode_rejection(event, fifo):
    endpoint = os.environ.get("TRADEFLOW_TEST_SQS_ENDPOINT")
    if not endpoint:
        pytest.skip("실제 LocalStack 주소를 명시한 경우에만 실행합니다.")
    # 설정 검사 후에만 테스트 인증 클라이언트를 생성하며 임의 외부 주소로 접속하지 않습니다.
    name = "tradeflow-live-tf11-" + uuid4().hex + (".fifo" if fifo else "")
    SqsSettings("local", "live", "ap-northeast-2", endpoint + "/000000000000/" + name, endpoint)
    raw = boto3.client("sqs", endpoint_url=endpoint, region_name="ap-northeast-2",
                       aws_access_key_id="test", aws_secret_access_key="test", config=Config(proxies={}))
    url = raw.create_queue(QueueName=name, Attributes={"FifoQueue": "true"} if fifo else {})["QueueUrl"]
    queue = None
    try:
        queue = SqsQueue(SqsSettings("local", "live", "ap-northeast-2", url, endpoint), event_types={event.event_type})
        options = {"group_id": "live:account-1", "deduplication_id": str(event.event_id)} if fifo else {}
        queue.publish(event, **options)
        if fifo:
            # 같은 이벤트 재발행에는 같은 식별자를 사용합니다. DB 중복 반영 보장과는 별개입니다.
            queue.publish(event, **options)
        delivery = queue.receive(wait_seconds=1, visibility_seconds=2)[0]
        assert delivery.event() == event
        queue.change_visibility(delivery, seconds=0)
        redelivered = queue.receive(wait_seconds=1, visibility_seconds=2)[0]
        assert redelivered.message_id == delivery.message_id
        assert redelivered.receive_count >= 2
        queue.delete(redelivered)
        assert queue.receive(wait_seconds=1, visibility_seconds=2) == []

        # 큐가 같더라도 다른 모드의 본문은 업무 이벤트로 해석하지 않습니다.
        invalid = event.model_copy(update={"mode": "paper"}).to_json()
        fifo_options = {"MessageGroupId": "live:account-1", "MessageDeduplicationId": str(uuid4())} if fifo else {}
        raw.send_message(QueueUrl=url, MessageBody=invalid, **fifo_options)
        rejected = queue.receive(wait_seconds=1, visibility_seconds=2)[0]
        with pytest.raises(ContractError):
            rejected.event()
        queue.change_visibility(rejected, seconds=0)
        assert queue.receive(wait_seconds=1, visibility_seconds=2)[0].message_id == rejected.message_id
    finally:
        # 이 실행에서 만든 큐만 정리하며 TF-10 검증 큐와 DB에는 접근하지 않습니다.
        if queue:
            queue.close()
        raw.delete_queue(QueueUrl=url)
        raw.close()
