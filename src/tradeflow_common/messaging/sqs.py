"""로컬/운영에서 같은 호출 흐름을 사용하는 동기 SQS Worker 어댑터입니다."""

import re
from dataclasses import dataclass, field
from typing import Literal
from urllib.parse import urlsplit

import boto3
from botocore.config import Config
from botocore.exceptions import BotoCoreError, ClientError, NoCredentialsError, ParamValidationError, PartialCredentialsError

from .envelope import ContractError, EventEnvelope


@dataclass(frozen=True)
class SqsSettings:
    # 환경과 거래 모드는 별개입니다. 운영 paper도 실제 AWS의 별도 큐를 사용합니다.
    environment: Literal["local", "production"]
    mode: Literal["paper", "live"]
    region: str
    queue_url: str = field(repr=False)
    endpoint_url: str | None = None

    def __post_init__(self):
        if self.environment not in {"local", "production"} or self.mode not in {"paper", "live"}:
            raise ValueError("SQS 환경·모드를 확인해 주세요.")
        if not re.fullmatch(r"[a-z]{2}(?:-[a-z]+)+-\d+", self.region):
            raise ValueError("AWS 리전을 확인해 주세요.")
        queue = urlsplit(self.queue_url)
        if queue.username is not None or queue.password is not None or queue.query or queue.fragment:
            raise ValueError("SQS Queue URL을 확인해 주세요.")
        # LocalStack dynamic URL은 /queue/{region}/{account}/{name} 형식을 반환합니다.
        prefix = rf"(?:/queue/{re.escape(self.region)})?" if self.environment == "local" else ""
        if not re.fullmatch(rf"{prefix}/\d{{12}}/tradeflow-{self.mode}-[A-Za-z0-9_-]+(?:\.fifo)?", queue.path):
            raise ValueError("거래 모드별 TradeFlow Queue URL이 필요합니다.")
        if self.environment == "local":
            endpoint = urlsplit(self.endpoint_url or "")
            allowed = {"localhost", "127.0.0.1", "localstack", "localstack.tradeflow",
                       "localstack.tradeflow.svc", "localstack.tradeflow.svc.cluster.local"}
            if (endpoint.scheme != "http" or endpoint.hostname not in allowed
                or endpoint.port is None or endpoint.username is not None or endpoint.password is not None
                or endpoint.path not in {"", "/"} or endpoint.query or endpoint.fragment
                or queue.scheme != "http" or queue.hostname != endpoint.hostname or queue.port != endpoint.port):
                raise ValueError("같은 로컬 LocalStack 주소의 endpoint와 Queue URL이 필요합니다.")
        else:
            # endpoint 환경변수를 통한 운영 요청 우회도 클라이언트 구성에서 차단합니다.
            suffix = "amazonaws.com.cn" if self.region.startswith("cn-") else "amazonaws.com"
            if (self.endpoint_url is not None or queue.scheme != "https"
                or queue.hostname != f"sqs.{self.region}.{suffix}" or queue.port not in {None, 443}):
                raise ValueError("운영은 해당 리전의 AWS SQS HTTPS 주소만 사용합니다.")


class SqsTransportError(RuntimeError):
    def __init__(self, operation: str, kind: str, outcome_unknown: bool):
        # 재시도는 호출자의 Outbox/업무 정책이 결정합니다. 원래 AWS 예외를 보관하지 않습니다.
        self.operation, self.kind, self.outcome_unknown = operation, kind, outcome_unknown
        super().__init__(f"SQS {operation} 실패 ({kind})")


@dataclass(frozen=True, repr=False)
class Delivery:
    # 본문·ReceiptHandle은 repr/로그에 노출하지 않고 받은 큐에만 수신 확인합니다.
    message_id: str
    receive_count: int
    _body: str
    _receipt: str
    _owner: object
    _mode: str
    _types: frozenset[str]
    _group: str | None
    _fifo: bool

    @property
    def message_group_id(self) -> str | None:
        """소비자가 본문 소유자와 실제 FIFO 그룹을 대조할 읽기 전용 메타데이터입니다."""
        return self._group

    def event(self) -> EventEnvelope:
        event = EventEnvelope.from_json(self._body)
        if event.mode != self._mode or event.event_type not in self._types:
            raise ContractError("메시지 모드 또는 이벤트 종류가 일치하지 않습니다.")
        if self._fifo and (not self._group or not self._group.startswith(self._mode + ":")):
            raise ContractError("FIFO 메시지 그룹의 모드가 일치하지 않습니다.")
        return event


class SqsQueue:
    @property
    def event_types(self) -> frozenset[str]:
        """소비 Worker가 handler 구성과 비교할 수 있도록 불변 허용 목록을 제공합니다."""
        return self._types

    def __init__(self, settings: SqsSettings, *, event_types: set[str]):
        if not event_types or any(not isinstance(t, str) or not t for t in event_types):
            raise ValueError("지원할 이벤트 종류를 명시해 주세요.")
        self.settings, self._types = settings, frozenset(event_types)
        self._owner, self._fifo = object(), settings.queue_url.endswith(".fifo")
        # 이 패키지는 .env를 읽거나 AWS 키를 저장하지 않습니다. SDK의 기본 인증 체인을 사용합니다.
        options = {"region_name": settings.region}
        config = {"ignore_configured_endpoint_urls": True}
        if settings.environment == "local":
            options.update(endpoint_url=settings.endpoint_url, aws_access_key_id="test", aws_secret_access_key="test")
            config["proxies"] = {}
        try:
            client = boto3.client("sqs", config=Config(**config), **options)
        except (BotoCoreError, ClientError):
            pass
        else:
            self._client = client
            return
        raise SqsTransportError("initialize", "configuration", False)

    def _call(self, operation, **kwargs):
        # 통신·권한 오류를 빈 수신이나 발행 성공으로 숨기지 않습니다.
        try:
            result = getattr(self._client, operation)(QueueUrl=self.settings.queue_url, **kwargs)
        except ClientError as exc:
            code = exc.response.get("Error", {}).get("Code", "")
            kind = "authorization" if code in {"AccessDenied", "AccessDeniedException", "InvalidClientTokenId", "ExpiredToken"} else "rejected"
            if code in {"RequestThrottled", "ThrottlingException", "ServiceUnavailable", "InternalError"}:
                kind = "unavailable"
            # 5xx 응답도 외부 반영 여부가 불확실할 수 있습니다.
            status = exc.response.get("ResponseMetadata", {}).get("HTTPStatusCode", 0)
            if status >= 500:
                kind = "unavailable"
            unknown = status >= 500 and operation != "receive_message"
        except (NoCredentialsError, PartialCredentialsError):
            # 인증값 누락은 네트워크 장애가 아니며 Worker가 무한 재시도하지 않게 구분합니다.
            kind, unknown = "authorization", False
        except ParamValidationError:
            kind, unknown = "rejected", False
        except BotoCoreError:
            kind, unknown = "unavailable", operation != "receive_message"
        else:
            return result
        raise SqsTransportError(operation, kind, unknown)

    def publish(self, event: EventEnvelope, *, group_id: str | None = None, deduplication_id: str | None = None) -> str:
        # 발행 측도 모드·이벤트 종류를 확인하며 메시지 자체로 실행 모드를 전환하지 않습니다.
        body = event.to_json()
        checked = EventEnvelope.from_json(body)
        if checked.mode != self.settings.mode or checked.event_type not in self._types:
            raise ContractError("발행할 메시지 모드 또는 이벤트 종류가 일치하지 않습니다.")
        options = {}
        if self._fifo:
            for value in (group_id, deduplication_id):
                if not isinstance(value, str) or not re.fullmatch(r"[!-~]{1,128}", value):
                    raise ValueError("FIFO 그룹·중복 제거 식별자를 명시해 주세요.")
            if not group_id.startswith(self.settings.mode + ":"):
                raise ValueError("FIFO 그룹은 거래 모드 접두사가 필요합니다.")
            options = {"MessageGroupId": group_id, "MessageDeduplicationId": deduplication_id}
        elif group_id is not None or deduplication_id is not None:
            raise ValueError("Standard 큐에는 FIFO 식별자를 사용하지 않습니다.")
        result = self._call("send_message", MessageBody=body, **options)
        if not result.get("MessageId"):
            raise SqsTransportError("send_message", "protocol", True)
        return result["MessageId"]

    def receive(self, *, wait_seconds: int, visibility_seconds: int, max_messages: int = 1) -> list[Delivery]:
        # visibility·long polling은 서비스가 정합니다. 배치 내 자동 병렬 처리·삭제는 하지 않습니다.
        self._seconds(wait_seconds, 20)
        self._seconds(visibility_seconds, 43200)
        if type(max_messages) is not int or not 1 <= max_messages <= 10:
            raise ValueError("수신 개수는 1~10이어야 합니다.")
        result = self._call("receive_message", WaitTimeSeconds=wait_seconds, VisibilityTimeout=visibility_seconds,
                            MaxNumberOfMessages=max_messages, MessageSystemAttributeNames=["ApproximateReceiveCount", "MessageGroupId"])
        deliveries = []
        # 잘못된 본문도 ReceiptHandle과 함께 반환해 호출자가 실패·DLQ 정책을 적용할 수 있게 합니다.
        try:
            for item in result.get("Messages", []):
                deliveries.append(Delivery(item["MessageId"], int(item["Attributes"]["ApproximateReceiveCount"]),
                                           item["Body"], item["ReceiptHandle"], self._owner, self.settings.mode,
                                           self._types, item.get("Attributes", {}).get("MessageGroupId"), self._fifo))
        except (KeyError, TypeError, ValueError):
            pass
        else:
            return deliveries
        raise SqsTransportError("receive_message", "protocol", False)

    def delete(self, delivery: Delivery) -> None:
        # DB 커밋 후에만 호출합니다. 다른 큐/클라이언트의 수신 핸들은 거절합니다.
        self._check_owner(delivery)
        self._call("delete_message", ReceiptHandle=delivery._receipt)

    def change_visibility(self, delivery: Delivery, *, seconds: int) -> None:
        self._check_owner(delivery)
        self._seconds(seconds, 43200)
        self._call("change_message_visibility", ReceiptHandle=delivery._receipt, VisibilityTimeout=seconds)

    def _check_owner(self, delivery):
        if not isinstance(delivery, Delivery) or delivery._owner is not self._owner:
            raise ValueError("이 클라이언트에서 수신한 메시지만 처리할 수 있습니다.")

    @staticmethod
    def _seconds(value, maximum):
        if type(value) is not int or not 0 <= value <= maximum:
            raise ValueError("SQS 시간 범위를 확인해 주세요.")

    def close(self) -> None:
        self._client.close()
