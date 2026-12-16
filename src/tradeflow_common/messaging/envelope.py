"""업무 payload와 분리한 버전 1 공통 메시지 봉투입니다."""

import json
from datetime import UTC
from typing import Literal
from uuid import UUID

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, JsonValue, ValidationError, field_validator


class ContractError(ValueError):
    """입력 본문이나 인증정보를 담지 않는 안전한 계약 오류입니다."""


class EventEnvelope(BaseModel):
    # 발행 재시도에도 같은 ID·시각을 재사용하도록 자동 생성 기본값을 두지 않습니다.
    model_config = ConfigDict(extra="forbid", frozen=True, strict=True, hide_input_in_errors=True, allow_inf_nan=False)
    event_id: UUID
    event_type: str = Field(pattern=r"^[A-Za-z][A-Za-z0-9_.-]*$", max_length=128)
    schema_version: Literal[1]
    mode: Literal["paper", "live"]
    occurred_at: AwareDatetime
    payload: dict[str, JsonValue] = Field(repr=False)

    @field_validator("schema_version", mode="before")
    @classmethod
    def exact_version(cls, value):
        # JSON true와 1.0을 버전 1로 취급하지 않습니다.
        if type(value) is not int or value != 1:
            raise ValueError("지원하지 않는 메시지 버전입니다.")
        return value

    @field_validator("occurred_at")
    @classmethod
    def utc_time(cls, value):
        # 로컬 시각 해석 차이가 없도록 시간대가 있는 시각만 UTC로 정규화합니다.
        return value.astimezone(UTC)

    def to_json(self) -> str:
        # frozen 모델의 내부 dict도 변경될 수 있으므로 발행 직전에 다시 검증합니다.
        try:
            body = json.dumps(self.model_dump(mode="json"), ensure_ascii=True, allow_nan=False)
            type(self).model_validate_json(body)
        except (ValidationError, ValueError, TypeError):
            pass
        else:
            return body
        raise ContractError("메시지 계약이 올바르지 않습니다.")

    @classmethod
    def from_json(cls, body: str) -> "EventEnvelope":
        # 중복 JSON 키를 허용하면 검증기별로 다른 값이 해석될 수 있습니다.
        def unique_object(pairs):
            result = {}
            for key, value in pairs:
                if key in result:
                    raise ValueError("중복 JSON 필드")
                result[key] = value
            return result

        def reject_constant(value):
            raise ValueError("JSON 비유한 수")

        try:
            json.loads(body, object_pairs_hook=unique_object, parse_constant=reject_constant)
            event = cls.model_validate_json(body)
        except (ValidationError, ValueError, TypeError, RecursionError):
            pass
        else:
            return event
        # 원래 ValidationError의 입력·본문이 예외 체인에 남지 않도록 except 밖에서 발생합니다.
        raise ContractError("메시지 계약이 올바르지 않습니다.")
