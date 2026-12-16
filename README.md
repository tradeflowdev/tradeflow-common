# TradeFlow Common

서비스에서 공유하는 Python 메시지 계약과 SQS 통신 어댑터입니다. 서비스별 DB·주문·키 검증·정산 로직은 소유하지 않습니다. TF-11은 라이브러리와 검증을 제공하며 기존 HTTP 잔고 조회나 실제 주문 실행을 변경하지 않습니다.

## 설치와 배포

Python 3.12를 사용합니다. Common 저장소에서 개발 환경을 준비합니다.

```bash
python3.12 -m venv .venv
.venv/bin/python -m pip install -e '.[dev]'
.venv/bin/python -m pytest -q -m 'not localstack'
.venv/bin/python -m build
```

Trading·Asset은 TF-15부터 각 서비스의 `pyproject.toml`에 선언한 공개 GitHub 아카이브의 **전체 커밋 SHA+SHA-256**으로 Common을 설치합니다. 서비스에서 `python -m pip install -e '.[dev]'`를 실행하면 같은 고정 소스가 설치됩니다. CI와 Docker도 같은 의존성 선언을 사용합니다. 서비스 안에 Common 폴더를 COPY하거나 실행 시 다운로드하지 않습니다.

`python -m pip install -e ../tradeflow-common`은 Common 단독 개발·임시 실험에 사용할 수 있지만 서비스의 고정 설치 검증 대상은 아닙니다. 서비스의 `scripts/check-common-install.py`는 버전·설치 출처·해시·실제 import 경로가 고정 설치와 다르면 실패합니다. Common 로컬 복사본을 서비스 설치 경로로 덮어쓴 상태로 배포하지 않습니다.

서비스 이미지의 pip 설치 계층에서 Common을 다운로드·빌드해 site-packages에 설치하고 별도 계층에서 설치 검사를 실행합니다. 실행 컨테이너는 네트워크 없이 Common을 import할 수 있습니다. 실제 업무의 Worker·테이블/마이그레이션 연결은 후속 단계입니다.

## 메시지 봉투

| 필드 | 계약 |
| --- | --- |
| `event_id` | UUID. Outbox에 저장한 동일 이벤트의 재발행에는 같은 ID 사용 |
| `event_type` | 서비스가 허용 목록으로 관리하는 이벤트 종류 |
| `schema_version` | 정수 `1`만 지원. 문자열·bool·다른 버전 거절 |
| `mode` | `paper` 또는 `live`. 큐·클라이언트·본문의 모드 일치 필요 |
| `occurred_at` | 시간대가 있는 발생 시각. UTC로 정규화하며 재발행 때 유지 |
| `payload` | JSON 객체. 회원·주문·체결 등 업무별 스키마는 소비 서비스가 추가 검증 |

추가 봉투 필드·중복 JSON 키·NaN/Infinity·시간대 없는 시각을 거절합니다. 금액·수량은 업무 계약에서 Decimal 문자열로 전달하고 소비 시 검증합니다. Common이 모든 payload의 금액·회원 ID·업무 버전을 검증하는 것은 아닙니다. API Key·JWT·인증 헤더 등 비밀값을 payload에 넣지 않습니다.

```python
from datetime import UTC, datetime
from uuid import uuid4

from tradeflow_common.messaging import EventEnvelope

# 검증용 예입니다. 업무 이벤트는 DB 변경과 함께 ID·본문을 Outbox에 한 번 저장합니다.
event = EventEnvelope(
    event_id=uuid4(), event_type="ContractProbe", schema_version=1,
    mode="live", occurred_at=datetime.now(UTC), payload={"user_id": 1, "amount": "0.00000001"},
)
body = event.to_json()
assert EventEnvelope.from_json(body) == event
```

## 로컬과 운영 설정

큐 이름은 `tradeflow-{mode}-{용도}`이며 FIFO는 `.fifo`로 끝납니다. `mode`는 거래 모드, `environment`는 접속 환경입니다. 운영의 모의 거래도 AWS의 paper 전용 큐를 사용합니다. 소비하는 메시지의 mode를 보고 다른 큐·거래소로 실행 경로를 전환하지 않습니다.

```python
from tradeflow_common.messaging import SqsQueue, SqsSettings

# 호스트에서는 port-forward 주소, Pod에서는 localstack:4566을 사용합니다.
settings = SqsSettings(
    environment="local", mode="live", region="ap-northeast-2",
    endpoint_url="http://127.0.0.1:4566",
    queue_url="http://127.0.0.1:4566/queue/ap-northeast-2/000000000000/tradeflow-live-example.fifo",
)
queue = SqsQueue(settings, event_types={"ContractProbe"})
try:
    # 예제 이름의 큐는 별도로 준비해야 합니다. 이 호출은 큐를 생성하지 않습니다.
    queue.publish(event, group_id="live:account-1", deduplication_id=str(event.event_id))
finally:
    queue.close()
```

로컬은 허용한 LocalStack 호스트·동일 endpoint 포트만 사용하고 AWS 인증을 `test`/`test`로 명시합니다. 실제 AWS 주소를 로컬 환경으로 설정할 수 없습니다. `.env`를 자동으로 읽지 않으며 LocalStack Personal Auth Token도 앱 클라이언트에 공급하지 않습니다. 계정 토큰은 Infra의 `local/.env` → `localstack-auth-secret` → LocalStack 서버에만 전달합니다.

운영 설정은 `environment="production"`, `endpoint_url=None`, 해당 리전의 `https://sqs.{region}.amazonaws.com/{account}/tradeflow-{mode}-{purpose}` URL을 사용합니다. 중국 리전은 `amazonaws.com.cn`을 지원합니다. 운영은 boto3의 기본 인증 체인을 사용하며 EKS에서는 워크로드 IAM을 공급합니다. `AWS_ENDPOINT_URL` 같은 SDK endpoint 설정의 우회는 비활성화합니다. Common은 IAM·큐 정책을 생성하지 않으며 실제 접근 권한은 AWS 배포에서 검증해야 합니다.

## 발행·수신·삭제 경계

- Standard는 FIFO 그룹·중복 제거 ID를 받지 않습니다. FIFO는 두 식별자를 모두 명시해야 하며 그룹에 `live:` 또는 `paper:` 접두사가 필요합니다. 계좌별 그룹 규칙과 발행 순서 보장은 서비스 계약에서 정합니다.
- `publish` 성공은 SQS 접수이며 소비·업무 반영 완료가 아닙니다. Standard 중복·순서 역전, FIFO 중복 제거 시간 밖 재발행과 DB 중복 반영은 서비스의 Inbox·업무 버전 검증이 처리합니다.
- `receive(wait_seconds=..., visibility_seconds=..., max_messages=...)`는 수신한 `Delivery` 목록을 반환합니다. 각 `delivery.event()`가 봉투·허용 이벤트 종류·모드·FIFO 그룹 모드를 검증합니다. 잘못된 본문도 자동 삭제하지 않습니다.
- 업무는 **Inbox 기록과 업무 DB 변경을 같은 트랜잭션으로 커밋한 뒤** `queue.delete(delivery)`로 수신 확인합니다. 커밋 전 실패하면 삭제하지 않고 재전달/DLQ 정책에 맡깁니다. 다른 큐 클라이언트에서 받은 Delivery로 삭제·가시성 변경을 할 수 없습니다.
- `change_visibility(delivery, seconds=...)`는 처리 시간 연장이나 재전달에 사용하며 중복 실행 권한을 보장하지 않습니다. 오래된 ReceiptHandle의 삭제 성공만으로 영구 삭제를 단정하지 않으며 Inbox가 재전달을 처리해야 합니다.
- 배치를 내부에서 병렬 실행하지 않습니다. FIFO 같은 그룹은 호출자가 수신 순서를 유지해 처리해야 합니다.

이 어댑터는 boto3 기반 **동기 Worker용**입니다. FastAPI의 async 요청 경로에서 직접 장시간 polling하지 말고 별도 Worker나 스레드 경계를 사용합니다. 서비스의 long polling·Visibility Timeout·재시도·DLQ·보존 기간은 여기서 임의 확정하지 않습니다. SQS API 범위만 검증하며 SDK 기본 타임아웃·재시도를 사용합니다. Outbox 재시도에도 이벤트 ID와 FIFO 중복 제거 ID를 유지합니다.

통신·권한·프로토콜 실패는 `SqsTransportError`로 전달하며 빈 수신·성공으로 바꾸지 않습니다. `operation`, `kind`, `outcome_unknown`으로 분류하고 원래 SDK 오류 문자열·메시지 본문·ReceiptHandle을 예외/로그에 넣지 않습니다. 발행 결과가 불확실하면 새 업무 주문을 만들어 재실행하지 말고 저장한 이벤트를 기준으로 복구해야 합니다. 라이브러리는 로그를 남기지 않으며, 앱에서도 boto3/botocore DEBUG·HTTP 원문 로깅을 켜지 않습니다.

## 실제 LocalStack 검증

TF-10의 kind LocalStack을 사용합니다. Infra README에 따라 토큰·Secret·이미지·Helm 배포를 준비하고 별도 터미널에서 port-forward합니다.

```bash
kubectl --context kind-tradeflow-local -n tradeflow port-forward service/localstack 4566:4566
```

Common 저장소에서 실행합니다.

```bash
TRADEFLOW_TEST_SQS_ENDPOINT=http://127.0.0.1:4566 .venv/bin/python -m pytest -q -m localstack
```

각 실행이 만드는 고유 이름의 live 검증 큐만 사용·정리합니다. Standard/FIFO 실제 발행·수신·미삭제 재전달·가시성 변경·명시적 삭제·FIFO 중복 제거·모드 오류 후 재전달을 확인합니다. TF-10의 고정 검증 큐·기존 DB·Upbit에는 접근하지 않습니다. PR CI는 개인 토큰·kind 없이 경계 테스트와 wheel/sdist 빌드를 실행합니다.

무료 LocalStack은 재시작 시 메시지가 초기화됩니다. 이미 Outbox에 발행 성공으로 기록한 이벤트는 이 초기화만으로 자동 재발행되지 않습니다. 소비 완료 확인·재조정·명시적 재발행은 후속 설계에서 검증합니다. SNS/Kafka, FIFO 주문용 발행 Worker, 실제 서비스 배포·주문/정산 payload와 IAM 운영 검증은 현재 범위 밖입니다.

## TF-12 Outbox/Inbox 저장 기반

`tradeflow_common.messaging.storage`는 서비스가 소유한 PostgreSQL 테이블에 기록하는 선택 모듈입니다. Common DB·엔진·세션·앱 시작 시 테이블 생성을 만들지 않습니다. `MessagingTables.register(Base.metadata)`로 **각 서비스의 metadata**에 테이블을 한 번 등록하고, 해당 서비스의 Alembic에서 스키마 변경을 관리해야 합니다. 기존 kind 서비스 DB에는 아직 이 테이블이나 마이그레이션을 적용하지 않았습니다.

| 테이블 | 역할 |
| --- | --- |
| `outbox_events` | event_id별 정규화된 본문·모드·본문 해시를 저장 |
| `outbox_deliveries` | 이벤트/대상별 SQS 접수 시각·메시지 ID를 독립 기록 |
| `inbox_events` | consumer/event_id 유일 키·모드·본문 해시로 중복 업무 반영 방지 |

서비스는 READ COMMITTED·AUTOCOMMIT 비활성 연결을 사용합니다. `Connection`을 받는 이유는 별도 DB 세션으로 기록이 분리되지 않게 하기 위해서입니다. Session 기반 서비스도 **업무 변경과 같은 엔진의 `session.connection()`**을 전달합니다. 여러 DB를 한 Session에 묶지 않습니다. 모드와 DB·계정 일치 검증은 각 서비스 설정에 유지합니다.

```python
from tradeflow_common.messaging.storage import MessagingStore, MessagingTables

# 서비스 초기 모델 등록 단계에서 한 번만 실행합니다. Base는 해당 서비스의 기존 기반입니다.
tables = MessagingTables.register(Base.metadata)
store = MessagingStore(tables, mode="live")

# 아래 변수·업무 함수는 서비스에서 제공합니다. Common은 업무 함수·commit을 대신하지 않습니다.
with SessionLocal.begin() as session:
    apply_business_change(session)
    store.append_outbox(session.connection(), event, destinations={"asset-live", "notification"})
```

같은 이벤트 ID·정규화된 본문·대상 집합을 다시 저장하면 `False`를 반환합니다. payload의 객체 키 순서는 무시하지만 값·발생 시각·이벤트 종류·모드가 달라지거나 전달 대상이 바뀌면 `MessagingConflictError`로 거절합니다. 대상 목록은 최초 발행 의도에 속하며 재호출로 추가하거나 발행 상태를 초기화하지 않습니다. 동일 업무에서 서로 다른 event_id를 발급하면 중복 업무인지 알 수 없으므로 업무 키의 유일성은 서비스가 따로 검증해야 합니다.

```python
# Inbox 기록과 업무 반영을 같은 외부 트랜잭션에서 커밋합니다.
with SessionLocal.begin() as session:
    with store.inbox_once(session.connection(), event, consumer="asset-live") as fresh:
        if fresh:
            apply_event_in_business_db(session, event)
            # ORM의 지연 SQL도 savepoint 안에서 검증하도록 명시적으로 flush합니다.
            session.flush()
# 외부 DB commit 성공을 확인한 다음, 이 이벤트를 받은 SQS 클라이언트로 삭제합니다.
queue.delete(delivery)
```

`inbox_once`는 새 이벤트에만 `True`를 반환합니다. 중복이면 업무를 실행하지 않고, 같은 consumer/event_id의 다른 본문·모드는 충돌로 거절합니다. 두 소비자가 경쟁하면 PostgreSQL의 유일성 검사로 선행 트랜잭션의 결과를 기다립니다. 먼저 성공하면 후행 처리는 `False`, 먼저 롤백하면 후행 처리가 새 업무를 수행할 수 있습니다.

savepoint는 Inbox와 블록 안의 SQL이 부분 반영되지 않게 하지만 외부 업무 트랜잭션을 커밋하지 않습니다. **블록 내부에서 commit/rollback하거나 외부 API를 호출하지 않습니다.** ORM 사용자는 블록을 벗어나기 전에 `flush()`하고 실패 시 해당 Session의 트랜잭션을 롤백해야 합니다. Common이 ORM의 모든 지연 변경·다른 세션·다른 DB까지 원자적으로 묶어주는 것은 아닙니다. 별도 SQL 연결을 열어 업무를 반영해서도 안 됩니다.

발행기는 `load_outbox`로 저장한 ID·시각·본문을 읽어 SQS에 보내고, 접수 성공 후 `mark_published(..., destination=..., sqs_message_id=...)`로 **대상 하나**만 기록합니다. 이미 기록됐으면 최초 메시지 ID를 보존하고 `False`를 반환합니다. 이 함수는 발행 권한 획득·임대·중복 발행 차단이 아니며 여러 발행기가 동시에 SQS에 보내는 것을 막지 않습니다. Standard 발행 Worker는 아래 TF-13 절을 참고합니다. FIFO 발행 순서·lease·계좌별 선행 메시지의 불확실한 결과 처리는 후속 주문 경로에서 함께 설계합니다. `published_at`은 소비/정산 완료가 아닙니다.

Common의 DB 오류는 SQL·본문·원래 DB 예외 체인을 포함하지 않는 `MessagingStorageError`입니다. 교착·직렬화 실패의 `retryable_transaction=True`도 전체 업무 트랜잭션 재시도 검토 신호이며 자동 재시도하지 않습니다. 서비스의 엔진도 `hide_parameters=True`를 사용하고 SQL DEBUG·예외 인자 로깅을 끕니다. 기록 정리·보존 기간·발행 완료 상태의 재조정 API는 아직 구현하지 않았으며 사용 중인 이벤트를 임의 삭제하지 않습니다.

### 실제 PostgreSQL 검증

테스트는 명시적으로 활성화한 로컬 PostgreSQL에서 테스트마다 `tf12_test_<uuid>` 스키마를 만들고 그 스키마만 정리합니다. 기존 public 테이블·서비스 데이터·PVC를 수정하지 않습니다. 허용 DB 이름은 로컬 관리 DB `postgres` 또는 일회용 Runner의 `tradeflow_common_test`이며, 호스트는 localhost/127.0.0.1입니다. 개인 DB 접속 URL을 Git·채팅·명령 인자에 넣지 말고 별도 테스트 환경변수로 공급합니다.

```bash
# TRADEFLOW_COMMON_TEST_DATABASE_URL은 비밀값을 출력하지 않는 로컬 설정 경로로 먼저 공급합니다.
TRADEFLOW_COMMON_TEST_POSTGRES=1 .venv/bin/python -m pytest -q -m postgres
```

검증 범위는 업무/Outbox 원자적 롤백·커밋, 대상별 완료, 재호출 상태 보존, 본문/모드/대상 충돌, Inbox 외부·블록 롤백, ACK 유실 후 중복 소비, 실제 동시 중복 소비·경쟁 후 롤백 복구, 숨은 commit 방지입니다. 테스트의 statement/lock timeout은 검증이 무한 대기하지 않기 위한 값이며 운영 재시도 정책이 아닙니다. PR CI는 매번 별도 PostgreSQL 16을 만들어 이 검증을 실행합니다. 이것은 서비스 런타임의 공통 DB를 추가하는 구성이 아닙니다.


## TF-13 Standard Outbox 발행 Worker

`tradeflow_common.messaging.publisher.OutboxPublisher`가 TF-11의 SQS 어댑터와 TF-12의 저장 기반을 연결합니다. 앱이 제공한 엔진·저장소·대상별 큐를 사용하며 새 테이블·컬럼·임대/보존 설정을 추가하지 않습니다. 기존 서비스 배포·DB 마이그레이션은 아직 적용하지 않았습니다.

```python
from tradeflow_common.messaging.publisher import OutboxPublisher

# engine/store/queue는 해당 서비스가 구성합니다. 모드와 DB 연결 책임도 서비스에 있습니다.
publisher = OutboxPublisher(engine, store, routes={"asset-live": asset_queue, "notification": notification_queue})
result = publisher.run_once("asset-live")
# result가 Published면 DB commit까지 성공했고, None이면 현재 Worker가 가져올 대상이 없습니다.
```

각 `run_once`는 대상의 미발행 행 하나를 `FOR UPDATE OF outbox_deliveries SKIP LOCKED`로 가져옵니다. 저장된 원래 이벤트를 읽어 SQS에 보내고 해당 대상만 발행 완료로 기록한 뒤 커밋합니다. 잠금은 **SQS 요청이 끝날 때까지 유지**됩니다. 다른 Worker는 잠긴 행을 건너뛰어 다른 이벤트/대상을 처리하며, 미커밋 Outbox는 읽지 않습니다. `None`은 지정 대상에 지금 가져올 행이 없다는 의미이고 다른 대상까지 모두 완료됐다는 뜻은 아닙니다.

이 Worker는 **Standard 큐 전용**입니다. FIFO 큐·저장소와 다른 거래 모드·로컬/운영 큐 혼합·독립 전달 대상에 같은 큐 URL을 넣으면 시작 전에 거절합니다. SQL 정렬은 조회 우선순위일 뿐 업무 순서 보장이 아닙니다. 계좌별 순서·불확실한 선행 발행 처리 규칙 없이 FIFO 주문 경로에 재사용하면 안 됩니다.

### 재시도와 종료

`publisher.run(stop_event, idle_seconds=..., retry_seconds=..., on_failure=...)`로 대상별 polling을 반복할 수 있습니다. 유휴·실패 간격은 양수로 **호출자가 명시**해야 하며 운영 기본값은 없습니다. 한 대상의 일시 장애 대기 중에도 준비된 다른 대상을 순환 처리합니다. 실패 콜백은 필수이며 `PublisherFailure(destination, kind, outcome_unknown)`만 전달하고 본문·큐 URL·SDK 원문은 포함하지 않습니다. 콜백의 오류는 숨기지 않습니다.

- 일시적/불확실한 SQS 전송·DB 실패는 같은 Outbox를 다시 조회해 재시도합니다.
- 명확한 인증 누락·권한 거절·SDK 요청 인자 오류는 네트워크 장애로 무한 재시도하지 않고 예외를 전달합니다. 이 경우 실행 중인 run 호출이 종료되므로 상위 프로세스에서 설정 수정·알림·재시작을 처리해야 합니다. 전략 상태나 이미 발행된 대상 상태를 취소하지는 않습니다.
- `stop_event.set()`은 대기에서 깨어나 새 시도를 중단합니다. 이미 진행 중인 동기 DB/SQS 요청을 강제 취소하지는 않습니다. SDK 타임아웃·재시도·DB의 idle-in-transaction 타임아웃·종료 유예 시간·Worker 수와 DB 풀 크기는 서비스 배포에서 함께 검토해야 합니다.
- 재시도 대기 시각은 프로세스 메모리입니다. 재시작 시 대기 시간이 초기화될 수 있지만 이벤트/대상 발행 상태는 DB에 남습니다. 별도 보존·정리·재시도 한도 정책은 AWS 서비스 설정을 확정하는 단계에 정합니다.

### 중복과 장애 경계

SQS 접수 후 DB 기록/commit 전에 장애가 나면 미발행 상태가 유지돼 **같은 이벤트 ID·시각·본문으로 재발행**할 수 있습니다. DB commit 응답이 유실되면 재조회 결과가 발행 완료일 수도 있습니다. Standard 메시지 중복은 허용되며 소비자의 Inbox와 업무 중복 키가 반영을 보호해야 합니다. 발행 성공을 소비/정산 완료로 해석하지 않습니다.

행 잠금은 DB 연결이 유지되는 동안의 분담입니다. 연결이 끊겨 잠금이 해제된 뒤 기존 SQS 요청이 늦게 성공할 수도 있습니다. SQS 요청을 fencing하거나 exactly-once·외부 주문 실행 권한을 보장하지 않습니다. 특히 이것을 FIFO 계좌별 순서 보장으로 설명해서는 안 됩니다. 무료 LocalStack 초기화로 이미 접수된 메시지가 사라지는 경우도 자동 재발행하지 않습니다.

### 실제 검증

기존 PostgreSQL 테스트 설정으로 `tests/test_publisher_postgres.py`를 실행합니다. 실제 행 잠금/건너뛰기·대상별 독립 상태·전송 실패 rollback·SQS 접수 후 DB commit 실패 시 동일 이벤트 재발행을 확인합니다. SQS 오류는 이 테스트에서 주입하고 실제 API 요청은 하지 않습니다.

전체 경로는 **PostgreSQL과 LocalStack 둘 다 명시**하고 다음을 실행합니다. 두 서비스의 port-forward와 비밀값을 출력하지 않는 테스트 DB 환경변수 공급이 먼저 필요합니다.

```bash
TRADEFLOW_COMMON_TEST_POSTGRES=1 TRADEFLOW_TEST_SQS_ENDPOINT=http://127.0.0.1:4566 \
  .venv/bin/python -m pytest -q tests/test_publisher_localstack.py
```

임시 Standard 큐에 실제 발행한 뒤 DB 기록 실패를 주입하고 다시 발행합니다. 두 메시지를 Inbox로 처리해 업무 반영이 한 번인 것을 확인하며 테스트 큐/스키마만 정리합니다. PR CI는 토큰 없이 일회용 PostgreSQL에서 Worker 경쟁·장애 테스트까지 실행하고, 실제 LocalStack 연결 테스트는 로컬에서 선택 실행합니다.


## TF-14 Standard Inbox 소비 Worker

`tradeflow_common.messaging.consumer.InboxConsumer`가 수신→계약 검증→Inbox/업무 DB commit→SQS 삭제 요청의 순서를 관리합니다. 서비스의 엔진·store·Standard 큐·소비자 식별자·이벤트별 handler를 주입합니다. 엔진·세션·handler 업무 스키마를 새로 만들지 않고 기존 서비스에 자동 배포하지도 않습니다.

```python
from tradeflow_common.messaging.consumer import InboxConsumer

# apply_event는 해당 서비스가 구현한 함수입니다. 인자는 (Connection, EventEnvelope)입니다.
consumer = InboxConsumer(
    engine, store, asset_queue, consumer="asset-live",
    handlers={"ContractProbe": apply_event},
)
result = consumer.run_once(wait_seconds=poll_seconds, visibility_seconds=visibility_seconds)
```

큐의 허용 이벤트 목록과 handler 목록은 정확히 일치해야 합니다. 다른 모드·FIFO 큐는 시작 전에 거절합니다. handler는 동기 함수로서 업무 payload를 추가 검증하고 전달받은 **같은 Connection**에서 DB 변경을 끝낸 뒤 `None`을 반환합니다. async/generator 함수와 비동기 callable 객체는 시작 전에 거절하며, 동기 wrapper가 지연 실행 객체나 다른 결과를 반환해도 commit/ACK 전에 실패시킵니다. 자체 commit/rollback·다른 DB 세션·Upbit/Telegram 등 외부 API 호출은 하지 않습니다. 외부 실행이 필요하면 해당 DB에 후속 작업/Outbox 의도를 기록하고 별도 실행 경로로 분리해야 합니다. 이 모듈은 handler를 샌드박싱하거나 외부 주문 실행을 허가하는 기능이 아닙니다.

### 처리와 재전달

- 한 번에 메시지 1개를 수신하고 봉투·이벤트 종류·모드를 확인합니다. 배치 내부 병렬 실행은 하지 않습니다.
- 새로운 이벤트면 Inbox 기록과 handler의 업무 SQL을 같은 트랜잭션에서 commit합니다. 동일 이벤트의 재전달이면 handler를 반복하지 않고 기존 기록의 본문 해시·모드를 확인합니다.
- DB commit이 확인된 뒤에만 `queue.delete`를 호출합니다. 반환값 `Consumed`는 event_id·message_id·duplicate를 담으며 `None`은 빈 수신입니다.
- 계약/본문 충돌·handler 실패·DB 실패에서는 SQS 삭제를 요청하지 않습니다. 잘못된 메시지를 자동 성공 처리하거나 자체 DLQ 큐로 다시 보내지 않으며 재전달·DLQ 이동은 SQS 정책을 따릅니다.
- commit 후 삭제 실패로 재전달되면 Inbox가 업무 중복을 막습니다. DB commit 응답이 유실되면 DB에 반영됐을 수도 있으므로 삭제하지 않고 재전달에서 Inbox를 대조합니다.
- 삭제 요청 성공도 Standard의 영구적인 재전달 불가능 보장은 아닙니다. 오래된 ReceiptHandle의 삭제 결과·Standard 재전달을 항상 고려합니다.

`ConsumptionError.notice`에는 stage·kind·db_commit_confirmed·outcome_unknown만 담고 본문·ReceiptHandle·원래 handler/DB/SDK 예외를 넣지 않습니다. **db_commit_confirmed=False는 rollback 확정이 아닙니다.** outcome_unknown=True인 commit 실패는 DB 반영 여부가 불확실한 상태입니다. `continue_polling`은 이 오류 후 다른 메시지를 계속 받을 수 있는지 나타내며 같은 업무를 무조건 재실행하라는 뜻이 아닙니다.

### 반복 실행과 운영 설정

`consumer.run(stop_event, wait_seconds=..., visibility_seconds=..., idle_seconds=..., retry_seconds=..., on_failure=...)`로 실행합니다. polling/visibility/유휴·실패 간격과 오류 관찰 콜백은 호출자가 명시해야 합니다. visibility는 양수이며 운영 기본값을 정하지 않았습니다. 실패 후에는 동기 callback에 안전한 분류를 전달하고 지정 간격을 기다립니다. 오류 callback도 실행을 끝낸 뒤 `None`을 반환해야 합니다. 인증·명확한 SDK 요청 거절·잘못된 DB 실행 설정은 계속 polling하지 않고 예외를 전달합니다. callback 오류도 숨기지 않습니다.

종료 신호는 대기를 깨우고 새 수신을 중단합니다. 진행 중인 동기 receive·handler·DB commit·삭제 요청을 강제 중단하지 않으며, 이미 받은 한 메시지는 정상 종료를 시도합니다. 급작스러운 프로세스 종료는 DB rollback/메시지 재전달과 Inbox로 복구해야 합니다.

visibility 자동 연장·처리 시간 제한·실패 횟수·DLQ 보존/재시도·DB 기록 보존은 아직 확정하지 않았습니다. 오래 처리되어 visibility가 만료되면 다른 Worker가 같은 메시지를 받을 수 있으므로 Inbox와 업무 키가 필요합니다. Standard의 순서 역전은 서비스의 업무 상태/버전 검증이 별도로 처리합니다. FIFO 계좌별 순서·외부 주문 실행 권한은 이 Worker의 보장이 아닙니다. 운영 수치는 AWS 서비스 설정을 확정하는 단계에서 함께 검토합니다.

### 검증

PostgreSQL 테스트는 commit이 다른 연결에 보인 다음에만 삭제하는지, handler/commit 실패 시 미삭제·rollback, 삭제 실패 후 중복 소비, 실제 commit 후 응답 유실, 같은 ID의 다른 본문·동시 소비·프로세스 종료를 검증합니다. 기존 일회용 PostgreSQL PR CI가 이 테스트도 실행합니다.

전체 로컬 경로는 기존 테스트 DB 환경변수·PostgreSQL/LocalStack port-forward를 준비한 뒤 실행합니다.

```bash
TRADEFLOW_COMMON_TEST_POSTGRES=1 TRADEFLOW_TEST_SQS_ENDPOINT=http://127.0.0.1:4566 \
  .venv/bin/python -m pytest -q tests/test_consumer_localstack.py
```

OutboxPublisher→실제 Standard SQS→InboxConsumer→업무 commit→삭제 실패→재전달 후 업무1회 반영을 확인합니다. 잘못된 모드 메시지가 DB에 반영/삭제되지 않고 실제 DLQ로 이동하는 경로도 검증합니다. 이 검증의 수신/가시성/최대 수신 횟수는 임시 테스트 큐 전용이며 운영 정책이 아닙니다. 새 운영 DB 테이블/컬럼은 추가하지 않고 테스트 큐·스키마만 정리합니다.


## TF-15 버전 이력과 서비스 설치 고정

패키지 버전은 기능 단위 이름이고 Git 커밋은 실제 소스의 식별자입니다. 같은 버전의 개발 문서 수정이 이어질 수 있으므로 서비스는 버전 숫자만 믿지 않고 승인한 전체 커밋까지 고정합니다. 현재 별도 태그·GitHub Release·PyPI/CodeArtifact 저장소는 만들지 않았으며 이전 코드는 아래 커밋과 Git 이력으로 식별합니다.

| 버전 | 검증된 main 커밋 | 기능 |
| --- | --- | --- |
| 0.1.0 | `570ece917c282fc8799e6ca9173d0271a48089ed` | 봉투 계약·SQS 어댑터 |
| 0.2.0 | `119eab878cd335bb1c708c1c13819f33c873900e` | Outbox/Inbox 저장 |
| 0.3.0 | `e4f6f2b3dde71c52860ffdd78b80df0f638467fa` | Standard 발행 Worker |
| 0.4.0 | `066eaccaa20add42de6c613b8f4a13430db96695` | Standard 소비 Worker |

현재 Trading·Asset이 사용하는 고정은 다음과 같습니다.

- 버전: `0.4.0`
- 소스: `https://github.com/tradeflowdev/tradeflow-common/archive/066eaccaa20add42de6c613b8f4a13430db96695.zip`
- 아카이브 SHA-256: `0eefa2f1f1c7781447e003a1498ad417421fa949ba009efd530ef8aff8f75199`

### 업데이트·롤백 절차

1. Common 기능 PR에서 필요에 맞게 버전을 변경하고 CI/검증 후 Merge합니다.
2. 승인된 전체 커밋의 소스 아카이브를 받아 SHA-256을 확인합니다. Git 태그를 나중에 도입하더라도 태그는 같은 검증 커밋을 가리키는 별칭으로만 사용하고 서비스 설치는 커밋으로 고정합니다.
3. 대상 서비스 PR에서 `pyproject.toml`의 URL·해시와 `scripts/check-common-install.py`의 기대 버전을 함께 변경합니다. 서비스별로 업데이트 시점을 선택합니다.
4. 로컬 설치·출처 검사·서비스 테스트·이미지 빌드를 통과한 뒤 Merge·배포합니다. 이전 버전으로 돌아갈 때도 이전 커밋·당시 해시·기대 버전을 사용한 PR로 되돌립니다.

아카이브 해시 불일치는 자동으로 새 해시를 받아 통과시키지 않습니다. 소스와 다운로드 결과를 확인한 뒤 변경을 검토합니다. GitHub 저장소 가용성/공개 범위는 빌드에 필요하며, 컨테이너 실행에는 필요하지 않습니다. 저장소를 비공개로 바꾸거나 운영 패키지 저장소가 필요해지면 인증·배포 경로를 별도로 결정합니다. 새 PAT·GitHub App·AWS 권한을 만들지 않았습니다.

현재 고정 방식은 Common 소스의 동일성을 확인합니다. 모든 간접 의존성이나 베이스 이미지를 완전히 잠그는 구성은 아니며, DB 변경을 동반한 버전의 롤백은 패키지만 되돌려 해결된다고 가정하지 않습니다.
