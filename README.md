> 이 애플리케이션 레포지토리는 AI 코드 에이전트가 구현했습니다.

# svc-batch

MSA 의 비동기 백본 — 일정 이벤트 consume / 리마인더 판정 / 통계 집계.
Java 21 / Spring Boot / Gradle. k8s 매니페스트는 [k8s-gitops](https://github.com/GGingGGang/k8s-gitops) 레포의 `manifests/batch/` 소유 (본 레포는 코드 + Dockerfile + Jenkinsfile).
NATS consumer(reconcile + stats 증분) + 리마인더 스캔 잡(ShedLock, dry run) + tombstone purge 잡(ShedLock) + OTel 최소까지 구현 완료 — testcontainers(공식 nats 이미지 / MySQL / Redis)로 중복·역순·삭제·스캔 락·purge 락 시나리오 검증.

## Planned 2026.12.18.2

일시적 DB 장애 중 일정 메시지를 30초 뒤 다시 처리합니다. 발송 중 취소·삭제와 늦은 결과가 겹치면 같은 발송의 건너뜀 통계는 한 번만 증가합니다.

## Planned 2026.12.18.1

- notify가 계정·일정별 최근 알림을 최신순으로 이어서 조회할 수 있다. 같은 시각의 항목은 발송 ID로 구분한다. 이전 요청 형식도 지원한다.
- Java 21에서 Spring Boot 4.0.11, Spring Framework 7.0.12, Jackson 3으로 갱신했다. 실행 이미지는 [Microsoft OpenJDK 21 distroless](https://learn.microsoft.com/en-us/java/openjdk/containers)이고 UID·GID는 65532다. 갱신 시 ARM64가 포함된 이미지 인덱스 다이제스트와 Trivy 검사 결과를 함께 확인한다.
- Docker 빌드와 GitHub Actions는 Gradle 8.14.9를 사용한다. 기존 Jenkins의 Gradle 8.12에서는 같은 의존성 버전으로 `test`를 실행할 수 있다. `bootJar` 빌드에는 8.14 이상이 필요하다.

## 내부 리마인더 조회

notify는 서비스 Bearer 토큰으로 `GET /internal/users/{userId}/reminders`를 호출한다.
`from`과 `to`는 필수 시각이며 최대 간격은 30일이다. `limit`은 1~100이며 기본값은 100이다.
`view`를 생략하면 양 끝을 포함한 이력을 예정 시각과 발송 ID 내림차순으로 조회한다.

- `schedule_id` 생략 시 기존 `{"reminders":[...]}` 응답을 유지한다.
- `schedule_id`를 지정하면 사용자와 일정이 모두 일치하는 행에만 정렬과 개수 제한을 적용한다.
  결과가 비어도 최상위에 소문자 `schedule_id`를 함께 반환한다. 타인 일정과 없는 일정 모두 빈 배열이다.
- 사용자와 일정 ID는 하이픈 포함 UUID이며 대소문자를 구분하지 않는다. 비어 있거나 중복된 일정 ID, 축약 UUID는 400이다.
  서비스 인증 실패는 401, 서버 토큰 미설정은 503이다.

### 최근 알림 기록 이어보기

`view=recent`는 기존 이력과 같은 상태와 사유 코드를 반환한다. 조회 범위는 `from ≤ 예정 시각 < to`이며
두 시각은 `Z`로 끝나는 UTC 형식이어야 한다. 기간은 0보다 길고 최대 30일이다.
사용자와 선택한 `schedule_id`로 범위를 제한한 다음 예정 시각과 발송 ID 내림차순으로 정렬한다.

```http
GET /internal/users/25f9b7d0-f0ee-48f3-a839-a33547630e31/reminders?view=recent&from=2026-05-01T00:00:00Z&to=2026-05-02T00:00:00Z&limit=20
```

응답에는 `view` 값 `recent`, 소문자 `user_id`, `has_more`, `reminders`가 있다.
일정 필터를 지정하면 최상위에 소문자 `schedule_id`도 포함한다. `limit`은 1~100이며 기본값은 100이다.
최대 한 건을 더 조회해 다음 행이 있을 때만 `has_more`를 참으로 설정한다.

`has_more`가 참이면 같은 기간과 필터로 마지막 행의 `scheduled_at`과 `dispatch_id`를 각각
`before_at`과 `before_dispatch_id`로 보낸다. 예를 들어 위 요청에
`&before_at=2026-05-01T10:00:00.123Z&before_dispatch_id=f012abcd-4040-7a11-8d45-678901abcdef`를 추가한다.
이어보기 응답에만 두 요청 값을 최상위에 돌려준다. 이전 행이 삭제돼도 해당 시각보다 이르거나
같은 시각에 발송 ID가 더 작은 기록부터 이어진다.

`before_at`은 조회 구간 안의 UTC 시각으로 소수점 이하 최대 3자리까지 허용한다.
이어보기 키 일부 누락, 빈 값, 중복, 알 수 없는 키나 `after_*` 혼용은 400이다.
`before_*`는 `view=recent`에서만 사용한다.

### 예정 알림 조회

`view=upcoming`은 notify가 지정한 `from ≤ 예정 시각 < to` 구간을 조회한다. 두 시각은 서로 달라야 한다.
서버의 현재 시각으로 범위를 변경하지 않는다. `from`, `to`, `limit`, `schedule_id`, `view`, `after_at`, `after_dispatch_id` 외의 키나
빈 값, 중복 값, 지원하지 않는 `view` 값은 400이다. 일정 필터와 서비스 인증은 이력 조회와 같다.

활성 계정의 미삭제 일정과 소유자 및 revision이 일치하는 최초 발송 전 `pending`만 조회한다.
양쪽 모두 revision이 없는 기존 이벤트도 허용한다. 취소·미정·삭제·재시도·처리 중인 항목은 제외한다.
가장 최근에 수신한 이벤트 기준이므로 새 이벤트 도착 전까지 변경 사항이 보이지 않을 수 있다.
발송이나 상태 변경은 수행하지 않는다.

응답에는 `view` 값 `upcoming`, 소문자 `user_id`, 불리언 `has_more`, 기존 이력 필드를 담은 `reminders`가 있다.
`schedule_id`는 필터를 지정했을 때에만 응답 최상위에도 포함한다. 행은 예정 시각과 발송 ID 오름차순이다.
조회 조건을 모두 적용한 뒤 최대 `limit + 1`건을 읽어 `limit`건까지 반환하며 초과분이 있을 때만 `has_more`가 참이다.

다음 페이지가 있으면 기존 기간과 일정 필터를 유지하고 직전 페이지 마지막 행의 `scheduled_at`과
`dispatch_id`를 각각 `after_at`과 `after_dispatch_id`로 전달한다. 예를 들어 마지막 행이 정각이라면
`after_at=2026-05-01T00:00:00Z&after_dispatch_id=f012abcd-4040-7a11-8d45-678901abcdef`를 추가한다.
시각은 조회 구간 안에 있는 UTC ISO 8601 형식(`Z`로 끝나며 소수점 이하 최대 3자리)이어야 한다.
두 키는 예정 조회에서만 한 쌍으로 허용한다. 일부 누락, 중복, 빈 값, 잘못된 시각 또는 UUID는 400이다.

이어보기 응답에만 요청한 위치를 최상위 `after_at`과 소문자 `after_dispatch_id`로 돌려준다.
요청 시점에 유효한 알림 중 해당 시각보다 늦거나 같은 시각에 발송 ID가 더 큰 행부터 조회한다.
직전 행이 삭제되거나 발송돼도 이어갈 수 있다. 페이지 간 일정 변경으로 조회 결과는 달라질 수 있다.

### 방해 금지 변경 영향 미리보기용 Telegram 집계

notify는 기존 내부 서비스 Bearer 토큰으로 다음과 같이 호출한다.

```http
GET /internal/users/25f9b7d0-f0ee-48f3-a839-a33547630e31/reminders/telegram-times?from=2026-05-01T00:00:00Z&to=2026-05-02T00:00:00Z
```

```json
{
  "view": "telegram_times",
  "user_id": "25f9b7d0-f0ee-48f3-a839-a33547630e31",
  "from": "2026-05-01T00:00:00Z",
  "to": "2026-05-02T00:00:00Z",
  "times": [
    {"scheduled_at": "2026-05-01T00:00:00Z", "count": 2},
    {"scheduled_at": "2026-05-01T00:00:00.001Z", "count": 1}
  ]
}
```

`from`과 `to`는 각각 한 번씩만 지정한다. 두 값은 `Z`로 끝나는 UTC 시각이고 구간은 시작을 포함하고
끝을 제외한다. 기간은 0보다 길고 최대 30일이다. 누락·빈 값·중복·범위 오류·추가 쿼리 키는 400이다.

예정 조회와 같은 사용자·활성 상태·revision·시도 조건을 적용한 뒤 Telegram 알림만 정확한 예정 시각별로
집계한다. 결과는 오름차순이며 해당 항목이 없으면 `times`는 빈 배열이다. 서로 다른 예정 시각이
5,000개를 초과하면 일부 결과를 반환하지 않고 422로 응답한다. 같은 시각의 알림 건수에는 이 제한이 적용되지 않는다.
제목·일정 ID·발송 ID·채널 주소는 응답에 포함하지 않는다. 이 조회는 방해 금지 설정이나 발송 상태를 바꾸지 않는다.

## NATS Consumer

`spring-kafka` 급 Spring 통합이 없어 `io.nats:jnats` 를 직접 사용(consumer 루프·재시도·DLQ 라우팅 자작) — 인프라 결정은 `Private-docs/decision/2026-07-10.md`.

- durable pull consumer: `batch-reminders`(stream `APP_SCHEDULES`), manual ack — DB 트랜잭션 커밋 후에만 `msg.ack()`.
- subject: `app.schedules.created.v1` / `app.schedules.updated.v1`(단일 upsert 핸들러) / `app.schedules.deleted.v1`.
- 연결: `NATS_URL` 이 닿지 않아도 앱은 정상 기동(`Nats.connectAsynchronously` 로 접속을 백그라운드 스레드에 위임) — 연결 성공(CONNECTED/RECONNECTED) 시점에 stream/durable consumer 를 기동.
- reconcile 알고리즘(중복/역순 방어, tombstone terminal, stats 증분)은 `PLAN.md` §4 참조.
- 일시적인 DB 연결·트랜잭션 시작·잠금 장애에는 ACK 없이 30초 지연 NAK를 요청한다. `batch-reminders`는 `MaxDeliver=-1`로 스트림에 원본이 남아 있는 동안 재전달 횟수를 제한하지 않는다. `schedule_events_db_retries_total`로 재시도를 집계한다.
- 역직렬화 실패는 즉시, 나머지 처리 실패는 총 3회 시도 후 `app.schedules.dlq.<event>`(stream `APP_SCHEDULES_DLQ`, batch 소유)로 원본 그대로 전달
  (header `x-original-subject` / `x-failure-reason` / `x-failure-ts`) 하고 서버 확인 후 ack. DLQ 발행 실패 시 원본을 ack하지 않아 30초 뒤 재전달받는다. 헤더 값은 개행/제어문자를 제거한다.
- 실제 알림 발송은 비활성이다. 실클러스터의 core→NATS→batch 연결은 별도 확인이 필요하다.

### Telegram 일정 이벤트

Flyway `V7__telegram_reminder_channel.sql`은 `reminder_dispatch`와 `reminder_attempt`의 채널 ENUM 끝에
`telegram`을 추가한다. 기존 `push`, `email`의 순서와 dispatch 기본값 `push`를 유지한다.
새 consumer 기동 전에 두 테이블 모두 V7 적용을 확인한다. 기존 DLQ 이벤트는 이 변경으로 자동 재처리되지 않는다.

core의 `channel=telegram` 스냅샷은 같은 채널로 예정 목록에 표시되며 스캔 시 해당 채널과
`schedule_revision`을 시도 payload에 저장한다. 내부 유효성 응답에는 해당 채널과 현재 `revision`을 제공한다.
실제 발송에는 notify의 별도 설정과 사용자 동의가 필요하다.

## 리마인더 스캔 잡

발송 중 취소·삭제와 발송 결과가 겹쳐도 `reminders_skipped`는 같은 발송을 최초로 `skipped`로 전환한 트랜잭션에서만 증가한다. 뒤늦은 `cancelled`·`skipped` 결과는 시도 이력에 기록한다.

- `ReminderScanJob` — `@Scheduled`(기본 60초 주기, `REMINDER_SCAN_INTERVAL_MS`) + ShedLock(`@SchedulerLock("batch:lock:reminder-scan")`, Redis DB2, `SchedulingConfig`) 로 replica 간 중복 실행을 막는다.
- 1 트랜잭션에서 `SELECT ... WHERE status='pending' AND remind_at <= UTC_TIMESTAMP(3) ORDER BY remind_at LIMIT 100 FOR UPDATE SKIP LOCKED` 로 최대 100건을 잠근다.
- 발송 비활성 데모에서는 도래한 작업을 `skipped`로 마감하고 `reminders_skipped`만 증분한다. `sent_at`과 `reminders_sent`는 실제 발송 성공 전까지 변경하지 않는다.

## 삭제 tombstone

- Core outbox는 발행 실패 이벤트를 기한 없이 재시도한다. 늦은 생성·수정 이벤트나 DLQ 재처리가 삭제 일정을 되살리지 않도록 `is_deleted=1` 행을 자동 삭제하지 않는다.
- Tombstone은 일정마다 한 행씩 계속 쌓인다. 보존 기간을 정하려면 Core outbox·DLQ의 최대 재처리 기간을 먼저 계약해야 한다.

## Observability

- `/metrics` 는 앱 단일 포트(actuator `management.endpoints.web.path-mapping.prometheus=metrics`) — 별도 포트 없음.
- 이벤트 처리 오류는 Core의 `x-request-id`(UUID)를 `error_id` 로그와 DLQ `x-error-id` 헤더에 이어 담는다. 유효한 요청 ID가 없으면 `traceparent`의 trace ID 또는 임의 ID를 사용한다.
- RED: `/healthz`·`/readyz` 는 actuator 자동계측(`http_server_requests_seconds_*`)으로 커버.
- 도메인 카운터: `reminders_scanned_total` / `reminders_skipped_total`, `reminder_scan_duration_seconds`(Timer), `reminder_scan_runs_total{result}`, `schedule_events_consumed_total{subject}` / `schedule_events_dlq_total{subject}` / `schedule_events_dlq_failures_total{subject}` / `schedule_events_dlq_last_failure_epoch_seconds`, `tombstone_purge_runs_total` / `tombstone_purged_total`.

## Ports

| Port | Purpose |
|------|---------|
| `8080` | probe + `/metrics` (외부 HTTP 노출 없음) |

## API

| Method | Path | Description |
|--------|------|-------------|
| GET | `/healthz` | Liveness probe → `{"status":"ok"}` |
| GET | `/readyz` | Readiness probe → `{"status":"ready"}` |
| GET | `/metrics` | Prometheus 스크랩 엔드포인트 |

## Environment Variables

```bash
HTTP_PORT=8080                              # listen port (기본 8080)
JAVA_TOOL_OPTIONS=-XX:MaxRAMPercentage=75.0 # 컨테이너 힙 비율 (deployment 에서 주입)
APP_VERSION=<GIT_SHA>                       # Dockerfile 이 주입 (기본 dev)

DB_HOST=              # required
DB_PORT=3306          # 기본 3306
DB_USER=              # required
DB_PASSWORD=          # required, no default — never commit
DB_NAME=batch         # default batch

REDIS_ADDR=           # required, host:port
REDIS_DB=2            # default 2 (ShedLock)

NATS_URL=             # default nats://localhost:4222 (local dev) — 운영은 항상 명시 주입

REMINDER_SCAN_INTERVAL_MS=   # default 60000 — 리마인더 스캔 잡 주기(ms)
TOMBSTONE_PURGE_INTERVAL_MS= # default 604800000(7d) — tombstone purge 잡 주기(ms)
```

## Database

Flyway (`src/main/resources/db/migration/`) 가 기동 시 자동으로 적용됨.
- `V1__init.sql` — schema `batch` (`reminder_dispatch`, `schedule_event_state`, `daily_schedule_stats`).
- `V2__batch_meta_schema.sql` — schema `batch_meta` (Spring Batch 메타 테이블, spring-batch-core 5.2.1 `schema-mysql.sql` 원본에 스키마 한정자만 추가).
- `V3`~`V6`은 이벤트 버전, 생성 집계, 발송 내역과 계정 삭제 처리를 추가한다. `V7`은 Telegram 발송 채널을 추가한다.
- `V8`은 `batch_meta.BATCH_JOB_INSTANCE_SEQ` 뷰를 만든다. Spring Batch 6과 5가 모두 `BATCH_JOB_SEQ`의 같은 카운터를 사용하므로 전환 중에도 번호가 분리되지 않는다. 마이그레이션 계정에는 `batch_meta` 스키마의 `CREATE VIEW`와 원본 테이블 접근 권한이 필요하다. 뷰는 호출자 권한으로 동작한다.

JDBC 시각 변환과 MySQL 세션의 기본 시각을 모두 UTC로 맞춘다. 기존 행은 변경하지 않는다.

실제 datasource 는 여전히 `batch` 하나 — 같은 커넥션/유저(`app_batch`, `batch`/`batch_meta` 양쪽 GRANT 보유)로 cross-schema DDL/DML 을 태운다. `spring.batch.jdbc.table-prefix=batch_meta.BATCH_` 로 런타임 JobRepository 쿼리는 `batch_meta` 를 정상적으로 찾아가지만, Boot 의 `spring.batch.jdbc.initialize-schema` 자동 초기화는 DDL 단계에서 prefix 의 스키마 한정자를 반영하지 못하고 `BATCH_*` 테이블을 `batch` 스키마에 그대로 만들어버리는 문제가 있어(testcontainers 통합 테스트로 재현 확인) `initialize-schema: never` 로 끄고 `V2__batch_meta_schema.sql` 로 대체했다.

`BatchMetaSchemaIntegrationTest`(testcontainers MySQL)가 컨텍스트 기동 + 두 스키마 마이그레이션 성공 + `BATCH_*` 테이블이 `batch`로 새지 않는지를 검증한다.

## Build

```bash
gradle -q bootJar                    # build/libs/svc-batch.jar
java -jar build/libs/svc-batch.jar   # :8080 — 기동에 위 DB_* / REDIS_ADDR env 필요 (Flyway 가 시작 시 실행)
```

## Test

`../test-contract.md` §3 의 java 계약 — 유닛(Docker 없음, Jenkins 게이트)과 통합(testcontainers, 이 레포의 GHA)을 클래스 단위 `@Tag("integration")` 로 분리:

```bash
gradle test             # 유닛만(태그 없음) — Jenkins 가 gradle --no-daemon test 로 실행
gradle integrationTest  # 통합만(@Tag("integration")) — Docker 필요, testcontainers MySQL/Redis/NATS 자동 기동
```

3개 통합 테스트 클래스(`BatchMetaSchemaIntegrationTest`, `ReminderScanJobIntegrationTest`, `ScheduleEventConsumerIntegrationTest`)는 `@Tag("integration")`로 분리되어 있다. DLQ 확인·재전달과 발송 비활성 동작은 단위 테스트에서도 검증한다.

`.github/workflows/test.yml` 이 push(main)/PR 마다 `gradle test` + `gradle integrationTest` 풀 스위트를 실행한다.

Jenkins가 유닛 테스트, 이미지 빌드와 게시, Trivy 검사, 서명 및 배포 버전 변경을 담당한다. GitHub Actions는 별도로 패키징된 JAR 실행과 통합 테스트를 검증한다.
