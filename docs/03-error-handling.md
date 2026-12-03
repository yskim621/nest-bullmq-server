# 3. 예외 처리와 에러 코드 분류

에러는 두 층에서 다르게 다룬다. **API 층**은 요청 하나에 대한 즉답이므로 `DomainError`를 HTTP 코드와 기계가 읽는 `code`로 바꾼다. **파이프라인 층**은 재시도 여부가 중요하므로 예외를 `FailureClass`(TRANSIENT / HANG / PERMANENT)로 분류해 상태 머신이 재큐·DLQ를 결정한다.

## 3.1 API 에러

### 응답 형식

전역 필터 `ApiExceptionFilter`(`src/common/errors/api-exception.filter.ts`, `APP_FILTER`로 등록)가 모든 예외를 아래 형식으로 통일한다.

```json
{ "statusCode": 409, "code": "JOB_NOT_WAITING_REVIEW", "message": "Job 3f2… is not waiting for review" }
```

검증 실패는 `details`에 필드별 메시지가 붙는다.

```json
{
  "statusCode": 400,
  "code": "VALIDATION_FAILED",
  "message": "Validation failed",
  "details": ["sourceUrl: Invalid URL", "title: Too small: expected string to have >=1 characters"]
}
```

### 분류 규칙

| 예외 | 처리 |
| --- | --- |
| `DomainError` | `code`와 `ERROR_CODES[code]`의 HTTP 상태를 그대로 사용 |
| Nest `HttpException`(검증 파이프, 라우트 없음 등) | 상태 코드로 `code`를 정한다: 400 → `VALIDATION_FAILED`, 404 → `NOT_FOUND`, 409 → `CONFLICT`, 500 → `INTERNAL_ERROR`, 그 외 → `HTTP_ERROR`. 응답의 `message`가 배열이면 `details`로 옮긴다 |
| 그 밖의 예외 | 스택을 ERROR 로그로 남기고 `500 INTERNAL_ERROR`, 메시지는 고정 문구(내부 정보 비노출) |

### 에러 코드표

`src/common/errors/domain-error.ts`의 `ERROR_CODES`가 단일 정본이다. 코드를 추가하면 HTTP 상태도 같은 자리에서 정한다.

| code | HTTP | 발생 조건 | 던지는 곳 |
| --- | --- | --- | --- |
| `IDEMPOTENCY_KEY_REQUIRED` | 400 | `POST /jobs`에 `Idempotency-Key`가 없거나 1~128자가 아님 | `common/http/idempotency-key.decorator.ts` |
| `VALIDATION_FAILED` | 400 | 본문·쿼리가 zod 스키마에 맞지 않음 | `StandardSchemaValidationPipe` → 필터 매핑 |
| `IDEMPOTENCY_KEY_REUSED` | 422 | 같은 키를 다른 본문(지문 불일치)으로 재사용 | `jobs.service.ts#replay` |
| `JOB_NOT_FOUND` | 404 | 잡 id 없음(조회·취소·검수) | `jobs.service.ts` |
| `STEP_NOT_FOUND` | 404 | DLQ API의 stepId 없음 | `jobs.service.ts` |
| `JOB_ALREADY_TERMINAL` | 409 | COMPLETED/CANCELLED/DEAD_LETTER 잡 취소 시도 | `jobs.service.ts#cancel` |
| `JOB_NOT_WAITING_REVIEW` | 409 | REVIEW 단계가 WAITING_REVIEW가 아닌데 승인·반려 | `jobs.service.ts#review` |
| `STEP_NOT_DEAD_LETTER` | 409 | DEAD_LETTER가 아닌 단계(취소된 잡 포함)를 재투입·폐기 | `jobs.service.ts#retryDeadLetter/discardDeadLetter` |
| `NOT_FOUND` | 404 | 라우트 없음 등 Nest 404 | 필터 매핑 |
| `CONFLICT` | 409 | Nest `ConflictException`(현재 직접 던지는 곳 없음) | 필터 매핑 |
| `HTTP_ERROR` | (원 상태) | 위 표에 없는 `HttpException` 상태 | 필터 매핑 |
| `INTERNAL_ERROR` | 500 | 처리되지 않은 예외 | 필터 |

### 서비스 계층 규약

- 서비스는 "없음"과 "상태 불일치"를 반환값이 아니라 `DomainError`로 알린다. 컨트롤러는 HTTP 상태나 예외 클래스를 고르지 않는다.
- 상태 머신(`StepStateMachine`)은 HTTP를 모르므로 `null`(행 없음)·`'not_waiting'`(상태 불일치) 같은 값을 돌려주고, `JobsService`가 그 값을 코드로 번역한다.
- 멱등 재생(`200` + `Idempotent-Replayed`)은 오류가 아니라 정상 결과라 `SubmitResult.kind`로 전달한다.

## 3.2 파이프라인 실패 분류

### 실패 클래스와 판정 순서

`classifyFailure(err)`(`src/pipeline/failure-classifier.ts`)가 아래 순서로 판정한다. 먼저 맞는 규칙이 이긴다.

| 순서 | 조건 | FailureClass | 의미 |
| --- | --- | --- | --- |
| 1 | 객체가 아닌 값(throw 'x') | TRANSIENT | 정보 없음, 재시도 |
| 2 | `PermanentError`, `ZodError` | PERMANENT | 입력·계약 위반, 재시도 무의미 |
| 3 | `HangError` | HANG | 단계 타임아웃·중단 |
| 4 | `TransientError` | TRANSIENT | 명시적 일시 오류 |
| 5 | `name === 'AbortError'` | HANG | `AbortSignal`로 끊긴 fetch 등 |
| 6 | Prisma `code` P2002(UNIQUE)·P2003(FK) | PERMANENT | 데이터 제약 위반 |
| 7 | `status`/`statusCode` 400·404 | PERMANENT | 외부 API의 요청 오류 |
| 8 | 그 외 전부 | TRANSIENT | 네트워크·5xx·알 수 없음 |

429는 분류 전에 따로 본다. `isRateLimited(err)`(`status`/`statusCode === 429`)면 실패로 기록하지 않고 **되감기**한다(아래).

### 예외 클래스(`src/pipeline/errors.ts`)

| 클래스 | 용도 |
| --- | --- |
| `TransientError` | 공급자·네트워크 일시 오류. `defer` 실패(moveToDelayed 오류)도 여기로 감싼다 |
| `PermanentError` | 입력이 틀려 다시 해도 같은 결과 |
| `HangError` | `withTimeout`이 `STEP_TIMEOUT_MS` 초과 때, 시뮬레이션 `hang`이 abort 때 |
| `RateLimitedError` | `status = 429`를 가진 Error. 시뮬레이션 `rate_limited`가 던지며, 실제 공급자 SDK의 429 응답과 같은 duck-typing으로 잡힌다 |

### 분류 뒤 결정(`StepStateMachine.fail` → `decideRetry`)

| FailureClass | 결정 |
| --- | --- |
| PERMANENT | 즉시 DEAD_LETTER |
| HANG | 같은 epoch에서 HANG 누적이 2회를 넘으면 DEAD_LETTER, 아니면 attempt 규칙 |
| TRANSIENT | attempt 규칙 |
| attempt 규칙 | `attempt >= max_attempts`면 DEAD_LETTER, 아니면 QUEUED + `available_at = NOW + backoff(attempt)` |

- 재시도: 시도 행 `outcome`에 FailureClass를 기록하고 BullMQ에도 원 예외를 다시 던져 BullMQ 재시도(같은 백오프 함수)에 맡긴다.
- DLQ: `UnrecoverableError`를 던져 BullMQ 재시도를 끊고, 트랜잭션 커밋 뒤 `ALERT_SINK.deadLetter`를 1회 부른다. 알람 전송 실패는 로그만 남긴다.
- 소유권 상실(다른 워커가 stale lease를 가져간 뒤 늦게 돌아온 경우): `fail`/`complete`의 CAS가 0행이면 아무것도 기록하지 않고 경고 로그 뒤 조용히 끝난다.

### 429 되감기

1. `releaseClaim`: RUNNING → QUEUED, `attempt - 1`, 이번 시도 행 삭제(attempts를 소모하지 않음).
2. `Queue.rateLimit(RATE_LIMIT_PAUSE_MS)`로 그 단계 큐 전체를 멈춘다.
3. `job.moveToDelayed(now + pause)` 후 `DelayedError`를 던져 BullMQ가 실패로 세지 않게 한다.

### 재투입 경로의 실패 클래스

| 경로 | FailureClass·error | 결과 |
| --- | --- | --- |
| stale lease 스윕 | HANG, `'stale lease'` | epoch+1 QUEUED 또는 DEAD_LETTER |
| 콜백 타임아웃(공급자 unknown) | TRANSIENT, `'callback timeout'` | epoch+1 QUEUED 또는 DEAD_LETTER |
| 콜백 `failed` | PERMANENT, 공급자 error | DEAD_LETTER |

### BullMQ 층

| 상황 | 처리 |
| --- | --- |
| 알 수 없는 잡 이름(큐 오염) | `UnrecoverableError` — 재시도 없이 failed |
| jobId 형식 오류(`<stepId>_<epoch>` 아님) | `UnrecoverableError` |
| 단계 행 없음·epoch 불일치·claim 실패·잡 취소됨 | 정상 반환(no-op). 오래된 잡이 늦게 도착한 경우라 실패가 아니다 |
| Redis add 실패 | `StepDispatcher`가 경고 로그로 삼킨다. `reconcile` 스윕이 QUEUED 행을 다시 add |
| heartbeat 실패·거부 | 경고 로그. lease가 만료되면 stale 스윕이 회수 |

### 시도 결과(`AttemptOutcome`)

`step_attempts.outcome`은 COMPLETED / TRANSIENT / HANG / PERMANENT / CANCELLED / RATE_LIMITED. WAITING_CALLBACK·WAITING_REVIEW로 넘어간 시도는 `outcome = NULL`로 닫힌다(그 시도의 실행은 끝났지만 결과는 뒤에 온다). 429 되감기는 시도 행을 지우므로 RATE_LIMITED는 현재 기록되지 않는다.
