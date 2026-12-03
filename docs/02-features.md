# 2. 제공 기능

## 2.1 HTTP API

모든 요청 본문·쿼리는 zod 스키마(`StandardSchemaValidationPipe`)로 검증한다. 오류 응답 형식과 코드는 [03-error-handling.md](03-error-handling.md).

| 메서드·경로 | 요청 | 성공 응답 | 실패 코드 |
| --- | --- | --- | --- |
| `POST /jobs` | 헤더 `Idempotency-Key`(1~128자), 본문 `{ sourceUrl, title, tenantId?, reviewRequired?, options?, callbackUrl?, priority?(0~10), simulate? }` | `202 { jobId, status, statusUrl }` 신규. 같은 키·같은 본문은 `200` + `Idempotent-Replayed: true`. 헤더 `X-Correlation-Id` | `IDEMPOTENCY_KEY_REQUIRED`, `VALIDATION_FAILED`, `IDEMPOTENCY_KEY_REUSED` |
| `GET /jobs?status=&limit=` | `status` JobStatus, `limit` 1~200(기본 50) | `200 JobView[]` 최신순 | `VALIDATION_FAILED` |
| `GET /jobs/:id` | — | `200 JobView` + `X-Correlation-Id` | `JOB_NOT_FOUND` |
| `POST /jobs/:id/cancel` | — | `200 JobView`. QUEUED 단계의 Redis 잡 제거, 비종결 단계 CANCELLED | `JOB_NOT_FOUND`, `JOB_ALREADY_TERMINAL` |
| `POST /jobs/:id/review` | `{ decision: 'approve'\|'reject', plan?, note?(≤512) }` | `200 JobView`. approve: 결정 기록 + (plan 있으면) PLAN output 교체 + RENDER 재큐. reject: 남은 단계 CANCELLED | `VALIDATION_FAILED`, `JOB_NOT_FOUND`, `JOB_NOT_WAITING_REVIEW` |
| `GET /dead-letters` | — | `200 DeadLetterView[]`(취소된 잡 제외) | — |
| `POST /dead-letters/:stepId/retry` | — | `200 StepView`. epoch+1, attempt 0으로 같은 단계부터 재개 | `STEP_NOT_FOUND`, `STEP_NOT_DEAD_LETTER` |
| `POST /dead-letters/:stepId/discard` | — | `200 JobView`. 잡 CANCELLED | `STEP_NOT_FOUND`, `STEP_NOT_DEAD_LETTER` |
| `POST /callbacks/render` | `{ providerRequestId, status: 'succeeded'\|'failed', outputUrl?, error? }` | `200 { accepted: true, duplicate }`. 중복 수신은 `duplicate: true` | `VALIDATION_FAILED` |
| `GET /queues/stats` | — | 큐 7개의 waiting(+prioritized)/active/delayed/failed/completed, DB `queued` 수와 가장 오래된 QUEUED 나이 | — |
| `GET /metrics/steps` | — | 단계별 시도·완료·실패(TRANSIENT/HANG/PERMANENT)·실패율·평균 소요·비용, 잡 상태별 개수·총비용 | — |
| `GET /health` | — | `200 { ok, mysql, redis }` | — |

`JobView`: `{ id, status, currentStep, priority, title, sourceUrl, callbackUrl, tenantId, reviewRequired, createdAt, completedAt, steps: StepView[], attempts: { total, lastOutcome }, costCents }`.
`StepView`: `{ id, name, status, attempt, maxAttempts, epoch, failureClass, lastError, externalRequestId, startedAt, finishedAt }`.

## 2.2 파이프라인 기능

| 기능 | 동작 | 구현 위치 |
| --- | --- | --- |
| 6단계 순차 처리 | ANALYZE → PLAN → REVIEW → RENDER → PUBLISH → NOTIFY. 단계마다 전용 BullMQ 큐와 처리기 | `pipeline/step-order.ts`, `processors/` |
| 멱등 접수 | `Idempotency-Key` UNIQUE + 본문 지문(sha256, 키 정렬) 비교. 같은 키·같은 본문은 재생, 다른 본문은 거부. 동시 접수 경쟁은 UNIQUE 위반을 잡아 재생으로 수렴 | `jobs/jobs.service.ts`, `request-fingerprint.ts` |
| 우선순위 | `priority` 0~10을 BullMQ 잡 priority로 전달. 다음 단계 add에도 잡 priority 승계 | `step-dispatcher.ts`, `step-state-machine.ts#advance` |
| 리스(lease) 기반 claim | `claim`이 CAS로 RUNNING + `claimed_until`을 잡고 heartbeat가 연장. 만료된 RUNNING은 다른 워커가 재claim 가능 | `step-state-machine.ts#claim/heartbeat` |
| 단계 타임아웃 | `STEP_TIMEOUT_MS`의 `AbortSignal`을 `run`에 넘기고, 넘기면 `HangError`(HANG) | `step-processor.base.ts#execute` |
| 재시도·백오프 | TRANSIENT/HANG은 `max_attempts`까지 full-jitter 지수 백오프로 재큐(QUEUED + `available_at`). BullMQ 재시도도 같은 백오프 함수 | `backoff.ts`, `worker-options.ts` |
| DLQ | PERMANENT, attempts 소진, HANG 2회 초과(epoch당)는 DEAD_LETTER. 목록·재투입·폐기 API | `step-state-machine.ts#decideRetry`, `dead-letters.controller.ts` |
| DLQ 알람 | DEAD_LETTER 커밋 뒤 `ALERT_SINK.deadLetter` 1회(로그 또는 웹훅) | `alerts/`, `step-state-machine.ts#withDeadLetterAlert` |
| 외부 429 대응 | 공급자가 429(`status`/`statusCode`)를 내면 claim을 되감고(시도 행 삭제, attempt 유지) 그 큐를 `RATE_LIMIT_PAUSE_MS` 동안 멈춘 뒤 지연 재처리 | `step-processor.base.ts#handleFailure`, `step-state-machine.ts#releaseClaim` |
| 큐별 레이트리밋·동시성 | `RATE_LIMIT_<STEP>_MAX/DURATION_MS`, `CONCURRENCY_<STEP>` | `queue/worker-options.ts` |
| 테넌트 공정성 | 같은 테넌트의 RUNNING 단계가 `TENANT_MAX_ACTIVE` 이상이면 claim 전에 `TENANT_DEFER_MS` 지연(소프트 상한) | `step-processor.base.ts#gateTenant` |
| HITL 검수 | `reviewRequired`면 REVIEW가 WAITING_REVIEW로 멈춤. 승인 시 계획 교체 가능, 반려 시 취소 | `processors/review.processor.ts`, `step-state-machine.ts#approveReview/rejectReview` |
| 외부 콜백(비동기 렌더) | WAITING_CALLBACK 커밋 → 공급자 호출 → 콜백 수신을 `callback_events`에 멱등 기록 → `apply-callback` 잡으로 적용. 결정적 요청 id `<stepId>_<epoch>` | `callbacks/`, `processors/render.processor.ts` |
| 콜백 타임아웃 폴백 | `CALLBACK_TIMEOUT_MS` 초과 시 공급자 `getStatus`로 결론. succeeded/failed는 그대로 적용, unknown은 epoch+1 재큐 또는 DLQ | `maintenance.service.ts#resolveCallbackTimeouts` |
| 취소 | 종결 전 잡을 CANCELLED. QUEUED 단계의 Redis 잡 제거, RUNNING 단계는 정착 시 소유권 CAS가 실패해 자연 종료 | `jobs.service.ts#cancel`, `step-processor.base.ts` |
| Redis 유실 복구 | `reconcile` 스윕이 Redis에 없는 QUEUED 행을 다시 add(단계 행이 outbox) | `maintenance.service.ts#reconcileQueued` |
| stale lease 복구 | `claimed_until`이 지난 RUNNING을 epoch+1 재큐 또는 DLQ(HANG) | `maintenance.service.ts#recoverStaleLeases` |
| 보관기간 정리 | COMPLETED/CANCELLED 잡을 `RETENTION_DAYS` 뒤 배치 삭제(cascade) | `maintenance.service.ts#purgeExpired` |
| 비용 기록 | 시도 행에 `cost_cents`(단계 단가표 `providers/costs.ts`, 처리기가 덮어쓸 수 있음) | `step-state-machine.ts#finishAttempt` |
| 관측성 | `[job=<id> step=<NAME>#<epoch>/<attempt>]` 로그 태그, `X-Correlation-Id`, 큐 통계·단계 지표·헬스 | `log-tag.ts`, `maintenance/` |

## 2.3 시뮬레이션 옵션(개발·테스트용)

`POST /jobs` 본문 `simulate`로 실패를 주입한다. 처리기 베이스가 `run` 직전에 적용하므로 모든 단계에 같은 방식으로 걸린다.

| 키 | 값 | 효과 |
| --- | --- | --- |
| `analyze`·`plan`·`review`·`render`·`publish`·`notify` | `transient` / `permanent` / `hang` / `rate_limited` | 해당 단계에서 그 종류의 실패 |
| `transientFailures` | n(기본 1) | 시도 누계 n회까지 TRANSIENT |
| `rateLimitedTimes` | n(기본 1) | 프로세스 메모리 카운터로 n회 429 |
| `slowMs` | ms | `run` 전 지연 |
| `renderCallback` | `auto`(기본) / `never` | 스텁 렌더러의 자동 콜백 여부 |
| `renderStatus` | `succeeded` / `failed` / `unknown`(기본) | 타임아웃 폴백 때 스텁 `getStatus`가 돌려줄 결과 |
