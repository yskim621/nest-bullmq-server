---
type: decision
project: shared
status: approved
approved: 2026-12-01
intent: wiki/raw/2026-12-01-queue-resilience-hardening-intent.md
---

# 큐 플랫폼 운영 복원력 보강 설계 — Rate Limit·테넌트 공정성·HITL·DLQ 알람·관측성

## 참조 문서

- `wiki/raw/2026-12-01-queue-resilience-hardening-intent.md` (요청·범위·DoD)
- `wiki/raw/2026-11-30-job-queue-platform.md` (published — 기존 아키텍처·상태 머신·분담표. 이 문서는 그 위에 더하는 변경만 적는다)
- `node_modules/bullmq/dist/esm` d.ts 실측(2026-12-01): `WorkerOptions.limiter: { max, duration }`, `Queue.rateLimit(expireTimeMs)`(`Worker.rateLimit`은 deprecated), `Worker.RateLimitError()`, `DelayedError`·`Job.moveToDelayed(timestamp, token)`, `@nestjs/bullmq WorkerHost.process(job, token?)`·`get worker()`
- `README.md` 6절 분담표·10절 API·11절 환경 변수(갱신 대상)

## 배경 및 목표

면접 답변 3영역의 해법 중 코드에 없는 7건(intent 「문제」)을 기존 설계(RDB 정본 + BullMQ 전달)의 원칙을 깨지 않고 더한다. 기존 e2e 67건은 기본값에서 동작이 바뀌지 않아야 한다(검수 기본 꺼짐, 테넌트 상한 기본 2는 e2e가 잡 1개씩 돌려 영향 없음, limiter 기본값은 테스트 처리량보다 넉넉히).

## 변경 범위와 영향 컴포넌트 (B)

| 영역 | 변경 | 영향 파일 |
|---|---|---|
| 스키마 | `video_jobs.tenant_id`(VarChar 64, 기본 'default', INDEX), `video_jobs.review_required`(Boolean 기본 false), `StepName`에 `REVIEW`(seq 3, 이후 RENDER 4·PUBLISH 5·NOTIFY 6), `StepStatus`에 `WAITING_REVIEW`, `AttemptOutcome`에 `RATE_LIMITED`, `step_attempts.cost_cents`(Int 기본 0), 새 표 `review_decisions`(id uuid, job_id FK cascade, decision APPROVED/REJECTED, plan Json?, note VarChar 512?, created_at; INDEX(job_id)) | `prisma/schema.prisma`, `prisma/migrations/0_init/migration.sql`(재생성 — 운영 데이터 없음) |
| 설정 | `TENANT_MAX_ACTIVE`(2), `TENANT_DEFER_MS`(1000), `RATE_LIMIT_<STEP>_MAX`(analyze 10·plan 20·render 5·publish 10·notify 20)·`RATE_LIMIT_<STEP>_DURATION_MS`(1000), `RATE_LIMIT_PAUSE_MS`(5000), `ALERT_WEBHOOK_URL`(선택) | `src/config/env.ts`, `.env.example` |
| 큐 | `workerOptionsFor`에 `limiter` 추가 | `src/queue/worker-options.ts` |
| 단계 순서 | `STEP_ORDER`에 REVIEW, `QUEUE_NAMES.REVIEW='video-review'`, 큐 6→7개 | `src/queue/queue.constants.ts`, `src/pipeline/step-order.ts`, `src/queue/queue.module.ts`, `src/pipeline/step-dispatcher.ts` |
| 상태 머신 | `releaseClaim`(429), `markWaitingReview`, `approveReview`, `rejectReview`, 전이 표 갱신, 성공 시 `cost_cents` 기록, DEAD_LETTER 전이 뒤 알람 | `src/pipeline/step-state-machine.ts`, `src/pipeline/transitions.ts` |
| 처리기 베이스 | 테넌트 게이트(`moveToDelayed` + `DelayedError`), 429 처리(`queue.rateLimit` + `Worker.RateLimitError`), correlation 로그, `StepOutcome` 확장(`waiting_review`, `costCents`) | `src/pipeline/step-processor.base.ts` |
| 처리기 | `ReviewProcessor` 신설, render requestId 결정적 키, 스텁 비용 반환 | `src/pipeline/processors/*.ts`, `src/providers/*` |
| API | `POST /jobs` 본문 `tenantId`·`reviewRequired`, `POST /jobs/:id/review`, 응답 헤더 `X-Correlation-Id`, `GET /metrics/steps` | `src/jobs/*`, `src/maintenance/queues.controller.ts`(또는 `metrics.controller.ts`) |
| 알람 | `AlertsModule`(`ALERT_SINK` 토큰, `WebhookAlertSink`/`LogAlertSink`) | `src/alerts/*` 신설 |
| 문서 | README 2·4·6·7·10·11·14절 갱신 + 「15. Durable Workflow로 넘어갈 때」 | `README.md` |

마이그레이션: 운영 데이터가 없는 레퍼런스라 `0_init/migration.sql`을 `migrate diff --from-empty --to-schema`로 재생성하고 로컬은 `db push`. README 12절에 "스키마가 바뀌면 `db push`(로컬) / 운영이면 `migrate deploy`" 문구 유지.

## 설계

### 1. 큐별 Rate Limiter와 429 대응

- **limiter(사전 제어)**: `workerOptionsFor(step, cfg)`가 `limiter: { max: RATE_LIMIT_<STEP>_MAX, duration: RATE_LIMIT_<STEP>_DURATION_MS }`를 돌려준다. BullMQ가 워커 단위로 토큰 버킷을 적용한다(큐 = 외부 벤더 1:1 가정을 README에 적는다).
- **429(사후 제어)**: 처리기 `handleFailure`가 오류에서 HTTP 429(`status`/`statusCode`)를 감지하면 ① `stateMachine.releaseClaim(stepId, owner)`로 RDB를 `QUEUED`로 되돌리고(attempt를 1 줄이고 해당 `step_attempts` 행 삭제 — 실행되지 않은 시도이므로) ② `dispatcher.queueOf(step).rateLimit(RATE_LIMIT_PAUSE_MS)` ③ `throw Worker.RateLimitError()`. BullMQ는 잡을 waiting으로 되돌리고 attempts를 소모하지 않으며, 큐의 모든 워커가 pause 시간 동안 새 잡을 집지 않는다. `classifyFailure`는 그대로 TRANSIENT를 돌려주지만 429 분기가 `fail()`보다 먼저 선다.
- 시뮬레이션: `simulate.<step> = 'rate_limited'` + `rateLimitedTimes`(기본 1). 스텁은 프로세스 메모리 카운터(`${jobId}:${step}`)로 그 횟수만큼 `{ status: 429 }` 오류를 던진다(attempt가 되감기므로 `attemptsTotal`로는 셀 수 없다).

### 2. 테넌트 공정성

- `POST /jobs` 본문 `tenantId?: string(1~64, 기본 'default')` → `video_jobs.tenant_id`.
- `StepProcessorBase.processStep(job, token)`가 claim **전**에 `stateMachine.countActiveForTenant(tenantId, excludeJobId)`(= 같은 테넌트의 다른 잡에서 `RUNNING`인 단계 수)를 읽어 `>= TENANT_MAX_ACTIVE`면 `await job.moveToDelayed(Date.now() + TENANT_DEFER_MS, token); throw new DelayedError()`. RDB는 건드리지 않고 attempts도 소모되지 않는다. 카운트와 claim이 원자적이지 않아 경계에서 1~2건 초과할 수 있음을 README에 적는다(상한은 하드 리밋이 아니라 공정성 장치).
- 같은 잡의 연속 단계는 상한에 세지 않는다(한 잡은 한 번에 한 단계만 RUNNING).

### 3. HITL 검수(REVIEW 단계)

- 파이프라인 `ANALYZE → PLAN → REVIEW → RENDER → PUBLISH → NOTIFY`. `ReviewProcessor.run`: `job.reviewRequired`가 false면 `{ kind: 'completed', output: { skipped: true } }`, true면 `{ kind: 'waiting_review' }` → 베이스가 `stateMachine.markWaitingReview(stepId, owner)`로 `WAITING_REVIEW` 커밋(소유권 해제).
- `POST /jobs/:id/review { decision: 'approve' | 'reject', plan?: Record<string, unknown>, note?: string }` → `JobsService.review`:
  - approve: 트랜잭션에서 `review_decisions` 행 생성 → `plan`이 있으면 PLAN 단계 `output`을 그 값으로 교체(이전 버전은 `review_decisions.plan`과 PLAN의 이전 output을 `review_decisions`에 남긴다 — `previous_plan Json?`) → REVIEW `WAITING_REVIEW → COMPLETED`(CAS) → `advance`로 RENDER QUEUED → 커밋 뒤 enqueue. 반환 200 `JobView`. REVIEW가 WAITING_REVIEW가 아니면 409.
  - reject: `review_decisions` 행 + REVIEW·후속 단계 CANCELLED·잡 CANCELLED(`cancelRemaining` 재사용). 200 `JobView`.
- 전이 표 추가: `RUNNING → WAITING_REVIEW`, `WAITING_REVIEW → COMPLETED`, `WAITING_REVIEW → CANCELLED`. 잡 상태 파생: `WAITING_REVIEW`는 `RUNNING`이 아니라 새 잡 상태 **`WAITING_REVIEW`**로 노출(`JobStatus`에 추가) — 운영자가 목록에서 바로 거를 수 있어야 한다.
- 콜백 타임아웃 스윕과 무관(검수는 사람이 오래 걸릴 수 있어 타임아웃을 두지 않는다). `GET /jobs?status=WAITING_REVIEW`로 검수 대기 목록을 본다.

### 4. DEAD_LETTER 알람

- `src/alerts/alerts.module.ts`: 토큰 `ALERT_SINK`, 인터페이스 `AlertSink { deadLetter(event: DeadLetterAlert): Promise<void> }`, `DeadLetterAlert = { jobId; tenantId; stepId; stepName; epoch; attempt; failureClass; error; at: Date }`. `ALERT_WEBHOOK_URL`이 있으면 `WebhookAlertSink`(`fetch` POST `{ text }` Slack incoming webhook 호환, 실패는 로그), 없으면 `LogAlertSink`(`Logger.warn`).
- 호출 지점은 `StepStateMachine` 안 한 곳: DEAD_LETTER로 전이한 모든 메서드(`fail`, `requeueOrDeadLetter`, `applyCallback(failed)`)가 트랜잭션 **커밋 뒤** `alertSink.deadLetter(...)`를 `await` 없이 호출하고 실패는 로그(`void ... .catch`). 재투입(`retryDeadLetter`)은 알람 대상이 아니다.

### 5. 관측성 — correlation id와 지표

- correlation id = `jobId`. ① `StepProcessorBase`·`CallbackService`·`MaintenanceService`의 모든 로그 메시지를 `[job=<id> step=<name>#<epoch>/<attempt>]` 접두로 통일(`jobLog(ctx)` 헬퍼) ② 공급자 인터페이스 입력에 `correlationId` 추가(스텁은 로그에 찍는다) ③ `POST /jobs`·`GET /jobs/:id` 응답 헤더 `X-Correlation-Id: <jobId>` ④ BullMQ 잡 데이터에 `jobId`를 함께 담아(`{ stepId, jobId }`) Redis만 봐도 추적되게 한다.
- 비용: `StepOutcome.completed`에 `costCents?: number`(기본 0). `complete()`가 해당 `step_attempts.cost_cents`에 기록. 스텁 비용: analyze 5, plan 1, review 0, render 20, publish 2, notify 0.
- `GET /metrics/steps` → `{ steps: Record<StepName, { attempts; completed; failed: { TRANSIENT; HANG; PERMANENT }; rateLimited; failureRate; avgDurationMs: number | null; costCents }>, jobs: { total; byStatus: Record<JobStatus, number>; costCents } }`. `step_attempts`를 `GROUP BY`한 raw SQL 1~2개. `/queues/stats`는 그대로 둔다(큐 깊이는 오토스케일 지표, 이건 품질·비용 지표).

### 6. render 요청 id 결정적 키

- `RenderProcessor.run`: `requestId = `${ctx.step.id}_${ctx.step.epoch}``(bullmq jobId와 같은 규칙, `:` 없음). 같은 epoch 안의 재시도(공급자 호출 실패 뒤 TRANSIENT)에서는 같은 id가 나가고, 스텁은 같은 id의 `submit`을 멱등 처리(이미 있으면 콜백을 다시 예약하지 않음). epoch가 오르면 새 id — 공급자가 전 요청을 끝내 콜백을 보내도 `external_request_id` 불일치로 `not_found`가 되어 무시된다(기존 동작).

### 7. README

- 2절 다이어그램에 REVIEW·알람·limiter, 4절 상태 머신에 WAITING_REVIEW, 6절 분담표에 Rate Limiter(BullMQ)·429 pause(앱)·테넌트 공정성(앱)·HITL(앱)·알람(앱), 7절에 429·테넌트 지연, 10절 API에 review·metrics·헤더·`tenantId`·`reviewRequired`·`simulate.rate_limited`, 11절 env, 14절 함정(DelayedError는 token 필수, `Worker.rateLimit` deprecated → `Queue.rateLimit`, 테넌트 카운트 비원자성)
- 새 15절 「Durable Workflow(Temporal/Step Functions)로 넘어갈 때」: 지금 구조(RDB 상태 표 + BullMQ)가 충분한 조건과, 분기·장기 대기(수 일 단위 검수)·보상 트랜잭션·여러 서비스에 걸친 사가가 늘어날 때 넘어가는 기준, 넘어가도 유지되는 것(멱등 키·외부 부작용 멱등·DLQ 운영 API).

## 에러 처리·엣지

- 429 감지는 `status`/`statusCode === 429`만. `releaseClaim`이 affected 0(소유권 상실)이면 그냥 `Worker.RateLimitError()`만 던진다.
- 테넌트 게이트에서 `moveToDelayed`가 실패(token 없음·lock 만료)하면 평범한 `TransientError`로 폴백.
- `approveReview`에 `plan`이 오면 zod `z.record(z.string(), z.json())`으로 검증.
- `review_decisions`는 보관 정리(`purgeExpired`) FK cascade에 포함.

## 테스트 전략

- 단위: `workerOptionsFor` limiter, `transitions` 신규 쌍, `deriveJobStatus` WAITING_REVIEW, `StepProcessorBase` 테넌트 게이트(`moveToDelayed` 호출·`DelayedError` throw·claim 미호출)와 429 분기(`releaseClaim`→`rateLimit`→`RateLimitError`, `fail` 미호출), `ReviewProcessor` 분기, render requestId 결정성, `AlertSink` 호출(dead_letter 경로마다 1회), 지표 집계 함수.
- e2e: ① `simulate.render='rate_limited'` → RENDER attempt 1로 완료, `step_attempts`에 RATE_LIMITED 행 없음(삭제), 큐 `getRateLimitTtl() > 0` 관측 ② 테넌트 A 잡 3개 + B 잡 1개(`TENANT_MAX_ACTIVE=1`, analyze hang 아닌 `sleep` 스텁 옵션 `simulate.slowMs`) → B가 A 2·3번보다 먼저 완료 ③ `reviewRequired` → PLAN 뒤 `WAITING_REVIEW`·잡 WAITING_REVIEW → approve(plan 수정) → PLAN output 교체·`review_decisions` 1행·RENDER 진행·잡 COMPLETED; reject → CANCELLED; 대기 아닌 잡 review 409 ④ `plan='permanent'` → 알람 sink(테스트용 메모리 sink 주입) 1회 호출 ⑤ `/metrics/steps` 집계·`X-Correlation-Id` 헤더 ⑥ 기존 67건 회귀.
- 기존 happy path 단언(단계 5개 COMPLETED)은 6개로 갱신(REVIEW skipped).

## 기각한 대안

- 테넌트 공정성을 테넌트별 큐로 — 테넌트 수만큼 큐·워커가 늘어 BullMQ 무료판에서 비현실적(그룹 동시성은 Pro 전용). 지연 재시도 게이트가 단순하고 상한 개념을 그대로 보여 준다.
- 429를 TRANSIENT 백오프로만 처리(현행) — 다른 워커가 계속 벤더를 때려 429가 전염된다. `Queue.rateLimit`로 큐 전체를 멈추는 것이 BullMQ가 제공하는 정답.
- 검수를 별도 상태 플래그(`paused`)로 — 단계 모델과 어긋나고 전이 표에 안 잡힌다. REVIEW를 단계로 두면 기존 claim/advance/취소가 그대로 적용된다.
- 알람을 처리기 4곳에서 각각 호출 — 누락 위험. 상태 머신 안 DEAD_LETTER 전이 지점 한 곳에서 커밋 뒤 호출.
- 비용을 별도 표에 — `step_attempts`에 컬럼 하나로 충분(시도 단위 비용이 자연스럽다).

## 에이전트 판단(기본값)

TENANT_MAX_ACTIVE 2 / TENANT_DEFER_MS 1000 / RATE_LIMIT_PAUSE_MS 5000 / limiter 기본값 위 표 / 알람 payload Slack `{ text }` / 지표 엔드포인트 경로 `/metrics/steps` / 스텁 비용 상수 / REVIEW 큐 concurrency 4·attempts 4 / `review_decisions`에 `previous_plan` 보존.

## 리스크

- 🟡 `DelayedError`·`Worker.RateLimitError`가 Nest `WorkerHost` 경로에서 BullMQ Worker까지 그대로 전달되는지 — 첫 태스크에서 실측(Worker는 `err instanceof DelayedError || err.name == 'DelayedError'`로 판정하므로 이름만 맞아도 된다).
- 🟡 `step_attempts` 행 삭제(429 release)가 `attemptsTotal` 기반 시뮬레이션과 엮임 — 429 시뮬레이션은 메모리 카운터로 분리.
- 🟢 REVIEW 단계 추가로 기존 e2e 단언(단계 5개) 갱신 필요 — 계획에 포함.

## 결정 기록

- 2026-12-01 intent 수락, 테넌트 식별 = 본문 `tenantId`, HITL = PLAN 뒤 REVIEW 단계 + `reviewRequired`, in-place 브랜치 (사용자 선택); 알람 = `ALERT_WEBHOOK_URL`/로그 (에이전트 기본값)
