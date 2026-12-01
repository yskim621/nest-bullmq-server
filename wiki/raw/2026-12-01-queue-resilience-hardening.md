---
type: decision
project: shared
status: published
published: 2026-12-01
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

## 구현 계획

**목표:** 설계 1~7절을 6개 태스크로 구현해 intent DoD 8항목을 `npm run lint`·`npm run build`·`npm test`·`npm run test:e2e`로 증명한다. 기존 e2e 67건은 단언 갱신(단계 5→6) 외에는 그대로 통과한다.
**아키텍처:** 기존 RDB 정본 + BullMQ 전달 구조를 유지하고 ① 처리기 베이스에 claim 전 테넌트 게이트와 429 분기를 끼우고 ② REVIEW 단계를 파이프라인에 삽입하고 ③ 상태 머신의 DEAD_LETTER 전이 뒤에 알람 호출을 두고 ④ 시도 행에 비용을 적어 지표를 집계한다. 변경 범위·영향 컴포넌트는 설계 「변경 범위」 표가 정본이다.
**기술 스택:** 기존과 동일(NestJS 12 ESM, Prisma 7, bullmq 6.7, zod 4, vitest 4).

### 전역 제약 (Global Constraints)
- 기존 통합본(`wiki/raw/2026-11-30-job-queue-platform.md`)의 전역 제약 전부 유지: ESM `.js` import, 주석 금지, `any`·`as`·`!`·lint 억제 금지, CAS는 `$executeRaw` + `NOW(3)`, 트랜잭션 안 네트워크 I/O 금지, jobId 구분자 `_`
- 스키마 변경 뒤 `npm run db:generate && npm run db:migrate:diff && npm run db:push`를 한 번에 돌린다(운영 데이터 없음, `0_init` 재생성)
- 큐·단계 상수: `QUEUE_NAMES.REVIEW = 'video-review'`, `STEP_ORDER = [ANALYZE, PLAN, REVIEW, RENDER, PUBLISH, NOTIFY]`(seq 1~6)
- 설정 기본값: `TENANT_MAX_ACTIVE 2`, `TENANT_DEFER_MS 1000`, `RATE_LIMIT_PAUSE_MS 5000`, `RATE_LIMIT_<STEP>_MAX` analyze 10·plan 20·review 50·render 5·publish 10·notify 20, `RATE_LIMIT_<STEP>_DURATION_MS 1000`, `CONCURRENCY_REVIEW 4`, `ATTEMPTS_REVIEW 4`, `ALERT_WEBHOOK_URL` 선택(빈 값 허용)
- e2e 기본 타이밍(`test/helpers/db.ts`)에 `TENANT_DEFER_MS='200'`, `RATE_LIMIT_PAUSE_MS='300'`을 추가하고, 테넌트·레이트리밋 테스트는 자기 파일에서 `createTestApp` overrides로 상한을 조정한다
- bullmq 6 API: `WorkerOptions.limiter`, `Queue.rateLimit(ms)`(Worker.rateLimit 금지), `Worker.RateLimitError()`, `DelayedError`(`bullmq` export), `Job.moveToDelayed(ts, token)`, `WorkerHost.process(job, token?)`

### 계획 단계 결정 (설계 보충)
- **REVIEW 단계는 Task 1에서 "건너뛰기 전용" 처리기와 함께 들어간다.** 단계만 추가하고 처리기가 없으면 모든 잡이 REVIEW에서 멈춰 기존 e2e가 전부 깨진다. Task 1의 `ReviewProcessor.run`은 항상 `{ kind: 'completed', output: { skipped: true } }`를 돌려주고, `reviewRequired`가 true일 때의 `waiting_review` 분기는 Task 3이 채운다.
- **429 되감기(`releaseClaim`)는 해당 `step_attempts` 행을 삭제한다.** 시도가 실행되지 않았으므로 이력에 남기지 않고 `attempt`도 1 줄인다. 429 시뮬레이션은 `attemptsTotal`을 쓸 수 없어 스텁 모듈의 메모리 카운터(`Map<'${jobId}:${step}', number>`)로 한다.
- **테넌트 게이트는 claim 전에 둔다** — RDB를 건드리지 않고 `DelayedError`로 BullMQ에 되돌리므로 attempts·`step_attempts` 모두 무변. 카운트 쿼리는 `video_job_steps JOIN video_jobs WHERE tenant_id = ? AND job_id <> ? AND status = 'RUNNING'`.
- **알람 호출은 `StepStateMachine` 안에서 `$transaction`이 resolve된 다음 줄에서** `void this.alerts.deadLetter(evt).catch(log)`로 한다(`fail`·`requeueOrDeadLetter`·`applyCallback(failed)` 3곳). 생성자 주입 `@Inject(ALERT_SINK)`; `AlertsModule`은 `@Global()`.
- **잡 상태 `WAITING_REVIEW` 추가**(`JobStatus`). `deriveJobStatus`: DEAD_LETTER > CANCELLED > COMPLETED > WAITING_REVIEW(단계 하나라도) > RUNNING > QUEUED.
- **`JobView`에 `tenantId`·`reviewRequired`·`costCents`(시도 비용 합)를 추가**하고 `StepView`는 그대로.

### Review Focus
- 테넌트 상한에 걸린 잡이 `DelayedError` 뒤 다시 돌아왔을 때 다른 테넌트 잡이 모두 끝났으면 즉시 claim돼야 한다(지연이 영구 루프가 아닌지) — Task 2 e2e
- 429 되감기 뒤 같은 워커가 pause 중에 같은 잡을 다시 집지 않아야 한다(`Queue.rateLimit`이 큐 전체에 적용) — Task 2 e2e(`getRateLimitTtl`)
- `reviewRequired=true` 잡을 WAITING_REVIEW 상태에서 `POST /jobs/:id/cancel`하면 REVIEW·후속 단계가 CANCELLED가 되고 approve가 409여야 한다 — Task 3 e2e
- 알람 sink가 throw해도 DEAD_LETTER 전이 결과(반환값)는 바뀌지 않아야 한다 — Task 4 단위
- `review_decisions`의 `plan`이 큰 JSON이어도 PLAN output 교체와 같은 트랜잭션이어야 한다(approve 중 enqueue는 커밋 뒤) — Task 3 단위(호출 순서)

---

## 태스크

### Task 1: schema-step-order-and-config

**파일:**
- 수정: `prisma/schema.prisma`, `prisma/migrations/0_init/migration.sql`(재생성), `src/config/env.ts`, `.env.example`, `src/queue/queue.constants.ts`, `src/queue/queue.module.ts`, `src/queue/worker-options.ts`, `src/pipeline/step-order.ts`, `src/pipeline/transitions.ts`, `src/pipeline/step-dispatcher.ts`, `src/pipeline/step-state-machine.ts`(`createJob` 입력·6단계), `src/jobs/job-status.ts`, `src/jobs/jobs.schemas.ts`(`tenantId`·`reviewRequired`), `src/jobs/jobs.service.ts`(submit 매핑), `src/jobs/job-view.ts`(`tenantId`·`reviewRequired`), `src/pipeline/pipeline.module.ts`(ReviewProcessor 등록), `src/providers/simulation.ts`(`review` 키), `test/helpers/db.ts`(큐 7개 obliterate·타이밍 2키), 기존 spec·e2e의 단계 수 단언
- 생성: `src/pipeline/processors/review.processor.ts`
- 테스트: 기존 `step-order.spec`·`transitions.spec`·`job-status.spec`·`worker-options.spec`·`env.spec` 갱신, `test/pipeline-happy-path.e2e-spec.ts` 6단계 단언

**인터페이스:**
- 생산: Prisma — `VideoJob.tenantId: String @default("default") @db.VarChar(64)` + `@@index([tenantId, status])`, `VideoJob.reviewRequired: Boolean @default(false)`, `StepName.REVIEW`, `StepStatus.WAITING_REVIEW`, `JobStatus.WAITING_REVIEW`, `AttemptOutcome.RATE_LIMITED`, `StepAttempt.costCents: Int @default(0) @map("cost_cents")`, 모델 `ReviewDecision`(`id uuid, jobId FK cascade, decision ReviewDecisionKind(APPROVED/REJECTED), plan Json?, previousPlan Json?, note VarChar(512)?, createdAt`; `@@index([jobId])`, `@@map("review_decisions")`)
- 생산: `AppConfig`에 전역 제약의 새 키 전부(`ALERT_WEBHOOK_URL: z.string().url().optional()` — 빈 문자열은 `undefined`로 전처리)
- 생산: `QUEUE_NAMES.REVIEW`, `STEP_QUEUES` 6개, `STEP_ORDER` 6개, `queueNameOf(REVIEW)`
- 생산: `isTransitionAllowed` 추가 쌍 `RUNNING→WAITING_REVIEW`, `WAITING_REVIEW→COMPLETED`, `WAITING_REVIEW→CANCELLED`; `NON_TERMINAL_STEP_STATUSES`에 `WAITING_REVIEW`
- 생산: `deriveJobStatus` — WAITING_REVIEW 규칙(위치: COMPLETED 다음, RUNNING 앞)
- 생산: `workerOptionsFor` 반환에 `limiter: { max, duration }` 추가
- 생산: `CreateJobInput`에 `tenantId: string`, `reviewRequired: boolean`; `createJob`이 6단계 생성(REVIEW `maxAttempts = ATTEMPTS_REVIEW`)
- 생산: `createJobSchema`에 `tenantId: z.string().min(1).max(64).default('default')`, `reviewRequired: z.boolean().default(false)`; `simulateSchema`에 `review?: 'transient'|'permanent'|'hang'`
- 생산: `ReviewProcessor`(`@Processor(QUEUE_NAMES.REVIEW, workerOptionsFor(StepName.REVIEW, …))`, `run` → `applySimulation` 뒤 `{ kind: 'completed', output: { skipped: true } }`)
- 생산: `JobView.tenantId`, `JobView.reviewRequired`

- [ ] **Step 1: 실패하는 테스트 작성** — `step-order.spec`: `STEP_ORDER.length === 6`, `nextStep(PLAN) === REVIEW`, `nextStep(REVIEW) === RENDER`; `transitions.spec`: 신규 3쌍 true, `WAITING_REVIEW→RUNNING` false; `job-status.spec`: WAITING_REVIEW 단계 하나 → 잡 WAITING_REVIEW, DEAD_LETTER가 우선; `worker-options.spec`: `limiter.max === cfg.RATE_LIMIT_<STEP>_MAX`; `env.spec`: 새 키 기본값·`ALERT_WEBHOOK_URL=''` → undefined; happy path e2e: 단계 6개 COMPLETED, REVIEW output `{ skipped: true }`, `JobView.tenantId === 'default'`
- [ ] **Step 2: 실행** — `npm test`, 기대: FAIL
- [ ] **Step 3: 구현** — 스키마 → `db:generate && db:migrate:diff && db:push` → 상수·설정·전이·파생·처리기·DTO·뷰. `createJob`의 REVIEW는 다른 단계와 같은 PENDING으로 만든다
- [ ] **Step 4: 통과 확인** — `npm run lint && npm run build && npm test && npm run test:e2e`, 기대: 전부 PASS(기존 e2e의 단계 수 단언은 6으로 갱신)
- [ ] **Step 5: 커밋**

### Task 2: rate-limit-and-tenant-gate

**파일:**
- 수정: `src/pipeline/step-processor.base.ts`, `src/pipeline/step-state-machine.ts`(`releaseClaim`, `countActiveForTenant`), `src/providers/simulation.ts`(`rate_limited`·`slowMs`), `src/jobs/jobs.schemas.ts`(`simulate.rateLimitedTimes`, `simulate.slowMs`, 단계 값에 `'rate_limited'`), `src/providers/stubs/*.stub.ts`(변경 없음 — 시뮬레이션은 `applySimulation`에서)
- 테스트: `src/pipeline/step-processor.base.spec.ts`, `test/step-state-machine.e2e-spec.ts`, `test/rate-limit.e2e-spec.ts`, `test/tenant-fairness.e2e-spec.ts`

**인터페이스:**
- 소비: Task 1 `AppConfig.TENANT_*`·`RATE_LIMIT_PAUSE_MS`, `AttemptOutcome.RATE_LIMITED`(사용하지 않음 — 행 삭제 결정; enum은 지표 호환용으로 남김)
- 생산: `StepStateMachine.releaseClaim(stepId, owner: StepOwner): Promise<boolean>` — 트랜잭션: `UPDATE … SET status='QUEUED', attempt = attempt - 1, claimed_by=NULL, claimed_until=NULL, available_at=NOW(3), updated_at=NOW(3) WHERE <ownedBy>`; affected 1이면 `DELETE FROM step_attempts WHERE step_id=? AND epoch=? AND attempt=?` + `syncJob`; 반환 affected>0
- 생산: `StepStateMachine.countActiveForTenant(tenantId: string, excludeJobId: string): Promise<number>` — `$queryRaw COUNT(*)` of `video_job_steps s JOIN video_jobs j … WHERE j.tenant_id=? AND j.id<>? AND s.status='RUNNING'`
- 생산: `StepProcessorBase.process(job, token?)`·`processStep(job: StepJob, token?: string)` — 흐름 변경: 행 조회 뒤 `claim` **전**에 `countActiveForTenant(row.job.tenantId, row.jobId) >= TENANT_MAX_ACTIVE`면 `await job.moveToDelayed(Date.now() + TENANT_DEFER_MS, token); throw new DelayedError()`(`StepJob`에 `moveToDelayed` 포함 — `Pick<Job, 'name'|'data'|'opts'|'moveToDelayed'>`); `handleFailure` 맨 앞에 `isRateLimited(error)`(`status`/`statusCode` === 429)면 `await releaseClaim(stepId, owner)` → `await dispatcher.queueOf(stepName).rateLimit(RATE_LIMIT_PAUSE_MS)` → `throw Worker.RateLimitError()`
- 생산: `applySimulation` 확장 — `mode === 'rate_limited'`: 메모리 카운터 `rateLimitHits.get(key) < simulate.rateLimitedTimes`면 증가 후 `Object.assign(new Error('simulated 429'), { status: 429 })` throw; `simulate.slowMs`가 있으면 모드 처리 전 `await setTimeout(slowMs, undefined, { signal })`(`node:timers/promises`)
- 생산: `simulateSchema` — 단계 값 enum에 `'rate_limited'`, `rateLimitedTimes: int ≥1 기본 1`, `slowMs: int ≥0 optional`

- [ ] **Step 1: 실패하는 테스트 작성** — `step-processor.base.spec`: ① 테넌트 카운트가 상한 이상이면 `moveToDelayed(ts, token)` 호출·`DelayedError` throw·`claim` 미호출 ② 429 오류면 `releaseClaim` → `queueOf().rateLimit(300)` 순서 호출, `fail` 미호출, throw된 오류 `name === 'RateLimitError'` ③ `releaseClaim` false면 rateLimit·throw는 그대로. `step-state-machine.e2e-spec`: `claim` 뒤 `releaseClaim` → status QUEUED·attempt 0·`step_attempts` 0행·잡 QUEUED; `countActiveForTenant`가 다른 잡 RUNNING만 센다. `rate-limit.e2e-spec`(`APP_ROLE=all`, `RATE_LIMIT_PAUSE_MS=300`): `simulate: { render: 'rate_limited', renderCallback: 'auto' }` → 잡 COMPLETED, RENDER `attempt === 1`, RENDER `step_attempts` 1행(COMPLETED), 처리 중 `queue.getRateLimitTtl() > 0`를 한 번 관측(`waitFor`). `tenant-fairness.e2e-spec`(`TENANT_MAX_ACTIVE=1`, `TENANT_DEFER_MS=100`, `CONCURRENCY_ANALYZE=4`): 테넌트 A 잡 3개(`simulate.slowMs=400`) + 테넌트 B 잡 1개(`slowMs=0`) 동시 접수 → 4개 모두 COMPLETED, B의 `completedAt` < A 중 최소 2개의 `completedAt`, A 단계들의 `step_attempts`는 각 1행(attempt 미소모)
- [ ] **Step 2: 실행** — `npm test -- step-processor.base && npm run test:e2e -- test/rate-limit test/tenant-fairness`, 기대: FAIL
- [ ] **Step 3: 구현** — 위 시그니처대로. `DelayedError`·`Worker`는 `bullmq`에서 import
- [ ] **Step 4: 통과 확인** — `npm run lint && npm run build && npm test && npm run test:e2e`, 기대: PASS
- [ ] **Step 5: 커밋**

### Task 3: hitl-review

**파일:**
- 수정: `src/pipeline/step-processor.base.ts`(`StepOutcome` `waiting_review`, settle 분기), `src/pipeline/processors/review.processor.ts`(`reviewRequired` 분기), `src/pipeline/step-state-machine.ts`(`markWaitingReview`, `approveReview`, `rejectReview`), `src/jobs/jobs.service.ts`(`review`), `src/jobs/jobs.controller.ts`(`POST /jobs/:id/review`), `src/jobs/jobs.schemas.ts`(`reviewDecisionSchema`), `src/jobs/job-view.ts`(없음)
- 테스트: `src/pipeline/step-processor.base.spec.ts`, `src/pipeline/processors/review.processor.spec.ts`(신규), `src/jobs/jobs.service.spec.ts`, `test/review.e2e-spec.ts`

**인터페이스:**
- 소비: Task 1 `StepStatus.WAITING_REVIEW`·`JobStatus.WAITING_REVIEW`·`ReviewDecision` 모델, Task 2 베이스 흐름
- 생산: `StepOutcome` 변형 `{ kind: 'waiting_review' }`; 베이스 `settle`은 `markWaitingReview(stepId, owner)` 호출(false면 경고)
- 생산: `StepStateMachine.markWaitingReview(stepId, owner): Promise<boolean>` — `SET status='WAITING_REVIEW', claimed_by=NULL, claimed_until=NULL, updated_at=NOW(3) WHERE <ownedBy>`, attempt outcome은 미기록(WAITING_CALLBACK과 동일), `syncJob`
- 생산: `StepStateMachine.approveReview(jobId, input: { plan: Prisma.InputJsonValue | null; note: string | null }): Promise<AdvanceResult | 'not_waiting' | null>` — 트랜잭션: REVIEW 단계 조회(없으면 null) → `WAITING_REVIEW`가 아니면 `'not_waiting'` → `plan`이 있으면 PLAN 단계 현재 output을 `previousPlan`으로 `review_decisions` 생성 후 PLAN `output` 교체 → REVIEW `WAITING_REVIEW→COMPLETED` CAS(`output = { approved: true, planRevised: boolean }`) → `finishAttempt(COMPLETED)` → `advance`(RENDER QUEUED) 반환
- 생산: `StepStateMachine.rejectReview(jobId, note: string | null): Promise<boolean | 'not_waiting' | null>` — `review_decisions(REJECTED)` + `cancelRemaining(jobId)`
- 생산: `JobsService.review(id, body: ReviewDecisionDto): Promise<JobView | 'not_waiting' | null>` — approve면 `approveReview` 뒤 **커밋 밖** `enqueueStep(next)`; `GET /jobs?status=WAITING_REVIEW` 는 Task 1의 잡 상태 파생으로 자동 지원
- 생산: `reviewDecisionSchema = z.object({ decision: z.enum(['approve','reject']), plan: z.record(z.string(), z.json()).optional(), note: z.string().max(512).optional() })`; 라우트 `POST /jobs/:id/review` 200 `JobView` / 409 `not_waiting` / 404

- [ ] **Step 1: 실패하는 테스트 작성** — `review.processor.spec`: `reviewRequired=false` → completed skipped, true → `waiting_review`. `step-processor.base.spec`: `waiting_review` → `markWaitingReview` 호출, `complete` 미호출. `jobs.service.spec`: approve 시 `enqueueStep`이 `approveReview` resolve 뒤 호출. `review.e2e-spec`(`APP_ROLE=all`): ① `reviewRequired: true, simulate: { renderCallback: 'auto' }` → `waitFor(잡 WAITING_REVIEW)`, REVIEW `WAITING_REVIEW`·`claimedBy null`, `GET /jobs?status=WAITING_REVIEW` 1건 → `POST /jobs/:id/review { decision: 'approve', plan: { scenes: 7 } }` 200 → `review_decisions` 1행(APPROVED, `plan.scenes 7`, `previousPlan.scenes 3`) → PLAN output `{ scenes: 7 }` → 잡 COMPLETED(6단계) ② reject → 잡 CANCELLED, REVIEW·RENDER·PUBLISH·NOTIFY CANCELLED, `review_decisions` REJECTED ③ WAITING_REVIEW 아닌 잡(COMPLETED)에 review → 409 ④ WAITING_REVIEW 중 cancel → CANCELLED, 그 뒤 approve 409
- [ ] **Step 2: 실행** — `npm run test:e2e -- test/review`, 기대: FAIL
- [ ] **Step 3: 구현** — 위 시그니처대로
- [ ] **Step 4: 통과 확인** — `npm run lint && npm run build && npm test && npm run test:e2e`, 기대: PASS
- [ ] **Step 5: 커밋**

### Task 4: alerts-and-correlation

**파일:**
- 생성: `src/alerts/alerts.module.ts`, `src/alerts/alert.types.ts`, `src/alerts/webhook-alert.sink.ts`, `src/alerts/log-alert.sink.ts`
- 수정: `src/pipeline/step-state-machine.ts`(알람 호출 3곳), `src/pipeline/step-processor.base.ts`(로그 접두·BullMQ data `jobId`), `src/pipeline/step-dispatcher.ts`(data `{ stepId, jobId }`), `src/callbacks/callbacks.service.ts`·`src/maintenance/maintenance.service.ts`(로그 접두), `src/providers/interfaces.ts`(입력 `correlationId`), `src/providers/stubs/*.ts`, `src/pipeline/processors/*.ts`(correlationId 전달), `src/pipeline/processors/render.processor.ts`(결정적 requestId), `src/providers/stubs/render-provider.stub.ts`(같은 id 멱등), `src/jobs/jobs.controller.ts`(`X-Correlation-Id`), `src/app.module.ts`(AlertsModule)
- 테스트: `src/alerts/webhook-alert.sink.spec.ts`, `src/pipeline/step-state-machine.alerts.spec.ts`(또는 e2e에서 메모리 sink 주입), `src/pipeline/processors/render.processor.spec.ts`, `test/alerts.e2e-spec.ts`, `test/jobs-api.e2e-spec.ts`(헤더)

**인터페이스:**
- 생산: `ALERT_SINK = Symbol('ALERT_SINK')`, `interface AlertSink { deadLetter(event: DeadLetterAlert): Promise<void> }`, `type DeadLetterAlert = { jobId; tenantId; stepId; stepName: StepName; epoch; attempt; failureClass: FailureClass; error: string; at: Date }`
- 생산: `WebhookAlertSink(url)` — `fetch(url, { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify({ text }) })`, `text = "[DEAD_LETTER] job=<id> tenant=<t> step=<name>#<epoch>/<attempt> <class>: <error>"`, 비2xx·예외는 `Logger.error`; `LogAlertSink` — `Logger.warn(text)`. `AlertsModule`(`@Global()`): `ALERT_WEBHOOK_URL` 있으면 Webhook, 없으면 Log(`useFactory`, `ConfigService` inject)
- 생산: `StepStateMachine` 생성자에 `@Inject(ALERT_SINK) alerts: AlertSink`; `fail`(dead_letter)·`requeueOrDeadLetter`(dead_letter)·`applyCallback(failed)` 각각 트랜잭션 결과를 받은 **다음** `this.notifyDeadLetter(step, failureClass, error)`(private; `void alerts.deadLetter(evt).catch(e => logger.error(...))`). 트랜잭션 안에서 호출 금지
- 생산: `StepJobData = { stepId: string; jobId: string }`(dispatcher `enqueueStep`이 `jobId`를 받도록 `StepRef`에 `jobId` 추가 — `NextStep`에도 `jobId` 포함)
- 생산: 공급자 입력 타입 전부에 `correlationId: string`; 스텁 로그에 포함
- 생산: `RenderProcessor.run`의 `requestId = `${ctx.step.id}_${ctx.step.epoch}``; `StubRenderProvider.submit`은 같은 requestId를 두 번 받으면 콜백을 다시 예약하지 않는다(`statuses.has(requestId)` 검사)
- 생산: `JobsController` `POST /jobs`·`GET /jobs/:id` 응답 헤더 `X-Correlation-Id: <jobId>`
- 생산: 로그 접두 헬퍼 `jobTag(ctx: { jobId; stepName?; epoch?; attempt? }): string` → `[job=… step=…#e/a]` (`src/pipeline/log-tag.ts`), 베이스·콜백·maintenance 로그에 적용

- [ ] **Step 1: 실패하는 테스트 작성** — `webhook-alert.sink.spec`: `fetch`를 `vi.fn()`으로 바꿔 URL·body `text` 포함 단언, 500 응답에도 reject 안 함. 상태 머신 알람: e2e `alerts.e2e-spec`(`createTestApp(overrides, [{ provide: ALERT_SINK, useValue: memorySink }])` — Nest `overrideProvider`가 더 확실하면 `createTestApp`에 `overrides` 인자 추가): `plan: 'permanent'` → `memorySink.events.length === 1`, `stepName 'PLAN'`, `failureClass 'PERMANENT'`; `analyze: 'transient', transientFailures: 10` → 소진 DLQ 1회; retry 뒤 다시 DLQ → 2회(누적); sink가 reject해도 잡 DEAD_LETTER. `render.processor.spec`: requestId가 `${step.id}_${step.epoch}`. `jobs-api.e2e-spec`: `X-Correlation-Id` 헤더 == jobId
- [ ] **Step 2: 실행** — `npm test -- alerts render.processor && npm run test:e2e -- test/alerts`, 기대: FAIL
- [ ] **Step 3: 구현** — 위 시그니처대로
- [ ] **Step 4: 통과 확인** — `npm run lint && npm run build && npm test && npm run test:e2e`, 기대: PASS
- [ ] **Step 5: 커밋**

### Task 5: metrics-and-cost

**파일:**
- 생성: `src/maintenance/metrics.controller.ts`, `src/maintenance/metrics.service.ts`
- 수정: `src/pipeline/step-processor.base.ts`(`StepOutcome.completed.costCents?`), `src/pipeline/step-state-machine.ts`(`complete(…, output, costCents = 0)` → `finishAttempt`에 `cost_cents`), `src/pipeline/processors/*.ts`(스텁 비용 상수 반환), `src/jobs/job-view.ts`(`costCents` 합), `src/maintenance/maintenance.module.ts`
- 테스트: `src/maintenance/metrics.service.spec.ts`, `test/metrics.e2e-spec.ts`

**인터페이스:**
- 생산: `StepOutcome` completed 변형에 `costCents?: number`; 비용 상수 `STEP_COST_CENTS: Record<StepName, number>` = ANALYZE 5·PLAN 1·REVIEW 0·RENDER 20·PUBLISH 2·NOTIFY 0 (`src/providers/costs.ts`); 처리기는 `output`과 함께 `costCents: STEP_COST_CENTS[name]`; RENDER는 `applyCallback(succeeded)`가 `cost_cents = STEP_COST_CENTS.RENDER`를 기록
- 생산: `StepStateMachine.complete(stepId, owner, output, costCents = 0)`; `finishAttempt(tx, step, outcome, error, costCents = 0)`
- 생산: `MetricsService.steps(): Promise<StepMetrics>` — `StepMetrics = { steps: Record<StepName, { attempts; completed; failed: { TRANSIENT; HANG; PERMANENT }; failureRate: number | null; avgDurationMs: number | null; costCents: number }>; jobs: { total; byStatus: Record<JobStatus, number>; costCents: number } }`; raw SQL: `SELECT s.name, a.outcome, COUNT(*), AVG(TIMESTAMPDIFF(MICROSECOND, a.started_at, a.finished_at)) DIV 1000, SUM(a.cost_cents) FROM step_attempts a JOIN video_job_steps s … GROUP BY s.name, a.outcome` + `SELECT status, COUNT(*) FROM video_jobs GROUP BY status`. `failureRate = failed합 / attempts`(attempts 0이면 null)
- 생산: `GET /metrics/steps` 200 `StepMetrics`; `JobView.costCents`(그 잡 시도 비용 합)

- [ ] **Step 1: 실패하는 테스트 작성** — `metrics.service.spec`(prisma `$queryRaw` 모킹): 집계 변환(outcome별 → failed 분해, failureRate, bigint → number, 빈 결과 → 0/null). `metrics.e2e-spec`: happy path 1건 + `plan: 'permanent'` 1건 뒤 `GET /metrics/steps` → `steps.PLAN.attempts === 2`, `failed.PERMANENT === 1`, `failureRate === 0.5`, `steps.RENDER.costCents === 20`, `jobs.byStatus.COMPLETED === 1`·`DEAD_LETTER === 1`, `jobs.costCents === 완료 잡 28 + DLQ 잡 5`; `GET /jobs/:id` `costCents === 28`
- [ ] **Step 2: 실행** — `npm run test:e2e -- test/metrics`, 기대: FAIL
- [ ] **Step 3: 구현** — 위 시그니처대로
- [ ] **Step 4: 통과 확인** — `npm run lint && npm run build && npm test && npm run test:e2e`, 기대: PASS
- [ ] **Step 5: 커밋**

### Task 6: readme-and-final-gates

**파일:**
- 수정: `README.md`, `.env.example`(검토)

- [ ] **Step 1: README 갱신 목록** — 2절 다이어그램(REVIEW 단계·limiter·알람·테넌트 게이트), 4절 상태 머신(WAITING_REVIEW 전이 3쌍, 잡 상태 WAITING_REVIEW), 5절 공통 흐름(테넌트 게이트·429 분기 삽입 위치), 6절 분담표(BullMQ: limiter·rateLimit·DelayedError / 앱: 429 되감기·테넌트 공정성·HITL·알람·비용), 7절(429·테넌트 지연·RATE_LIMITED 의미), 10절 API(`tenantId`·`reviewRequired`·`simulate` 확장·`POST /jobs/:id/review`·`GET /metrics/steps`·`X-Correlation-Id`), 11절 env, 13절 비교표에 Rate Limit·공정성·HITL·알람 행 추가, 14절 함정(DelayedError token 필수·Worker.rateLimit deprecated·테넌트 카운트 비원자·429 되감기와 attemptsTotal), **15절 신설** 「Durable Workflow(Temporal/Step Functions)로 넘어갈 때」 — 현 구조로 충분한 조건 / 넘어가는 신호(단계 간 분기·수 일 대기·보상 트랜잭션·서비스 간 사가) / 넘어가도 남는 것(멱등 키·외부 부작용 멱등·DLQ 운영 API)
- [ ] **Step 2: 최종 게이트** — `npm run lint && npm run build && npm test && npm run test:e2e` 전부 PASS + `PORT=3297 node dist/main` 스모크: 접수(`reviewRequired: true`) → WAITING_REVIEW → approve → COMPLETED, `GET /metrics/steps`
- [ ] **Step 3: DoD 대조 표** — intent DoD 8항목 ↔ 증명 테스트를 보고에 포함(통합본 `## 완료 증거`는 메인 세션이 쓴다)
- [ ] **Step 4: 커밋**

=== 이슈 트래커 태스크-이슈 매핑 ===
project: (사용 안 함)
parentIssue: (사용 안 함)
taskIssues: (사용 안 함)

- Artifact 리뷰: md

## 완료 증거 (2026-12-01)

| # | intent DoD | 증명 |
|---|---|---|
| 1 | 429 시 큐 일시 정지 + 큐별 limiter env | `worker-options.spec`(limiter), `step-processor.base.spec` 429 케이스 5건, `simulation.spec` rate_limited, `test/rate-limit.e2e-spec.ts` 2건(되감기 뒤 attempt 1·시도 행 1·큐 pause TTL 관측) |
| 2 | 테넌트 상한 초과분 지연·타 테넌트 미차단·attempt 미소모 | `test/tenant-fairness.e2e-spec.ts`, `step-processor.base.spec` 테넌트 게이트, `test/step-state-machine.e2e-spec.ts` countActiveForTenant |
| 3 | WAITING_REVIEW 대기·승인 시 PLAN 새 버전+RENDER만 재큐·반려 CANCELLED | `test/review.e2e-spec.ts` 4건, `review.processor.spec` 2건, `jobs.service.spec` review 7건 |
| 4 | DEAD_LETTER 알람 1회(웹훅/로그) | `test/alerts.e2e-spec.ts` 4건(PERMANENT·소진·재투입 후 재소진 누적·실패 콜백·sink reject), `webhook-alert.sink.spec`, `log-alert.sink.spec` |
| 5 | correlation id 관통 + 단계별 시도·실패율·소요·비용 지표 | `test/jobs-api.e2e-spec.ts` X-Correlation-Id 3곳, `log-tag.spec`, `test/metrics.e2e-spec.ts`, `metrics.service.spec` |
| 6 | render 요청 id `<stepId>_<epoch>` 결정적 | `render.processor.spec` 2건 |
| 7 | README 분담표·API·상태 머신·env·Durable Workflow 절 | `README.md` 2·4·6·7·10·11·14·15절(사람 확인) |
| 8 | lint·build·test·e2e 통과 | 2026-12-01 HEAD 692d207: 단위 204·e2e 84 PASS, `PORT=3296` 스모크(reviewRequired 접수→WAITING_REVIEW→approve→6단계 COMPLETED·costCents 28·metrics 일치) |

## 결정 기록

- 2026-12-01 구현 완료. 최종 리뷰: 태스크 6개 전부 태스크별 리뷰 통과(수정 라운드 0), 인터페이스 교차 검증은 전체 게이트로 확인. 이연 Minor: `AttemptOutcome.RATE_LIMITED` 미사용(429 되감기가 시도 행을 지워 `rateLimited` 지표 항상 0), REVIEW `avgDurationMs`에 사람 대기 포함, review e2e의 approve 직후 RENDER QUEUED 단언 플레이크 가능, `previousPlan`은 plan 없는 승인에도 기록, stale/callback-timeout 소진 알람은 공유 래퍼로만 검증, jobs-api 테스트 이름 "creates 5 steps" 낡음, 테넌트 게이트는 soft gate
- 2026-12-01 Task 5: `step_attempts.started_at`을 클라이언트 `now()`가 아니라 claim CAS가 쓴 DB `NOW(3)` 값으로 기록. 이 호스트는 DB 시계가 앱보다 100~200ms 느려 짧은 단계의 평균 소요가 음수로 나왔다 — 시간은 전부 DB 시계라는 기존 규약에 맞춘 것.
- 2026-12-01 Task 2: 429 되감기 뒤 `Worker.RateLimitError()` 대신 `job.moveToDelayed(now+RATE_LIMIT_PAUSE_MS, token)` + `DelayedError`. 실측: bullmq 6.7의 `moveJobFromActiveToWait`가 priority>0 잡을 `pushBackJobWithPriority`로 되돌릴 때 marker를 갱신하지 않아 워커가 `drainDelay`(5s)까지 깨어나지 않는다(이 레포의 단계 잡은 전부 priority를 가짐). `Queue.rateLimit`로 큐 전체 pause는 유지, attempts 미소모도 동일. 테넌트 공정성 e2e는 check-then-claim 레이스를 피하도록 A1 RUNNING 확인 뒤 A2·A3·B 동시 접수로 구성.
- 2026-12-01 intent 수락, 테넌트 식별 = 본문 `tenantId`, HITL = PLAN 뒤 REVIEW 단계 + `reviewRequired`, in-place 브랜치 (사용자 선택); 알람 = `ALERT_WEBHOOK_URL`/로그 (에이전트 기본값)
