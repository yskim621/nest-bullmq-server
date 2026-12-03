# 4. 공통 처리 로직과 추상화

## 4.1 단계 처리기 템플릿 — `StepProcessorBase`

`src/pipeline/step-processor.base.ts`. 여섯 처리기는 이 추상 클래스를 상속해 `stepName`과 `run(ctx)`만 구현한다. 공통 절차는 베이스가 템플릿 메서드로 고정한다.

```
processStep(job, token)
 ├ 잡 이름·jobId 형식 검사 ............ UnrecoverableError
 ├ loadCurrentRow .................... 행 없음·epoch 불일치 → no-op
 ├ gateTenant ........................ 테넌트 상한 초과 → defer(DelayedError)
 ├ stateMachine.claim ................ CAS 실패 → no-op
 ├ startHeartbeat .................... lease 연장 타이머
 ├ isJobCancelled .................... 취소됨 → no-op
 ├ execute ........................... AbortSignal.timeout → applySimulation → run(ctx)
 ├ settle ............................ completed / waiting_callback / waiting_review 정착
 └ handleFailure ..................... 429 되감기 → classifyFailure → fail → 재throw/Unrecoverable
```

### `run(ctx)` 계약

| 입력 `StepContext` | 의미 |
| --- | --- |
| `job`, `step` | 접수 행과 claim 직후의 단계 행(attempt·epoch 반영) |
| `attempt`, `attemptsTotal` | 이번 epoch의 시도 번호, 모든 epoch 누계 |
| `simulate` | 파싱된 시뮬레이션 옵션(렌더 스텁이 콜백 모드를 읽는다) |
| `signal` | `STEP_TIMEOUT_MS` AbortSignal. 외부 호출에 그대로 넘긴다 |
| `correlationId` | = jobId. 외부 공급자 입력에 항상 포함 |

| 반환 `StepOutcome` | 베이스가 하는 일 |
| --- | --- |
| `{ kind: 'completed', output, costCents? }` | `complete` 트랜잭션(COMPLETED + 비용 + 다음 단계 QUEUED) → 커밋 뒤 `enqueueStep(next)`. `costCents` 생략 시 `STEP_COST_CENTS[stepName]` |
| `{ kind: 'waiting_callback', externalRequestId, afterCommit }` | `markWaitingCallback` 커밋 **뒤** `afterCommit(signal)` 호출. 실패해도 fail 경로로 보내지 않는다 |
| `{ kind: 'waiting_review' }` | `markWaitingReview`로 소유권을 풀고 멈춘다 |

처리기 본문은 시뮬레이션·타임아웃·claim·heartbeat·재시도·비용을 모른다. 실패는 그냥 throw하면 된다.

### 의존성 묶음 `StepProcessorDeps`

`src/pipeline/step-processor.deps.ts`. Prisma·상태 머신·디스패처·설정 네 가지를 한 Injectable로 묶는다. 베이스 생성자는 이 하나만 받으므로, 추가 의존성이 있는 처리기도 생성자에 `deps`와 자기 것만 선언한다.

```ts
@StepProcessor(StepName.PUBLISH)
export class PublishProcessor extends StepProcessorBase {
  readonly stepName = StepName.PUBLISH;
  constructor(deps: StepProcessorDeps, @Inject(PUBLISH_PLATFORM) private readonly platform: PublishPlatform) {
    super(deps);
  }
  async run(ctx: StepContext): Promise<StepOutcome> { /* 공급자 호출 → { kind: 'completed', output } */ }
}
```

### 데코레이터 `@StepProcessor(step)`

`src/pipeline/step-processor.decorator.ts`. `@Processor(queueNameOf(step), workerOptionsFor(step, loadConfig(process.env)))`를 감싼다. 큐 이름·동시성·레이트리밋·백오프 전략이 단계 이름 하나로 결정되므로 처리기 파일마다 설정 키를 나열하지 않는다. 데코레이터는 import 시점에 평가되어 `process.env`를 직접 읽는다(Nest DI보다 먼저 실행되기 때문).

### 새 단계를 추가할 때

1. `prisma/schema.prisma`의 `StepName` enum + 마이그레이션, `npm run db:generate`
2. `queue/queue.constants.ts` `QUEUE_NAMES`·`STEP_QUEUES`, `pipeline/step-order.ts` `STEP_ORDER`(순서)
3. `config/env.ts`의 `CONCURRENCY_`·`ATTEMPTS_`·`RATE_LIMIT_*` 키 3종, `.env.example`
4. `providers/costs.ts` 단가, `providers/simulation.ts`·`jobs/jobs.schemas.ts`의 시뮬레이션 키
5. `pipeline/processors/<name>.processor.ts` 작성 후 `pipeline.module.ts` `STEP_PROCESSORS`에 등록
6. `StepDispatcher` 생성자의 `@InjectQueue` 한 줄

`Record<StepName, …>` 타입 상수(`STEP_COST_CENTS`, `SIMULATE_KEY`, `StepDispatcher.queues`, `MetricsService.emptySteps`, `MaintenanceService.stats`)는 enum이 늘면 컴파일 오류로 빠진 곳을 알려 준다.

## 4.2 상태 전이의 공통 골격 — `StepStateMachine`

`src/pipeline/step-state-machine.ts`. 모든 전이는 READ COMMITTED 트랜잭션 안의 조건부 UPDATE(CAS)다. 트랜잭션 안에서는 Redis·외부 호출을 하지 않는다.

| 공통 요소 | 역할 |
| --- | --- |
| `TX_OPTIONS` | `isolationLevel: ReadCommitted` 고정 |
| `ownedBy(stepId, owner)` | `id = ? AND status = RUNNING AND claimed_by = ? AND attempt = ?` — 워커가 소유한 행만 바꾸는 가드. heartbeat·complete·fail·markWaiting*·releaseClaim이 공유 |
| `CLEAR_CLAIM`, `CLEAR_FAILURE` | `claimed_by/claimed_until = NULL`, `failure_class/last_error = NULL` SQL 조각 |
| `markCompleted(tx, guard, output)` | COMPLETED UPDATE. 워커 완료(`ownedBy` 가드)와 콜백 적용(`WAITING_CALLBACK` 가드)이 같은 문장을 쓴다 |
| `markDeadLetter(tx, step, guard, class, error)` | DEAD_LETTER UPDATE + 시도 종료 + 잡 상태 재계산 + 알람 페이로드 반환. `fail`·`applyCallback(failed)`·`requeueOrDeadLetter`가 공유 |
| `advance(tx, step)` | 다음 단계 PENDING→QUEUED, 잡 상태 재계산, `NextStep` 반환. 완료·콜백 성공·검수 승인이 공유 |
| `requeueOrDeadLetter(tx, step, guard, class, error)` | epoch+1 재큐 또는 DLQ. stale lease·콜백 타임아웃이 공유 |
| `syncJob(tx, jobId, forced?)` | 단계 상태 배열로 `deriveJobStatus` → `video_jobs.status/current_step/completed_at` 갱신. 모든 전이의 끝에서 호출 |
| `finishAttempt(tx, step, outcome, error, cost)` | 열린 시도 행을 닫는다 |
| `withDeadLetterAlert(run)` | 트랜잭션 결과 `{ result, alert? }`를 받아 커밋 **뒤** 알람을 보낸다 |
| `cancelRemaining(tx, jobId)` | 비종결 단계 전부 CANCELLED + 잡 CANCELLED |

affected rows가 "변경된 행"이 아니라 "매칭된 행"이므로(README 14절) 모든 CAS는 항상 바뀌는 컬럼(`updated_at = NOW(3)` 등)을 포함한다. 시간 비교는 전부 DB `NOW(3)`다.

## 4.3 Redis 전달의 단일 창구 — `StepDispatcher`

`src/pipeline/step-dispatcher.ts`. 큐에 잡을 넣는 코드는 여기뿐이다.

| 메서드 | 잡 | jobId |
| --- | --- | --- |
| `enqueueStep(step, priority)` | 단계 큐의 `step` | `<stepId>_<epoch>` |
| `enqueueCallbackApply(providerRequestId)` | render 큐의 `apply-callback` | `cb_<providerRequestId>` |
| `removeStepJob(step)` | QUEUED 단계 취소 때 제거 | — |
| `queueOf(stepName)` | `Queue` 인스턴스(`rateLimit`, `getJob`용) | — |

공통 `add`가 `attempts = ATTEMPTS_<STEP>`, `backoff: custom`을 붙이고, 실패는 경고 로그로 삼킨다. 커밋 뒤 add가 실패해도 단계 행(outbox)이 남아 `reconcile`이 다시 넣기 때문이다. jobId 규칙은 `pipeline/job-id.ts`에만 있다.

## 4.4 외부 연동 추상화 — `providers/interfaces.ts`

| 토큰 | 인터페이스 | 스텁 | 교체 방법 |
| --- | --- | --- | --- |
| `LLM_ANALYZER` | `analyze(input, signal)` | `StubLlmAnalyzer` | `ProvidersModule`의 `useClass` 교체 |
| `RENDER_PROVIDER` | `submit(input, signal)`, `getStatus(id) → RenderResult` | `StubRenderProvider` | 같음. `getStatus`는 `{ status: 'succeeded', outputUrl } \| { status: 'failed', error } \| { status: 'unknown' }`을 돌려 폴백이 결과를 그대로 적용한다 |
| `PUBLISH_PLATFORM` | `platform`, `publish(input, signal)` | `StubPublishPlatform` | 같음 |
| `WEBHOOK_SENDER` | `send(input, signal)` | `StubWebhookSender` | 같음 |
| `RENDER_CALLBACK_SINK` | `receive(payload)` | `CallbackService`(useExisting) | 스텁 렌더러가 자동 콜백을 보낼 때 HTTP 대신 직접 호출 |
| `ALERT_SINK` | `deadLetter(event)` | `LogAlertSink` / `WebhookAlertSink` | `AlertsModule` 팩토리(`ALERT_WEBHOOK_URL`) |

모든 입력에 `correlationId`와 `AbortSignal`이 들어간다. 공급자는 429를 `status`/`statusCode`로 노출하면 되감기 대상이 된다.

## 4.5 API 공통 요소

| 요소 | 위치 | 역할 |
| --- | --- | --- |
| zod 스키마 + `StandardSchemaValidationPipe` | `jobs/jobs.schemas.ts`, `callbacks/callbacks.schemas.ts` | 본문·쿼리 검증과 DTO 타입 추론(`z.infer`) |
| `@IdempotencyKey()` | `common/http/idempotency-key.decorator.ts` | 헤더 검증 후 문자열 주입, 실패 시 `IDEMPOTENCY_KEY_REQUIRED` |
| `DomainError` + `ApiExceptionFilter` | `common/errors/` | 서비스 예외 → `{ statusCode, code, message, details? }` |
| `requestFingerprint` | `jobs/request-fingerprint.ts` | 키 정렬 canonical JSON의 sha256 |
| View 매퍼 | `jobs/job-view.ts` | Prisma 행 → API 응답 형태 |

## 4.6 공통 유틸

| 함수 | 위치 | 용도 |
| --- | --- | --- |
| `messageOf(error)` | `common/error-message.ts` | `Error.message` 또는 `String(error)`. 모든 로그 문장이 사용 |
| `jobTag`, `callbackTag` | `pipeline/log-tag.ts` | `[job=<id> step=<NAME>#<epoch>/<attempt>]`, `[cb=<id>]` 로그 접두 |
| `buildStepJobId`, `parseStepJobId`, `buildCallbackJobId` | `pipeline/job-id.ts` | Redis jobId 규칙 |
| `computeBackoffMs` | `pipeline/backoff.ts` | full-jitter 지수 백오프. 상태 머신과 BullMQ 전략이 같은 함수 |
| `classifyFailure`, `isRateLimited` | `pipeline/failure-classifier.ts` | 3.2절 |
| `deriveJobStatus` | `jobs/job-status.ts` | 단계 상태 → 잡 상태 |
| `isTransitionAllowed` | `pipeline/transitions.ts` | 허용 전이표(문서·테스트용 정본) |
| `applySimulation` | `providers/simulation.ts` | 시뮬레이션 실패 주입 |
| `workerOptionsFor` | `queue/worker-options.ts` | 단계별 동시성·limiter·백오프 전략 |

## 4.7 확장 포인트 요약

| 하고 싶은 일 | 손대는 곳 |
| --- | --- |
| 단계 추가 | 4.1 "새 단계를 추가할 때" |
| 실제 공급자 연결 | `providers/`에 구현 추가, `ProvidersModule`에서 토큰 바인딩 교체 |
| 알람 채널 추가 | `AlertSink` 구현 + `AlertsModule` 팩토리 분기 |
| API 에러 코드 추가 | `ERROR_CODES`에 코드·HTTP 추가 후 서비스에서 `new DomainError(code, message)` |
| 유지보수 작업 추가 | `JOB_NAMES`에 이름, `MaintenanceScheduler.onApplicationBootstrap`에 주기, `MaintenanceProcessor.process` switch에 분기, `MaintenanceService`에 구현 |
| 실패 분류 규칙 추가 | `classifyFailure`의 판정 순서에 조건 삽입(먼저 맞는 규칙이 이기므로 위치가 의미) |
