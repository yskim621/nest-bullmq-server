# nest-queue-api-server

NestJS 12 + MySQL(Prisma 7) + BullMQ로 만든 비동기 잡 플랫폼 레퍼런스 구현.
"큐 라이브러리가 해 주는 것"과 "애플리케이션이 직접 설계해야 하는 몫"을 코드로 갈라 보여 주는 것이 목적이다.

## 목차

1. [개요](#1-개요)
2. [시스템 아키텍처](#2-시스템-아키텍처)
3. [데이터 모델](#3-데이터-모델)
4. [단계 상태 머신](#4-단계-상태-머신)
5. [처리기 공통 흐름](#5-처리기-공통-흐름)
6. [BullMQ / 애플리케이션 분담표](#6-bullmq--애플리케이션-분담표)
7. [실패 분류·백오프·DLQ](#7-실패-분류백오프dlq)
8. [Redis 유실 복구와 maintenance 4종](#8-redis-유실-복구와-maintenance-4종)
9. [외부 콜백 흐름](#9-외부-콜백-흐름)
10. [API](#10-api)
11. [환경 변수](#11-환경-변수)
12. [로컬 실행과 테스트](#12-로컬-실행과-테스트)
13. [3시스템 비교 요약](#13-3시스템-비교-요약)
14. [함정과 실측](#14-함정과-실측)

## 1. 개요

르몽(비즈몽) Backend Engineer 공고의 "Message Queue 기반 비동기 작업" 요구를 분석해, 그 서비스의 큐 구성을 **BullMQ(Redis) 전달 + RDB 상태 정본 + 단계별 큐 + 외부 콜백**으로 추론했다. 이 레포는 그 추론을 실제로 돌아가는 코드로 옮긴 학습·포트폴리오용 구현이다.

- 스택: Node 24, NestJS 12(ESM), TypeScript 6, Prisma 7(`@prisma/adapter-mariadb`), BullMQ 6(`@nestjs/bullmq`), MySQL 8, Redis, vitest, oxlint.
- 샘플 도메인: 영상 파이프라인 `ANALYZE → PLAN → RENDER → PUBLISH → NOTIFY`. RENDER는 외부 공급자에 요청을 내고 콜백을 기다리는 단계다.
- 외부 호출(LLM 분석·렌더 공급자·배포 플랫폼·웹훅)은 전부 `src/providers/stubs/`의 스텁이다. 접수 요청의 `simulate` 옵션으로 단계별 TRANSIENT·PERMANENT·HANG 실패와 콜백 유무를 재현한다.
- 설계 원칙: 상태의 정본은 MySQL이고, Redis(BullMQ)는 "이 단계를 지금 처리하라"는 전달 수단이다. Redis가 비워져도 MySQL의 단계 행만으로 큐를 다시 채울 수 있다.

## 2. 시스템 아키텍처

```mermaid
flowchart LR
  C[요청자] -->|POST /jobs<br/>Idempotency-Key| API[JobsController<br/>JobsService]
  API -->|트랜잭션: video_jobs 1행<br/>+ video_job_steps 5행| DB[(MySQL)]
  API -->|커밋 뒤 add<br/>jobId stepId_epoch| QA[[video-analyze]]
  QA --> PA[AnalyzeProcessor]
  PA -->|CAS 전이 → 커밋 → add| QP[[video-plan]]
  QP --> PP[PlanProcessor] --> QR[[video-render]]
  QR --> PR[RenderProcessor]
  PR -->|WAITING_CALLBACK<br/>+ external_request_id 커밋| DB
  PR -->|커밋 뒤 submit requestId| RP[StubRenderProvider]
  RP -. 콜백 .-> CB[POST /callbacks/render<br/>CallbackService]
  CB -->|callback_events INSERT| DB
  CB -->|apply-callback 잡<br/>jobId cb_requestId| QR
  PR -->|applyCallback CAS| DB
  PR --> QPB[[video-publish]] --> PPB[PublishProcessor] --> QN[[video-notify]] --> PN[NotifyProcessor]
  PN -->|webhook 스텁| W[StubWebhookSender]
  S[MaintenanceScheduler<br/>upsertJobScheduler ×4] --> QM[[video-maintenance]] --> M[MaintenanceProcessor<br/>MaintenanceService]
  M -->|reconcile / stale-lease /<br/>callback-timeout / retention| DB
  M -->|누락 잡 재발행| QA
  PA & PP & PR & PPB & PN -->|claim · heartbeat · complete · fail| DB
```

- 모든 상태 변경은 `StepStateMachine`(`src/pipeline/step-state-machine.ts`)이 MySQL 트랜잭션(READ COMMITTED) 안에서 조건부 UPDATE로 수행한다. 트랜잭션 안에서는 Redis·외부 호출을 하지 않는다.
- 큐 6개(`src/queue/queue.constants.ts`): 단계별 `video-analyze`·`video-plan`·`video-render`·`video-publish`·`video-notify`와 유지보수용 `video-maintenance`. 단계 잡 이름은 `step`, 콜백 적용 잡은 render 큐의 `apply-callback`.
- 역할 분리는 동적 모듈로 한다. `AppModule`이 `APP_ROLE`을 읽어 `PipelineModule.forRoot({ workers })`·`MaintenanceModule.forRoot({ workers })`에 넘기고, `workers`가 false면 처리기(`@Processor`)와 스케줄러를 등록하지 않는다. HTTP 컨트롤러는 어느 역할에서나 열린다. 코드상 `worker`와 `all`은 같고, `api`만 처리기를 뺀다.

## 3. 데이터 모델

`prisma/schema.prisma` 기준. 테이블 5개.

| 테이블 | 역할 | 핵심 컬럼 |
| --- | --- | --- |
| `video_jobs` | 접수 단위. 멱등 키와 요청 지문, 파생 상태를 가진다 | `idempotency_key`(UNIQUE), `request_fingerprint`(sha256), `status`, `current_step`, `priority`, `simulate`, `completed_at` |
| `video_job_steps` | 단계 행 = outbox. 큐에 들어가는 단위이자 소유권·재시도의 정본 | `(job_id, name)` UNIQUE, `status`, `attempt`, `max_attempts`, `epoch`, `claimed_by`, `claimed_until`, `available_at`, `failure_class`, `last_error`, `external_request_id`, `output` |
| `step_attempts` | 시도 이력. 한 claim마다 1행 | `step_id`, `attempt`, `epoch`, `worker_id`, `outcome`(COMPLETED/TRANSIENT/HANG/PERMANENT/CANCELLED), `error` |
| `callback_events` | 외부 콜백 수신 기록. 중복 수신 차단 | `provider_request_id`(UNIQUE), `payload`, `received_at`, `applied_at` |
| `platform_posts` | PUBLISH 단계의 외부 부작용 기록. 재시도 시 중복 게시 방지 | `(job_id, platform)` UNIQUE, `platform_post_id`(UNIQUE) |

```mermaid
erDiagram
  video_jobs ||--|{ video_job_steps : "steps (5행)"
  video_jobs ||--o{ platform_posts : "posts"
  video_job_steps ||--o{ step_attempts : "attempts"
  video_job_steps }o--o| callback_events : "external_request_id = provider_request_id (FK 없음)"

  video_jobs {
    string id PK
    string idempotency_key UK
    char64 request_fingerprint
    enum status "QUEUED RUNNING COMPLETED DEAD_LETTER CANCELLED"
    enum current_step
    int priority
    string source_url
    string title
    json options
    string callback_url
    json simulate
    json result
    datetime created_at
    datetime updated_at
    datetime completed_at
  }
  video_job_steps {
    string id PK
    string job_id FK
    enum name "ANALYZE PLAN RENDER PUBLISH NOTIFY"
    int seq
    enum status "PENDING QUEUED RUNNING WAITING_CALLBACK COMPLETED DEAD_LETTER CANCELLED"
    int attempt
    int max_attempts
    int epoch
    string claimed_by
    datetime claimed_until
    datetime available_at
    enum failure_class "TRANSIENT HANG PERMANENT"
    text last_error
    string external_request_id
    json output
    datetime started_at
    datetime finished_at
  }
  step_attempts {
    bigint id PK
    string step_id FK
    int attempt
    int epoch
    string worker_id
    datetime started_at
    datetime finished_at
    enum outcome
    text error
  }
  callback_events {
    string id PK
    string provider_request_id UK
    json payload
    datetime received_at
    datetime applied_at
  }
  platform_posts {
    string id PK
    string job_id FK
    string platform
    string platform_post_id UK
    datetime created_at
  }
```

인덱스: `video_job_steps(status, available_at)`·`(status, updated_at)`·`(external_request_id)`, `video_jobs(status, created_at)`. maintenance 스윕이 전부 `status + 시간` 조건으로 읽기 때문이다. 삭제는 `video_jobs` 기준 CASCADE.

## 4. 단계 상태 머신

```mermaid
stateDiagram-v2
  [*] --> PENDING : 접수 시 5행 생성
  PENDING --> QUEUED : 첫 단계는 접수 즉시,<br/>다음 단계는 이전 단계 complete 시
  QUEUED --> RUNNING : claim (CAS)
  RUNNING --> COMPLETED : complete
  RUNNING --> WAITING_CALLBACK : markWaitingCallback (RENDER)
  RUNNING --> QUEUED : fail → retry<br/>또는 stale lease (epoch+1)
  RUNNING --> DEAD_LETTER : fail → dead_letter
  WAITING_CALLBACK --> COMPLETED : applyCallback(succeeded)
  WAITING_CALLBACK --> QUEUED : 콜백 타임아웃, 상태 unknown (epoch+1)
  WAITING_CALLBACK --> DEAD_LETTER : applyCallback(failed)<br/>또는 타임아웃·attempts 소진
  DEAD_LETTER --> QUEUED : POST /dead-letters/:stepId/retry (epoch+1)
  PENDING --> CANCELLED : cancel / discard
  QUEUED --> CANCELLED : cancel / discard
  RUNNING --> CANCELLED : cancel / discard
  WAITING_CALLBACK --> CANCELLED : cancel / discard
  COMPLETED --> [*]
  CANCELLED --> [*]
```

허용 전이는 `src/pipeline/transitions.ts`의 표가 정본이다.

| from | to | 트리거 (`StepStateMachine` 메서드) |
| --- | --- | --- |
| PENDING | QUEUED | `createJob`(첫 단계), `advance`(이전 단계 complete) |
| QUEUED | RUNNING | `claim` |
| RUNNING | COMPLETED | `complete` |
| RUNNING | WAITING_CALLBACK | `markWaitingCallback` |
| RUNNING | QUEUED | `fail`(retry 결정), `requeueStale`(epoch+1) |
| RUNNING | DEAD_LETTER | `fail`(dead_letter 결정), `requeueStale`(attempts 소진) |
| WAITING_CALLBACK | COMPLETED | `applyCallback(succeeded)` |
| WAITING_CALLBACK | QUEUED | `requeueWaitingCallback`(epoch+1) |
| WAITING_CALLBACK | DEAD_LETTER | `applyCallback(failed)`, `requeueWaitingCallback`(attempts 소진) |
| DEAD_LETTER | QUEUED | `retryDeadLetter`(epoch+1, attempt=0) |
| 비종결 4종 | CANCELLED | `cancelJob`, `discardDeadLetter` |

세 가지 장치가 전이를 보호한다.

- **소유권 토큰** `claimed_by + attempt`: `claim`이 `attempt = attempt + 1`과 함께 `claimed_by`·`claimed_until`을 쓴다. 그 뒤 `heartbeat`·`complete`·`fail`·`markWaitingCallback`은 모두 `WHERE id = ? AND status = 'RUNNING' AND claimed_by = ? AND attempt = ?`로만 쓴다. lease가 끊겨 다른 워커가 같은 행을 다시 claim하면 `attempt`가 바뀌므로 옛 워커의 UPDATE는 affected 0이 되고, 처리기는 결과를 버린다.
- **epoch**: 큐 잡 하나는 `<stepId>_<epoch>`에 묶인다. DLQ 재투입·stale 회수·콜백 타임아웃 재큐잉은 `epoch`를 1 올리고 새 jobId로 add한다. 옛 epoch의 잡이 늦게 와도 처리기가 행의 `epoch`와 비교해 건너뛴다.
- **잡 상태 파생**(`src/jobs/job-status.ts`): `video_jobs.status`는 단계 행에서 계산한다. 하나라도 DEAD_LETTER면 `DEAD_LETTER` → 취소 플래그면 `CANCELLED` → 전부 COMPLETED면 `COMPLETED` → RUNNING/WAITING_CALLBACK이 있으면 `RUNNING` → 그 외 `QUEUED`. `current_step`은 아직 COMPLETED가 아닌 첫 단계. 상태 머신의 모든 쓰기 트랜잭션 끝에 `syncJob`이 다시 계산한다.

## 5. 처리기 공통 흐름

다섯 처리기는 `src/pipeline/step-processor.base.ts`의 `StepProcessorBase`(`WorkerHost` 상속)를 공유하고 `run(ctx)`만 구현한다. `processStep` 순서:

1. **잡 검증** — 잡 이름이 `step`이 아니거나 jobId가 `<stepId>_<epoch>` 꼴이 아니면 `UnrecoverableError`.
2. **epoch 비교** — 행을 읽어 `row.epoch !== parsed.epoch`면 낡은 잡으로 보고 조용히 끝낸다.
3. **claim CAS** — `StepStateMachine.claim(stepId, epoch, WORKER_ID)`. `QUEUED`이거나 `RUNNING인데 claimed_until < NOW(3)`인 행만 잡힌다. 실패 사유 `epoch`/`not_claimable`은 로그만 남기고 끝낸다. 성공하면 `step_attempts`에 1행 추가.
4. **heartbeat 시작** — `HEARTBEAT_MS`마다 `claimed_until = NOW(3) + LEASE_MS`를 소유권 조건으로 연장한다.
5. **취소 확인** — `isJobCancelled`가 참이면 run 없이 끝낸다(행은 이미 `cancelJob`이 CANCELLED로 바꿔 놓았다).
6. **run** — `AbortSignal.timeout(STEP_TIMEOUT_MS)`를 넘겨 실행하고, 시그널이 먼저 울리면 `HangError`로 reject한다. `applySimulation`이 `simulate` 옵션에 따라 여기서 실패를 주입한다.
7. **정착** — `kind: 'completed'`면 `complete(stepId, owner, output)`(COMPLETED + 다음 단계 PENDING→QUEUED + 잡 상태 재계산을 한 트랜잭션에서) → 커밋 뒤 `StepDispatcher.enqueueStep(next)`. `kind: 'waiting_callback'`이면 `markWaitingCallback(stepId, owner, externalRequestId)`을 먼저 커밋하고, 성공했을 때만 트랜잭션 밖에서 `afterCommit(signal)`로 공급자를 호출한다. `afterCommit`이 실패해도 행은 이미 WAITING_CALLBACK이므로 fail 경로로 보내지 않고 로그만 남긴다(콜백 타임아웃 폴백이 복구).
8. **실패 처리** — `classifyFailure(error)`로 TRANSIENT/HANG/PERMANENT를 정하고 `fail(stepId, owner, …)`이 RDB에서 retry/dead_letter를 결정한다. retry면 원래 에러를 rethrow해 BullMQ가 백오프 뒤 재시도하게 하고, dead_letter면 `UnrecoverableError`로 바꿔 BullMQ도 재시도를 멈추게 한다. 소유권을 잃어 `fail`이 null을 돌려주면 던지지 않고 끝낸다.

`finally`에서 heartbeat 타이머를 멈춘다. `RenderProcessor`만 `process`를 override해 같은 큐의 `apply-callback` 잡을 `CallbackService.apply`로 보낸다(9절).

## 6. BullMQ / 애플리케이션 분담표

| 관심사 | BullMQ가 맡는 것 | 애플리케이션이 설계한 것 | 코드 |
| --- | --- | --- | --- |
| 재시도 횟수 | `attempts`(큐별 `ATTEMPTS_<STEP>`) | 같은 값을 `video_job_steps.max_attempts`에 두고 **재시도 여부는 RDB가 결정**(`decideRetry`). BullMQ의 attempts는 안전망 | `step-dispatcher.ts`, `step-state-machine.ts` |
| 백오프 | `backoff: { type: 'custom' }` + 워커 `settings.backoffStrategy`로 실제 지연 | `computeBackoffMs` full jitter 산식과 `available_at` 기록 | `queue/worker-options.ts`, `pipeline/backoff.ts` |
| 즉시 포기 | `UnrecoverableError`를 던지면 재시도 없이 failed | PERMANENT 분류와 DEAD_LETTER 전이를 먼저 RDB에 기록한 뒤 던진다 | `step-processor.base.ts` |
| 지연·우선순위 | `delay`(백오프), `priority`(0~10, 접수 시 지정) | 우선순위 값은 `video_jobs.priority`가 정본, 재큐잉 때도 같은 값으로 add | `jobs.schemas.ts`, `step-state-machine.ts` |
| 동시성 | 워커 `concurrency`(큐별 `CONCURRENCY_<STEP>`) | — | `queue/worker-options.ts` |
| 중복 add 방지 | 커스텀 `jobId`(`<stepId>_<epoch>`, `cb_<requestId>`)가 같으면 add 무시 | jobId 설계와 epoch 증가로 "다시 넣어야 하는" 경우를 구분 | `pipeline/job-id.ts` |
| 멈춘 워커 회수 | stalled 감지 → 잡을 다시 waiting으로 | 그것과 별개로 RDB lease(`claimed_until`) + heartbeat + `recoverStaleLeases` 스윕. BullMQ 회수와 RDB 회수가 어긋나도 소유권 토큰·epoch가 정리 | `maintenance.service.ts` |
| 완료·실패 잡 정리 | `removeOnComplete {age: 3600}`, `removeOnFail {age: 86400}` | RDB 보관 7일 `purgeExpired` | `queue/queue.module.ts`, `maintenance.service.ts` |
| 반복 잡 | `upsertJobScheduler`(스케줄러 4종) | 각 스윕의 조건·동작 | `maintenance.scheduler.ts` |
| 상태 머신 | — | 7상태·전이 표·`syncJob` 파생 | `pipeline/transitions.ts`, `jobs/job-status.ts` |
| 실패 분류 | — | `classifyFailure`: TRANSIENT / HANG / PERMANENT | `pipeline/failure-classifier.ts` |
| DLQ 운영 | failed 목록만 제공 | `DEAD_LETTER` 행 + 조회·재투입·폐기 API | `jobs/dead-letters.controller.ts` |
| 접수 멱등 | — | `Idempotency-Key` UNIQUE + 요청 지문 비교(같은 키·다른 본문은 422) | `jobs/jobs.service.ts`, `jobs/request-fingerprint.ts` |
| 외부 부작용 멱등 | — | RENDER `external_request_id`, PUBLISH `platform_posts` upsert | `processors/render.processor.ts`, `processors/publish.processor.ts` |
| 콜백 vs 타임아웃 경합 | — | `WAITING_CALLBACK` 상태 조건부 UPDATE로 한쪽만 이긴다 | `step-state-machine.ts` `applyCallback`·`requeueWaitingCallback` |
| Redis 유실 복구 | — | 단계 행이 outbox. `reconcileQueued`가 Redis에 없는 QUEUED 행을 재발행 | `maintenance.service.ts` |
| 역할 분리 | `@nestjs/bullmq`의 `manualRegistration` 옵션 | 쓰지 않고 **동적 모듈** `PipelineModule.forRoot`·`MaintenanceModule.forRoot`로 처리기 등록 자체를 끈다. 제공자 목록이 역할별로 달라지는 것을 한 곳에서 읽을 수 있어서 | `app.module.ts`, `pipeline/pipeline.module.ts` |

## 7. 실패 분류·백오프·DLQ

**분류**(`src/pipeline/failure-classifier.ts`, 위에서부터 첫 일치):

| 조건 | 분류 |
| --- | --- |
| `PermanentError`, `ZodError` | PERMANENT |
| `HangError` | HANG |
| `TransientError` | TRANSIENT |
| `name === 'AbortError'` | HANG |
| `code`가 `P2002`·`P2003`(Prisma UNIQUE·FK 위반) | PERMANENT |
| `status`/`statusCode`가 400·404 | PERMANENT |
| 그 외 전부(네트워크 오류, 5xx, 429, 평범한 Error, 비-Error 값) | TRANSIENT |

**재시도 결정**(`StepStateMachine.decideRetry`): PERMANENT → 즉시 DEAD_LETTER. HANG → 같은 epoch에서 HANG 결과가 이미 2회면 DEAD_LETTER(`MAX_HANGS_PER_EPOCH = 2`, 세 번째 HANG에서 끊는다). 그 외 `attempt >= max_attempts`면 DEAD_LETTER, 아니면 QUEUED로 되돌리고 `available_at = NOW(3) + backoff`.

**백오프**(`computeBackoffMs`): `random() * min(BACKOFF_MAX_MS, BACKOFF_BASE_MS * 2^(attempt-1))`. 기본 base 1s·상한 60s → 상한이 1s, 2s, 4s, …로 커지고 그 안에서 균등 난수(full jitter). 실제 지연은 BullMQ 워커의 `backoffStrategy`가 수행하고, RDB의 `available_at`은 같은 산식으로 따로 뽑은 값이라 밀리초 단위로는 다를 수 있다.

**BullMQ attempts와 RDB max_attempts는 같은 값**(`ATTEMPTS_<STEP>`)이다. 결정은 RDB가 먼저 하고, 처리기가 retry면 rethrow·dead_letter면 `UnrecoverableError`를 던져 BullMQ 쪽 상태를 맞춘다.

**DLQ API** 3개(`src/jobs/dead-letters.controller.ts`):

- `GET /dead-letters` — `DEAD_LETTER` 단계 목록(취소된 잡의 것은 제외).
- `POST /dead-letters/:stepId/retry` — `epoch + 1`, `attempt = 0`, `failure_class`·`last_error` 초기화 뒤 QUEUED → 커밋 뒤 새 jobId로 add. 잡 상태는 다시 `QUEUED`.
- `POST /dead-letters/:stepId/discard` — 잡의 비종결 단계를 전부 CANCELLED로 바꾸고 잡을 `CANCELLED`로.

## 8. Redis 유실 복구와 maintenance 4종

`MaintenanceScheduler`가 부팅 때 `video-maintenance` 큐에 `upsertJobScheduler`로 4개를 등록하고, `MaintenanceProcessor`(concurrency 1)가 `MaintenanceService`의 메서드로 보낸다.

| 스케줄러 id | 주기 | 조건(전부 DB `NOW(3)` 기준) | 동작 |
| --- | --- | --- | --- |
| `reconcile` | `RECONCILE_INTERVAL_MS`(15s) | `status = QUEUED`이고 `updated_at`이 주기의 2배보다 오래된 행 | Redis에 `<stepId>_<epoch>` 잡이 없으면 다시 add. 있으면 건너뜀. "커밋 뒤 add"가 실패했거나 Redis가 비워진 경우를 메운다 |
| `stale-lease` | `RECONCILE_INTERVAL_MS`(15s) | `status = RUNNING`이고 `claimed_until < NOW(3)` | `requeueStale`: attempts가 남았으면 HANG 기록 + `epoch + 1` + QUEUED → add, 없으면 DEAD_LETTER |
| `callback-timeout` | `CALLBACK_TIMEOUT_MS`(30s) | `status = WAITING_CALLBACK`, `external_request_id`가 있고 `updated_at`이 타임아웃보다 오래된 행 | 공급자 `getStatus` 조회 → 9절의 3분기 |
| `retention` | 1시간 고정(`RETENTION_EVERY_MS`) | 잡 `status IN (COMPLETED, CANCELLED)`이고 `COALESCE(completed_at, updated_at)`이 `RETENTION_DAYS`(7일)보다 오래된 것 | 1,000건씩 `video_jobs` 삭제(단계·시도·게시 기록은 CASCADE). DEAD_LETTER 잡은 남긴다 |

접수 경로가 "트랜잭션 커밋 → Redis add"인 이유: 트랜잭션 안에서 add하면 커밋이 실패했을 때 Redis에만 잡이 남고, add를 먼저 하면 처리기가 아직 없는 행을 읽는다. 대신 add 실패는 `StepDispatcher`가 경고 로그로 삼키고 `reconcile`이 다시 넣는다. 단계 행이 그대로 outbox라 별도 outbox 테이블이 없다.

## 9. 외부 콜백 흐름

1. `RenderProcessor.run`이 `requestId`를 만들어(`randomUUID`) `{ kind: 'waiting_callback', externalRequestId, afterCommit }`으로 돌려주면 베이스가 `markWaitingCallback`으로 `WAITING_CALLBACK` + `external_request_id`를 **먼저** 커밋하고, 그 뒤 트랜잭션 밖에서 `afterCommit`으로 `StubRenderProvider.submit({ requestId, … })`을 호출한다. 호출이 실패해도 행은 WAITING_CALLBACK으로 남아 콜백 타임아웃 폴백(5번)이 복구한다. 커밋과 호출 사이에 프로세스가 죽어도 공급자 요청이 고아가 되지 않는다.
2. 공급자가 `POST /callbacks/render`를 부른다(스텁은 `renderCallback: 'auto'`일 때 200ms 뒤 자기 자신에게 `succeeded`를 보낸다). `CallbackService.receive`는 `callback_events`에 INSERT하고(`provider_request_id` UNIQUE 위반이면 `duplicate: true`로 응답만), 새 이벤트일 때만 render 큐에 `apply-callback` 잡(jobId `cb_<providerRequestId>`)을 add한다. HTTP 응답은 항상 `200 { accepted: true, duplicate }`.
3. `RenderProcessor.process`가 `apply-callback` 잡을 받아 `CallbackService.apply` → `StepStateMachine.applyCallback`. `WHERE status = 'WAITING_CALLBACK'` 조건부 UPDATE로 `succeeded`면 COMPLETED + 다음 단계 QUEUED, `failed`면 DEAD_LETTER(PERMANENT). 적용되면 `applied_at`을 찍고 PUBLISH를 add한다.
4. **콜백 선착**: 커밋 뒤 호출이라 보통 발생하지 않지만, 발생하면(콜백이 1번의 커밋보다 먼저 도착) `external_request_id`로 행을 못 찾아 `not_found` → `apply`가 `'retry'` → 처리기가 `TransientError`를 던져 BullMQ가 백오프 뒤 다시 시도한다(최대 `ATTEMPTS_RENDER`). 이미 다른 경로로 끝난 단계면 `not_waiting` → 무시.
5. **타임아웃 폴백**(`resolveCallbackTimeouts`): `WAITING_CALLBACK`이 `CALLBACK_TIMEOUT_MS`를 넘기면 공급자 `getStatus`로 묻는다.
   - `succeeded` → `applyCallback(succeeded)`(outputUrl은 스텁 형식 고정).
   - `failed` → `applyCallback(failed)` → DEAD_LETTER.
   - `unknown` → `requeueWaitingCallback`: attempts가 남았으면 TRANSIENT 기록 + `epoch + 1` + QUEUED → 다시 submit, 없으면 DEAD_LETTER.
   콜백 적용과 타임아웃 폴백이 동시에 와도 둘 다 `status = 'WAITING_CALLBACK'`을 조건으로 쓰므로 한쪽만 affected 1이 된다.

## 10. API

| 메서드·경로 | 요청 | 응답 |
| --- | --- | --- |
| `POST /jobs` | 헤더 `Idempotency-Key`(1~128자, 필수), 본문 아래 | `202 { jobId, status, statusUrl }` 신규 / `200` + 헤더 `Idempotent-Replayed: true` 같은 키·같은 본문 / `400` 키 없음·본문 오류 / `422` 같은 키·다른 본문 |
| `GET /jobs?status=&limit=` | `status`는 JobStatus, `limit` 1~200(기본 50) | `200 JobView[]` 최신순 |
| `GET /jobs/:id` | — | `200 JobView` / `404` |
| `POST /jobs/:id/cancel` | — | `200 JobView` / `404` / `409` 이미 종결 |
| `GET /dead-letters` | — | `200 DeadLetterView[]` |
| `POST /dead-letters/:stepId/retry` | — | `200 StepView` / `404` / `409` DEAD_LETTER가 아님(취소된 잡 포함) |
| `POST /dead-letters/:stepId/discard` | — | `200 JobView` / `404` / `409` |
| `POST /callbacks/render` | `{ providerRequestId, status: 'succeeded'\|'failed', outputUrl?, error? }` | `200 { accepted: true, duplicate }` / `400` |
| `GET /queues/stats` | — | `200 { queues: { 'video-analyze': { waiting, active, delayed, failed, completed }, … 6개 }, db: { queued, oldestQueuedAgeMs } }` |
| `GET /health` | — | `200 { ok, mysql, redis }` |

`POST /jobs` 본문(`src/jobs/jobs.schemas.ts`):

```jsonc
{
  "sourceUrl": "https://example.com/a.mp4",   // URL, 필수
  "title": "제목",                            // 1~256자, 필수
  "options": { "any": "json" },               // 선택
  "callbackUrl": "https://example.com/hook",  // 선택. 있으면 NOTIFY가 웹훅 스텁을 부른다
  "priority": 0,                              // 0~10, 기본 0. 클수록 먼저
  "simulate": {                               // 선택. 실패 재현용
    "analyze": "transient",                   // analyze|plan|render|publish|notify 각각 transient|permanent|hang
    "transientFailures": 2,                   // transient를 몇 번째 시도까지 낼지(기본 1)
    "renderCallback": "auto",                 // auto(200ms 뒤 자동 콜백, 기본)|never(콜백 안 옴 → 타임아웃 폴백 시험)
    "renderStatus": "unknown"                 // 타임아웃 폴백 때 getStatus가 돌려줄 값: succeeded|failed|unknown(기본)
  }
}
```

`JobView`: `{ id, status, currentStep, priority, title, sourceUrl, callbackUrl, createdAt, completedAt, steps: StepView[], attempts: { total, lastOutcome } }`.
`StepView`: `{ id, name, status, attempt, maxAttempts, epoch, failureClass, lastError, externalRequestId, startedAt, finishedAt }`.

## 11. 환경 변수

`.env.example`·`src/config/env.ts`(zod로 부팅 시 검증, 빠지면 기본값).

| 키 | 기본값 | 의미 |
| --- | --- | --- |
| `PORT` | 3200 | HTTP 포트 |
| `DATABASE_URL` | (필수) | `mysql://USER:PASSWORD@HOST:PORT/DB`. `PrismaService`가 URL을 풀어 MariaDB 어댑터에 넘긴다 |
| `REDIS_HOST` / `REDIS_PORT` | 127.0.0.1 / 6379 | BullMQ 연결 |
| `QUEUE_PREFIX` | nq | Redis 키 prefix. e2e는 `nq-test` |
| `APP_ROLE` | all | `api`(처리기 없음) / `worker` / `all`(둘은 같음) |
| `WORKER_ID` | `<hostname>:<pid>` | `claimed_by`·`step_attempts.worker_id`에 기록 |
| `STEP_TIMEOUT_MS` | 60000 | `run` 상한. 넘기면 HANG |
| `LEASE_MS` | 30000 | claim·heartbeat가 쓰는 `claimed_until` 길이 |
| `HEARTBEAT_MS` | 10000 | lease 연장 주기 |
| `CALLBACK_TIMEOUT_MS` | 30000 | `WAITING_CALLBACK` 대기 상한이자 `callback-timeout` 스윕 주기 |
| `RECONCILE_INTERVAL_MS` | 15000 | `reconcile`·`stale-lease` 스윕 주기. reconcile은 이 값의 2배보다 오래된 QUEUED 행만 본다 |
| `RETENTION_DAYS` | 7 | 종결 잡 보관 일수 |
| `BACKOFF_BASE_MS` / `BACKOFF_MAX_MS` | 1000 / 60000 | 백오프 base·상한 |
| `CONCURRENCY_ANALYZE` … `CONCURRENCY_NOTIFY` | 2 · 2 · 8 · 4 · 4 | 큐별 워커 동시성 |
| `ATTEMPTS_ANALYZE` … `ATTEMPTS_NOTIFY` | 4 | 큐별 최대 시도(BullMQ attempts = `max_attempts`) |

## 12. 로컬 실행과 테스트

전제: Node 24, MySQL 8(작성 환경은 Windows 호스트의 MySQL 8.4를 WSL2에서 접속), Redis. WSL에 docker·mysqld가 없다는 전제로 호스트 MySQL을 쓴다.

```bash
# 1. DB·계정 — 템플릿을 복사해 계정명·비밀번호(CHANGE_ME)를 바꾼 뒤 root로 실행 (*.local.sql은 gitignore)
cp scripts/mysql-setup.sql scripts/mysql-setup.local.sql
#    Windows:  mysql -u root -p < scripts\mysql-setup.local.sql
#    (DB nest_queue, 계정 'queue'@'172.31.%' — WSL2 → 호스트 접속 대역)

# 2. .env — 예시를 복사하고 DATABASE_URL의 비밀번호·호스트를 맞춘다
cp .env.example .env
#    WSL2에서 Windows 호스트 IP:  ip route | awk '/default/ {print $3}'

# 3. 설치·스키마 반영·기동
npm install
npm run db:generate && npm run db:push
npm run start:dev
```

```bash
# 접수 (Idempotency-Key 필수)
curl -s -XPOST localhost:3200/jobs \
  -H 'Idempotency-Key: demo-1' -H 'content-type: application/json' \
  -d '{"sourceUrl":"https://example.com/a.mp4","title":"demo"}'
# → 202 {"jobId":"…","status":"QUEUED","statusUrl":"/jobs/…"}

# 조회 — 몇 초 뒤 status COMPLETED, steps 5개 모두 COMPLETED
curl -s localhost:3200/jobs/<jobId>

# 콜백 없이 접수 → RENDER가 WAITING_CALLBACK에 머문다 (30초 뒤 타임아웃 폴백)
curl -s -XPOST localhost:3200/jobs \
  -H 'Idempotency-Key: demo-2' -H 'content-type: application/json' \
  -d '{"sourceUrl":"https://example.com/b.mp4","title":"manual callback","simulate":{"renderCallback":"never"}}'
# RENDER 단계의 externalRequestId를 GET /jobs/<jobId>에서 읽어 직접 콜백
curl -s -XPOST localhost:3200/callbacks/render -H 'content-type: application/json' \
  -d '{"providerRequestId":"<externalRequestId>","status":"succeeded","outputUrl":"https://example.com/out.mp4"}'

# DLQ — PLAN을 PERMANENT로 떨어뜨린 뒤 목록·재투입·폐기
curl -s -XPOST localhost:3200/jobs \
  -H 'Idempotency-Key: demo-3' -H 'content-type: application/json' \
  -d '{"sourceUrl":"https://example.com/c.mp4","title":"dlq","simulate":{"plan":"permanent"}}'
curl -s localhost:3200/dead-letters
curl -s -XPOST localhost:3200/dead-letters/<stepId>/retry      # epoch 2로 다시 PLAN부터
curl -s -XPOST localhost:3200/dead-letters/<stepId>/discard    # 잡을 CANCELLED로

curl -s localhost:3200/queues/stats
curl -s localhost:3200/health
```

테스트:

```bash
npm run lint        # oxlint --type-aware
npm run build
npm test            # vitest, *.spec.ts — 순수 함수·서비스 단위(mock)
npm run test:e2e    # vitest, test/*.e2e-spec.ts — 실제 MySQL·Redis 필요
```

e2e는 `.env`의 MySQL·Redis를 그대로 쓰되 `QUEUE_PREFIX=nq-test`로 키를 격리하고, 큐·DB를 건드리는 파일은 시작·종료 때 표를 비우고 큐를 `obliterate`한다. 공유 인프라라 `vitest.config.e2e.ts`에서 `fileParallelism: false`로 파일을 순서대로 돈다. 타이밍 값(lease 1s, heartbeat 200ms, step timeout 300ms, callback timeout 500ms, backoff 50~200ms)은 `test/helpers/db.ts`가 환경 변수로 덮어쓴다.

## 13. 3시스템 비교 요약

분석 세션(2026-11-24~30) 코드 조사 기준. 앞 둘은 DB 표를 큐로 쓰는 사내 시스템, 마지막이 이 구현.

| 항목 | nemo-aps `ui_async_job` (DB 큐) | nemo-etl `etl_run_requests` (DB 큐) | 이 구현 (RDB 정본 + BullMQ) |
| --- | --- | --- | --- |
| 선점 방식 | 조건부 UPDATE, `SKIP LOCKED` 없음 | `SKIP LOCKED` + advisory lock | RDB CAS(`claim`) + BullMQ lock |
| 디스패치 순서 | `created_at DESC`(LIFO) | priority | BullMQ priority + FIFO |
| 재시도·백오프 | 없음 | attempt 3회, requeue 5초 고정 | attempts 4, full jitter 지수(1s base, 60s 상한) |
| lease·heartbeat | heartbeat·stale 복구 있음 | 60초 lease | 30초 lease + 10초 heartbeat + BullMQ stalled 회수 |
| DLQ | 없음 | `dead_letter` 상태, 알림·redrive 없음 | `DEAD_LETTER` + 조회·재투입·폐기 API |
| 멱등 | dedupe 있음 | — | `Idempotency-Key` UNIQUE + 요청 지문, `external_request_id`, `platform_post_id` |
| 우선순위 | 없음 | 있음 | 있음(0~10) |
| 동시성 상한 | 5, count 경합 노출 | 워커 설정 | 큐별 `concurrency` |
| 외부 콜백 | — | — | `WAITING_CALLBACK` + `callback_events` |

## 14. 함정과 실측

구현하며 실제로 부딪힌 것들이다.

- **bullmq 6.7은 커스텀 jobId에 `:`를 거부한다**(`Custom Id cannot contain :`; 3토막 형식만 삭제 예고된 호환 경로로 통과). 그래서 jobId 구분자는 `_`(`<stepId>_<epoch>`, `cb_<id>`). 설계 초안의 `<stepId>:<epoch>`를 그대로 썼다면 `StepDispatcher.enqueueStep`이 add 실패를 경고 로그로 삼키기 때문에 접수 잡이 하나도 큐에 들어가지 않는데도 겉으론 멀쩡해 보였을 것이다.
- **MySQL 세션 time_zone이 SYSTEM(KST)이면 `NOW(3)`로 쓴 `available_at`·`claimed_until`을 Prisma가 9시간 어긋나게 읽는다.** 어댑터가 DATETIME을 UTC로 해석하기 때문이다. `PrismaService`가 `PrismaMariaDb({ timezone: 'Z' })`로 세션을 UTC에 고정한다.
- **Prisma 7.10 + `@prisma/adapter-mariadb`의 affected rows는 "변경된 행"이 아니라 "매칭된 행"이다.** 같은 값으로 UPDATE해도 `updateMany.count`·`$executeRaw` 반환이 1(`test/prisma-affected-rows.e2e-spec.ts`로 실측). 그래서 이 구현의 CAS는 affected 0을 "WHERE 불일치"로 해석할 수 있고, 모든 조건부 UPDATE에 항상 바뀌는 컬럼(`attempt`, `epoch`, `claimed_until`, `updated_at = NOW(3)`)을 넣어 두 해석이 갈리지 않게 했다.
- **priority > 0인 잡은 BullMQ `prioritized` 상태에 들어가 `waiting`에 안 잡힌다.** `GET /queues/stats`의 `waiting`은 `waiting + prioritized` 합산이고, 테스트는 `getJobCountByTypes('waiting', 'prioritized')`나 `getJob(jobId)`로 확인한다.
- **bullmq 6에는 `Queue.client`가 없다.** `/health`는 `queue.getBackend().client`로 `ping`한다.
- **MySQL 8 `caching_sha2_password` 계정에 TLS 없이 붙으면 첫 인증에 RSA 공개키가 필요하다.** 드라이버 옵션 `allowPublicKeyRetrieval: true`(로컬 전용)로 푼다.
- **Prisma 7.10에서 `migrate diff --to-schema-datamodel`이 제거됐다.** `db:migrate:diff` 스크립트는 `--to-schema`를 쓴다.
- **공유 MySQL·Redis를 쓰는 e2e는 파일 병렬을 꺼야 한다**(`fileParallelism: false`). `obliterate({ force: true })`는 큐를 pause 상태로 남기지는 않지만 잡 스케줄러까지 지우므로, 스케줄러 등록을 확인하는 테스트를 obliterate 전에 먼저 돌리고 스윕 테스트는 `MaintenanceService` 메서드를 직접 호출한다.
- **Nest `TestingModule`은 `Logger.warn`을 숨긴다.** "add 실패를 삼키는" 경로는 로그로 드러나지 않아 e2e가 Redis의 잡 존재(`getJob`)를 직접 확인한다.
- **스텁의 지연 콜백(200ms)이 다음 테스트로 새면 고아 `callback_events`가 생긴다.** 콜백이 주제가 아닌 e2e는 `simulate.renderCallback: 'never'`로 접수한다.
- **READ COMMITTED**: 모든 상태 머신 트랜잭션은 `isolationLevel: 'ReadCommitted'`. 한 행을 조건부 UPDATE 한 번으로 바꾸고 그 결과를 같은 트랜잭션에서 다시 읽는 패턴이라 REPEATABLE READ의 스냅샷이 필요 없고, 갭 락으로 인한 교착을 피한다.
- **샌드박스 프로세서 전환 지점**: 지금 처리기는 전부 인프로세스 `WorkerHost`다(무거운 단계가 전부 스텁이라 분리 효과가 없다). CPU 바운드 단계가 생기면 그 큐만 `BullModule.registerQueue({ processors: [...] })`로 별도 프로세스에 분리한다. 샌드박스 프로세서는 DI를 못 쓰므로 `StepStateMachine` 호출을 파일 안에서 직접 구성해야 한다.
- **보관 정리 대안**: `purgeExpired`는 1,000건씩 DELETE한다. 하루 수십만 건 이상이면 `created_at` 월 파티션을 두고 `ALTER TABLE … DROP PARTITION`이 낫다.
- **알려진 한계(미구현)**: 콜백 엔드포인트 인증 없음. 취소 시 열려 있는 `step_attempts` 행을 닫지 않는다. `RenderProvider.getStatus`가 outputUrl을 돌려주지 않아 타임아웃 폴백의 `outputUrl`은 스텁 형식(`https://render.stub/<id>.mp4`) 고정.
