# 1. 시스템 구조

NestJS 12(ESM) + MySQL 8(Prisma 7, MariaDB 어댑터) + BullMQ 6(Redis)로 만든 비동기 잡 플랫폼이다. 영상 한 건을 ANALYZE → PLAN → REVIEW → RENDER → PUBLISH → NOTIFY 여섯 단계로 처리한다. 상태의 정본은 MySQL이고 Redis(BullMQ)는 "이 단계를 지금 처리하라"는 전달 수단이다.

## 1.1 프로세스와 역할

한 코드베이스가 `APP_ROLE`로 역할을 나눈다.

| APP_ROLE | HTTP API | 단계 처리기(Worker) | maintenance 처리기·스케줄러 |
| --- | --- | --- | --- |
| `api` | O | X | X |
| `worker` / `all` | O | O | O |

`PipelineModule.forRoot({ workers })`와 `MaintenanceModule.forRoot({ workers })`가 `workers` 플래그로 처리기 provider 등록 여부를 정한다. API 전용 프로세스도 `StepStateMachine`·`StepDispatcher`는 갖는다(접수 뒤 Redis add, 검수 승인 뒤 재큐 때문).

## 1.2 모듈 구성

```mermaid
flowchart LR
  subgraph Global
    Config[ConfigModule<br/>zod env]
    Prisma[PrismaModule]
    Alerts[AlertsModule<br/>ALERT_SINK]
  end
  subgraph Pipeline[PipelineModule global]
    Queue[QueueModule<br/>BullMQ 7 큐 + StepDispatcher]
    SM[StepStateMachine]
    Deps[StepProcessorDeps]
    Procs[6 StepProcessor]
    Providers[ProvidersModule<br/>LLM·Render·Publish·Webhook 스텁]
  end
  Jobs[JobsModule<br/>/jobs /dead-letters]
  Callbacks[CallbacksModule<br/>/callbacks/render]
  Maint[MaintenanceModule<br/>4 스윕 + /queues/stats /metrics/steps]
  Health[/health]
  Filter[APP_FILTER<br/>ApiExceptionFilter]

  Jobs --> SM & Queue
  Callbacks --> SM & Queue
  Procs --> Deps --> SM & Queue & Prisma & Config
  Procs --> Providers
  Providers --> Callbacks
  Maint --> SM & Queue & Providers
  SM --> Prisma & Alerts
```

| 모듈 | 경로 | 책임 |
| --- | --- | --- |
| `ConfigModule` | `src/config/env.ts` | `.env`를 zod 스키마로 검증해 `AppConfig` 타입으로 제공. 처리기 데코레이터는 import 시점에 `loadConfig(process.env)`를 따로 읽는다 |
| `PrismaModule` | `src/prisma/` | `PrismaService`(MariaDB 어댑터, 세션 time_zone UTC 고정), `isUniqueViolation` |
| `AlertsModule` | `src/alerts/` | `ALERT_SINK` 토큰. `ALERT_WEBHOOK_URL`이 있으면 `WebhookAlertSink`, 없으면 `LogAlertSink` |
| `QueueModule` | `src/queue/` | BullMQ 루트 연결(prefix, removeOnComplete/Fail), 큐 7개 등록, `StepDispatcher` |
| `PipelineModule` | `src/pipeline/` | `StepStateMachine`, `StepProcessorDeps`, 단계 처리기 6개. 전역 모듈 |
| `ProvidersModule` | `src/providers/` | 외부 연동 인터페이스 토큰과 스텁 구현. `RENDER_CALLBACK_SINK`는 `CallbackService`로 연결 |
| `JobsModule` | `src/jobs/` | 접수·조회·취소·검수 API, DLQ API, `JobsService` |
| `CallbacksModule` | `src/callbacks/` | 렌더 콜백 수신(`callback_events` 기록) 과 적용(`apply-callback` 잡) |
| `MaintenanceModule` | `src/maintenance/` | 재발행·stale lease·콜백 타임아웃·보관기간 스윕, 큐 통계, 단계 지표 |
| `common` | `src/common/` | `DomainError`·`ApiExceptionFilter`, `IdempotencyKey` 데코레이터, `messageOf` |

## 1.3 디렉터리

```
src/
  app.module.ts              모듈 조립, APP_FILTER 등록
  main.ts                    부트스트랩
  common/
    error-message.ts         messageOf(error)
    errors/                  DomainError, ERROR_CODES, ApiExceptionFilter
    http/                    IdempotencyKey 파라미터 데코레이터
  config/env.ts              zod env 스키마, AppConfig
  prisma/                    PrismaService, prisma-errors
  queue/                     queue.constants(큐·잡 이름), queue.module, worker-options
  pipeline/
    step-processor.base.ts   처리기 템플릿(claim → run → settle/fail)
    step-processor.deps.ts   처리기 공통 의존성 묶음
    step-processor.decorator.ts  @StepProcessor(step)
    processors/              analyze·plan·review·render·publish·notify
    step-state-machine.ts    MySQL 트랜잭션 전이(정본)
    step-dispatcher.ts       Redis add/remove 단일 창구
    errors.ts, failure-classifier.ts, backoff.ts, transitions.ts, step-order.ts, job-id.ts, log-tag.ts
  providers/                 interfaces(토큰), stubs/, simulation, costs
  jobs/                      controller·service·schemas(zod)·job-view·request-fingerprint·job-status
  callbacks/                 controller·service·schemas
  maintenance/               service·processor·scheduler·metrics·controllers
  alerts/                    alert.types, log/webhook sink
  generated/prisma/          Prisma client (gitignore)
prisma/schema.prisma, prisma/migrations/
test/                        e2e (실제 MySQL·Redis)
docker-compose.yml           MySQL 8.4(3308)·Redis 8(6380)
```

## 1.4 데이터 모델

| 테이블 | 역할 | 핵심 컬럼 |
| --- | --- | --- |
| `video_jobs` | 잡 1건. 상태는 단계들로부터 파생 | `idempotency_key`(UNIQUE), `request_fingerprint`, `tenant_id`, `review_required`, `status`, `current_step`, `priority`, `simulate` |
| `video_job_steps` | 잡당 6행, 단계 상태 머신의 정본이자 Redis outbox | `status`, `attempt`/`max_attempts`, `epoch`, `claimed_by`/`claimed_until`, `available_at`, `failure_class`/`last_error`, `external_request_id`, `output` |
| `step_attempts` | 시도 1회 = 1행(claim 때 생성, 정착 때 닫힘) | `outcome`, `error`, `cost_cents`, `started_at`/`finished_at` |
| `callback_events` | 공급자 콜백 수신 원본(멱등 키 `provider_request_id`) | `payload`, `applied_at` |
| `platform_posts` | 게시 결과(잡·플랫폼당 1행) | `platform_post_id` |
| `review_decisions` | 검수 결정 이력 | `decision`, `plan`, `previous_plan`, `note` |

`epoch`는 "같은 단계의 새 생애"다. 재투입(DLQ retry, stale lease, 콜백 타임아웃)마다 1씩 올라가며 Redis 잡 id `<stepId>_<epoch>`에 박혀 이전 생애의 잡이 늦게 도착해도 무시된다.

## 1.5 한 잡의 흐름

```mermaid
sequenceDiagram
  participant C as Client
  participant API as JobsController/JobsService
  participant SM as StepStateMachine
  participant D as StepDispatcher
  participant R as Redis(BullMQ)
  participant W as StepProcessor
  participant P as Provider

  C->>API: POST /jobs (Idempotency-Key)
  API->>SM: createJob (tx: job 1행 + step 6행, ANALYZE QUEUED)
  API->>D: enqueueStep(ANALYZE)
  D->>R: add(step, jobId=<stepId>_1)
  R->>W: process(job)
  W->>SM: claim (CAS: QUEUED→RUNNING, attempt+1, lease)
  W->>P: run(ctx)
  P-->>W: output
  W->>SM: complete (tx: COMPLETED + 다음 단계 QUEUED + 잡 상태 재계산)
  W->>D: enqueueStep(next)
  Note over W,SM: 실패 시 fail → retry(QUEUED, 백오프) 또는 DEAD_LETTER(+알람)
```

RENDER만 다르다. `markWaitingCallback`을 먼저 커밋한 뒤 트랜잭션 밖에서 공급자를 호출하고, 결과는 `POST /callbacks/render` → `callback_events` → `apply-callback` 잡 → `applyCallback`으로 들어온다. 콜백이 오지 않으면 `callback-timeout` 스윕이 공급자 `getStatus`로 결론낸다.

## 1.6 의존 방향 규칙

- `StepStateMachine`은 Redis를 모른다. 전이 결과로 `NextStep`을 돌려주고, 호출자가 **커밋 뒤** `StepDispatcher.enqueueStep`을 부른다. 트랜잭션 안에서 네트워크 I/O를 하지 않기 위해서다.
- 처리기는 `StepProcessorDeps`를 통해서만 인프라(Prisma·상태 머신·디스패처·설정)를 받고, 외부 연동은 `providers/interfaces.ts`의 토큰으로만 본다. 스텁과 실제 구현은 `ProvidersModule`에서 바꿔 끼운다.
- API 계층(controller)은 HTTP 상태를 직접 고르지 않는다. 서비스가 `DomainError`를 던지고 `ApiExceptionFilter`가 코드표로 매핑한다.
- Redis에 잡을 넣는 코드는 `StepDispatcher` 한 곳이다(단계 잡, apply-callback 잡). add 실패는 경고 로그로 삼키고 `reconcile` 스윕이 메운다.

## 1.7 로컬 인프라

`docker-compose.yml`이 MySQL 8.4(호스트 3308)와 Redis 8(호스트 6380)을 띄운다. 기본 포트를 피한 이유와 기동 절차는 README 12절.
