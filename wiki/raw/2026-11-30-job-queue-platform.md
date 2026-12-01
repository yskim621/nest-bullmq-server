---
type: decision
project: shared
status: published
published: 2026-12-01
approved: 2026-12-01
intent: wiki/raw/2026-11-30-job-queue-platform-intent.md
---

# NestJS + MySQL + Prisma + BullMQ 비동기 잡 큐 플랫폼 설계

## 참조 문서

- `wiki/raw/2026-11-30-job-queue-platform-intent.md` (요청·범위·DoD — 내용은 여기에 복사하지 않는다)
- 분석 세션 8b8b3aeb 다이제스트(2026-11-24~30): 비즈몽 추정 구성, 상태 머신·5컬럼 소유권 토큰·job_steps·callback_events 제안, BullMQ/애플리케이션 분담표, 백오프·실패 분류 수치, MySQL READ COMMITTED·active_key·affected rows 함정
- NestJS 문서 `application/queues.md`, `reliability/outbox.md`, `reliability/idempotency.md`, `reliability/locks.md` (2026-11-30 WebFetch)
- neurocore-wiki `docs/knowledge/patterns/2026-09-11-dedup-key-granularity-matches-the-event.md`, `2026-09-11-two-entry-points-share-one-ledger.md`
- 형제 프로젝트 `~/projects/personal/notion-api-server` (스택 관례)

## 배경 및 목표

분석 세션이 르몽(비즈몽) 공고에서 추론한 "BullMQ(Redis) 전달 + RDB 상태 정본 + 단계별 큐 + 외부 콜백" 구성을 동작하는 레퍼런스로 구현한다. 큐 시스템 기능 전체와 애플리케이션이 직접 설계해야 하는 몫(상태 머신·실패 분류·DLQ·멱등·Redis 유실 복구·보관)을 1차로 갖추고 README에 아키텍처를 남긴다. 상세 요청은 intent 참조.

## 선택한 접근 방식

**A. RDB 정본 + BullMQ 전달** (2026-11-30 사용자 승인). MySQL `video_jobs`/`video_job_steps`가 상태 정본이고 BullMQ는 단계별 큐로 실행만 전달한다. 페이로드는 단계 행 id 참조뿐이다.

**정합 장치 A. 단계 행 = outbox + 재발행 스윕** (사용자 승인). 접수·전이 트랜잭션이 행을 `QUEUED`로 커밋한 뒤 `queue.add(jobId = "<stepId>_<epoch>")`를 호출한다. add가 실패하거나 Redis가 비어도 행이 남고, maintenance 스윕이 `QUEUED`인데 Redis에 없는 행을 다시 add한다. jobId가 행 id + epoch라 재발행은 멱등이다.

이유: 분석 세션 추론과 1:1 대응, Redis(appendonly=no) 유실에도 RDB에서 복구, "애플리케이션의 몫"이 코드로 드러남, Prisma 7 MariaDB 어댑터와 `@nestjs/outbox` 호환 미검증 리스크 회피.

## 아키텍처

```
요청자 ──POST /jobs (Idempotency-Key)──> NestJS API (APP_ROLE=api|worker|all)
                                          │ 트랜잭션(READ COMMITTED): video_jobs + video_job_steps 5행(첫 단계 QUEUED, 나머지 PENDING)
                                          │ 커밋 뒤: queue.add(name, {stepId}, {jobId: `${stepId}_${epoch}`, priority})
                                          ▼
   Redis BullMQ 단계별 큐: video-analyze → video-plan → video-render → video-publish → video-notify
                                          │                     │ 렌더 공급자(스텁) 호출 전 WAITING_CALLBACK+external_request_id 커밋
                                          │                     │ POST /callbacks/render → callback_events upsert → 'apply-callback' 잡 → CAS 전이
                                          ▼
   MySQL 정본: video_jobs / video_job_steps(status·attempt·claimed_by·claimed_until·available_at·epoch)
               step_attempts / callback_events(UNIQUE provider_request_id) / platform_posts(UNIQUE platform_post_id)
   video-maintenance 큐(upsertJobScheduler 4종): 재발행 스윕 · stale lease 회수 · 콜백 타임아웃 폴백 · 보관 정리
```

### 분담

| BullMQ가 맡는 것 | 애플리케이션이 맡는 것 |
|---|---|
| 재시도 스케줄: `attempts`, `backoff`(custom `backoffStrategy`), `UnrecoverableError` | 상태 머신·소유권 토큰(조건부 UPDATE, `claimed_by`+`attempt`) |
| `delay`, `priority`, `concurrency`(큐별) | 실패 분류 TRANSIENT / HANG / PERMANENT |
| stalled 회수(lock 갱신 실패 → waiting) | DLQ: RDB `DEAD_LETTER` 상태 + 조회·재투입·폐기 API |
| `jobId` 중복 접수 방지, `removeOnComplete/Fail` | 접수 멱등(UNIQUE 키 + 요청 지문), 외부 부작용 멱등(provider_request_id, platform_post_id) |
| `upsertJobScheduler` 반복 잡 | 콜백 vs 타임아웃 경합, lease heartbeat, Redis 유실 복구(스윕), 보관 주기 |
| 역할별 동적 모듈 | 단계 타임아웃(AbortSignal), 취소 체크포인트 |

### 모듈

| 모듈 | 책임 | 의존 |
|---|---|---|
| `queue` | `BullModule.forRootAsync`(connection·prefix·defaultJobOptions), 큐 이름 상수, 큐별 옵션, `APP_ROLE`에 따른 `BullRegistrar.register()` | config |
| `prisma` | `PrismaService`(MariaDB 어댑터, 형제 프로젝트와 동일) | config |
| `jobs` | 접수(멱등)·조회·취소·DLQ API, 잡 상태 파생 | prisma, pipeline(dispatcher) |
| `pipeline` | 단계 처리기 5개(`WorkerHost`), `StepStateMachine`(claim/complete/fail/advance CAS), `FailureClassifier`, `Backoff`, `StepDispatcher`(커밋 뒤 add) | prisma, queue, providers |
| `providers` | `RenderProvider`·`PublishPlatform`·`WebhookSender`·`LlmAnalyzer` 인터페이스 + 스텁(`simulate`로 실패 모드) | — |
| `callbacks` | `POST /callbacks/render` 수신 → `callback_events` upsert → apply 잡 add | prisma, queue |
| `maintenance` | 스케줄 잡 4종 처리기, `GET /queues/stats` | prisma, queue |

모든 무거운 작업이 스텁이므로 처리기는 인프로세스 `WorkerHost`다(샌드박스 프로세서 미사용 — README에 CPU 바운드 단계의 샌드박스 전환 지점만 적는다).

**리스크:**
- 🟡 중간: Prisma 7 + `@prisma/adapter-mariadb`의 `updateMany` count가 MySQL "변경된 행" 의미일 수 있다. 조건부 UPDATE는 항상 바뀌는 컬럼(`attempt`, `updated_at` ms)을 포함한다. 구현 첫 태스크에서 실측해 README 함정 절에 적는다.
- 🟡 중간: NestJS 12의 `StandardSchemaValidationPipe` + zod API 세부는 구현 시 확인. 없으면 zod 파이프를 직접 작성한다(10줄 내).
- 🟢 낮음: BullMQ `backoffStrategy`가 `job.failedReason`/err를 받으므로 분류별 상한(HANG 2회)을 -1 반환으로 구현 가능(공식 문서 확인).

## 데이터 모델 (Prisma)

| 테이블 | 주요 컬럼 | 제약·인덱스 |
|---|---|---|
| `video_jobs` | id(uuid), idempotency_key, request_fingerprint(sha256), status(QUEUED/RUNNING/COMPLETED/DEAD_LETTER/CANCELLED), current_step, priority, source_url, title, options(json), callback_url, simulate(json), result(json), created_at, updated_at, completed_at | UNIQUE(idempotency_key), INDEX(status, created_at) |
| `video_job_steps` | id(uuid), job_id, name(ANALYZE/PLAN/RENDER/PUBLISH/NOTIFY), seq, status(PENDING/QUEUED/RUNNING/WAITING_CALLBACK/COMPLETED/DEAD_LETTER/CANCELLED), attempt, max_attempts, epoch, claimed_by, claimed_until, available_at, failure_class, last_error, external_request_id, output(json), started_at, finished_at, created_at, updated_at(3) | UNIQUE(job_id, name), INDEX(status, available_at), INDEX(status, updated_at), INDEX(external_request_id) |
| `step_attempts` | id(bigint), step_id, attempt, epoch, worker_id, started_at, finished_at, outcome(COMPLETED/TRANSIENT/HANG/PERMANENT/CANCELLED), error(text) | INDEX(step_id) |
| `callback_events` | id(uuid), provider_request_id, payload(json), received_at, applied_at | UNIQUE(provider_request_id) |
| `platform_posts` | id(uuid), job_id, platform, platform_post_id, created_at | UNIQUE(platform_post_id), UNIQUE(job_id, platform) |

- 멱등 키 단위는 "요청 한 건"이고 키에 가변 상태를 담지 않는다(wiki 패턴 2026-09-11). 지문은 method+path+body(키 정렬) sha256.
- MySQL에는 부분 유니크 인덱스가 없으므로 "활성 잡만 중복 금지"는 두지 않는다 — 멱등 키 자체가 UNIQUE라 불필요.
- 시간 비교는 전부 DB `NOW(3)` 기준(raw SQL 또는 서버 시각을 DB에서 읽어 사용).

## 상태 머신

단계 상태 전이(전이 주체):

| from | to | 조건 | 주체 |
|---|---|---|---|
| PENDING | QUEUED | 앞 단계 COMPLETED(같은 트랜잭션) | 처리기 complete |
| QUEUED | RUNNING | claim CAS: `WHERE id=? AND (status='QUEUED' OR (status='RUNNING' AND claimed_until<NOW(3)))` → `attempt+1, claimed_by, claimed_until=NOW(3)+lease, started_at` | 처리기 시작 |
| RUNNING | COMPLETED | 단계 성공, `WHERE id=? AND status='RUNNING' AND claimed_by=? AND attempt=?` | 처리기 |
| RUNNING | WAITING_CALLBACK | render가 공급자에 요청 접수(external_request_id 저장), 호출 **전** 커밋 | render 처리기 |
| WAITING_CALLBACK | COMPLETED | 콜백 apply CAS `WHERE status='WAITING_CALLBACK' AND external_request_id=?` 또는 타임아웃 폴백 조회 성공 | apply 잡 / maintenance |
| WAITING_CALLBACK | QUEUED | 타임아웃 폴백이 "실패/모름" → TRANSIENT 재시도(epoch+1, available_at) | maintenance |
| RUNNING | QUEUED | TRANSIENT·HANG, attempt < max_attempts, `available_at = NOW(3)+backoff(attempt)` | 처리기 fail |
| RUNNING | DEAD_LETTER | PERMANENT 또는 attempt ≥ max_attempts 또는 HANG 2회 초과 | 처리기 fail |
| DEAD_LETTER | QUEUED | 재투입 API: epoch+1, attempt=0, available_at=NOW(3) | DLQ API |
| 비종결 | CANCELLED | 취소 API(잡 CANCELLED 동반), 처리기는 claim 직후·결과 커밋 전에 잡 상태 재확인 | 취소 API / 처리기 |

잡 상태 파생: 어떤 단계든 DEAD_LETTER → DEAD_LETTER; 취소 → CANCELLED; 전 단계 COMPLETED → COMPLETED(completed_at); 어떤 단계든 RUNNING/WAITING_CALLBACK → RUNNING; 그 외 QUEUED. 단계 전이 트랜잭션 안에서 잡 행도 갱신한다.

### 처리기 공통 흐름(`StepProcessorBase`)

1. `job.data.stepId`·`job.opts.jobId`의 epoch가 행 epoch와 다르면 "옛 세대" → 조용히 완료(no-op)
2. claim CAS. affected 0이면 다른 워커 소유 또는 종결 → no-op 완료
3. `step_attempts` 행 생성, heartbeat 타이머(`claimed_until` 연장, `WHERE claimed_by=? AND attempt=?`)
4. 잡 상태가 CANCELLED면 attempt CANCELLED 기록 후 종료
5. 단계 로직 실행(AbortSignal, 단계 타임아웃) → 결과
6. 결과 트랜잭션: step COMPLETED + 다음 step QUEUED(또는 잡 COMPLETED) 커밋 → 커밋 뒤 다음 큐 add
7. 실패: `FailureClassifier` → attempt outcome 기록 → RDB 전이(QUEUED 또는 DEAD_LETTER) → BullMQ에 신호(TRANSIENT/HANG은 일반 throw로 재시도, PERMANENT·소진은 `UnrecoverableError`)
8. finally: heartbeat 정지

백오프는 `Backoff.compute(attempt)` 하나를 RDB `available_at`과 BullMQ `settings.backoffStrategy` 양쪽이 쓴다.

### 외부 콜백 흐름(render)

공급자 호출 전 `WAITING_CALLBACK + external_request_id` 커밋 → 트랜잭션 밖에서 호출 → 공급자 스텁은 `simulate.renderCallback`이 `auto`면 지연 뒤 `CallbackService.receive()`를 직접 호출(e2e는 HTTP로도 보냄), `never`면 보내지 않음 → `POST /callbacks/render`는 `callback_events` upsert(중복이면 기존 반환) 후 즉시 200, `apply-callback` 잡(jobId `cb_<provider_request_id>`)을 render 큐에 add → apply 처리기가 CAS 전이 후 `applied_at` 기록, affected 0이면 "이미 처리/타임아웃" 로그만. 콜백이 행보다 먼저 오면 apply가 TRANSIENT로 재시도된다.

## 인터페이스

| 메서드 | 경로 | 요청 | 응답 |
|---|---|---|---|
| POST | `/jobs` | 헤더 `Idempotency-Key`(필수, 1~128자). 본문 `{ sourceUrl, title, options?, callbackUrl?, priority?(0~10), simulate? }` | 신규 202 `{ jobId, status, statusUrl }`, 같은 키+같은 지문 200(기존, `Idempotent-Replayed: true`), 같은 키+다른 지문 422, 키 없음 400 |
| GET | `/jobs/:id` | — | 잡 + 단계(상태·attempt·epoch·failure_class·last_error) + 시도 요약 |
| GET | `/jobs?status=&limit=` | — | 목록 |
| POST | `/jobs/:id/cancel` | — | 200 갱신된 잡, 종결이면 409 |
| GET | `/dead-letters` | — | DEAD_LETTER 단계 + 잡 요약 |
| POST | `/dead-letters/:stepId/retry` | — | 200 재투입된 단계, DEAD_LETTER 아니면 409 |
| POST | `/dead-letters/:stepId/discard` | — | 200 잡 CANCELLED |
| POST | `/callbacks/render` | `{ providerRequestId, status: 'succeeded'\|'failed', outputUrl?, error? }` | 200 `{ accepted, duplicate }` |
| GET | `/queues/stats` | — | 큐별 waiting/active/delayed/failed + RDB QUEUED 수·최고령 QUEUED 나이(ms) |
| GET | `/health` | — | `{ ok, redis, mysql }` |

`simulate` 형식: `{ analyze?: 'transient'\|'permanent'\|'hang', plan?: …, render?: …, publish?: …, notify?: …, transientFailures?: number(기본 1), renderCallback?: 'auto'\|'never' }`. 스텁은 attempt 번호와 비교해 `transientFailures`회까지만 실패한다.

환경 변수: `PORT`(3200), `DATABASE_URL`, `REDIS_HOST/PORT`, `QUEUE_PREFIX`(nq), `APP_ROLE`(all), `WORKER_ID`(hostname:pid), `STEP_TIMEOUT_MS`(60000), `LEASE_MS`(30000), `HEARTBEAT_MS`(10000), `CALLBACK_TIMEOUT_MS`(30000), `RECONCILE_INTERVAL_MS`(15000), `RETENTION_DAYS`(7), `BACKOFF_BASE_MS`(1000), `BACKOFF_MAX_MS`(60000), 큐별 `CONCURRENCY_<STEP>`·`ATTEMPTS_<STEP>`.

## 에러 처리

| 분류 | 신호 | 처리 |
|---|---|---|
| TRANSIENT | 스텁 `TransientError`, MySQL 1213/1205, `ECONNRESET`/`ETIMEDOUT`, HTTP 429/5xx, 미분류 예외 | 지수 백오프 `min(max, base×2^(attempt-1))`의 full jitter, 큐별 `attempts`(기본 4) |
| HANG | 단계 타임아웃(AbortSignal), stalled 회수 뒤 재진입(이전 attempt outcome 없음) | 최대 2회. `backoffStrategy`가 HANG 3회째에 -1 → BullMQ failed + RDB DEAD_LETTER |
| PERMANENT | 스텁 `PermanentError`, zod 검증 실패, 제약 위반(P2002 등), HTTP 400/404 | 즉시 `UnrecoverableError` + DEAD_LETTER |

- enqueue 실패(커밋 뒤 add 예외): 로그만 남기고 응답은 성공(행이 정본). 재발행 스윕이 `QUEUED`이고 `updated_at < NOW(3)-2×RECONCILE_INTERVAL`인 행의 `queue.getJob(jobId)`가 없으면 add.
- stale lease: `RUNNING`이고 `claimed_until < NOW(3)`인 행은 BullMQ stalled가 보통 먼저 회수한다. Redis까지 잃었으면 스윕이 epoch+1로 QUEUED 전이 후 add.
- 콜백 타임아웃: `WAITING_CALLBACK`이고 `updated_at < NOW(3)-CALLBACK_TIMEOUT`이면 공급자 상태 조회(스텁) → 완료/실패/모름에 따라 COMPLETED / DEAD_LETTER(PERMANENT) / QUEUED(TRANSIENT).
- 보관 정리: COMPLETED·CANCELLED 잡 중 `completed_at`(또는 `updated_at`) < NOW()-RETENTION_DAYS를 1,000건 단위로 삭제(FK cascade). README에 운영 대안(월 파티션 DROP)을 적는다.
- 취소: 대기·지연 상태 Redis 잡은 `job.remove()` best effort, 실패해도 처리기가 epoch/상태 확인으로 no-op.
- 트랜잭션 격리: 큐 트랜잭션은 `$transaction(…, { isolationLevel: 'ReadCommitted' })`. 트랜잭션 안에서 네트워크 I/O 금지.

## 테스트 전략

- **단위(`src/**/*.spec.ts`, vitest, 외부 의존 없음)**: `FailureClassifier` 매핑표(오류 종류별 분류), `Backoff.compute`(상한·jitter 범위·attempt 단조), `StepStateMachine` 전이 허용표(허용/거부 쌍), 요청 지문(키 순서 무관·본문 차이 감지), jobId/epoch 파싱, 잡 상태 파생 함수.
- **e2e(`test/*.e2e-spec.ts`, 실제 MySQL+Redis, 테스트 전 테이블 truncate·큐 `obliterate`, prefix `nq-test`)**: ① 정상 5단계 완료와 단계 기록 ② `simulate.analyze='transient'` 2회 → 성공, attempt=3·available_at 기록 ③ `plan='permanent'` → DEAD_LETTER → `/retry` → 완료 ④ 같은 키 재접수 200·다른 본문 422 ⑤ 취소 후 후속 단계 미실행 ⑥ `renderCallback='never'` + HTTP 콜백 수동 전송 → 완료, 콜백 없음 → 타임아웃 폴백 ⑦ Redis 잡 강제 삭제 뒤 스윕이 재발행 ⑧ `/queues/stats` 필드.
- 타이밍 의존 테스트는 env로 간격을 짧게(백오프 base 50ms, 스윕 500ms 등) 둔다.
- 게이트: `npm run lint`, `npm test`, `npm run test:e2e`, `npm run build`.

## 기각한 접근 방식

- **B. BullMQ 정본 + RDB 투영**: Redis 유실 시 진행 중 잡 복구 불가, 콜백·타임아웃 경합을 Redis 밖에서 막기 어려움, "RDB 상태 정본" 요구와 충돌.
- **C. RDB 단일 큐(BullMQ 없음)**: 요청의 BullMQ 요건을 버리고 백오프·stalled 회수를 전부 직접 구현해야 함.
- **`@nestjs/outbox` + 커스텀 BullMQ transport**: 발행 DLQ와 실행 DLQ 두 겹, `nest_outbox_*` 표 5개 추가, MariaDB 어댑터·Prisma 7 호환 미검증. 단계 행이 이미 outbox 역할을 한다.
- **`@nestjs/idempotency`**: DB 스토어가 동봉되지 않아 4개 원자 메서드 스토어를 직접 써야 하며, 분석 설계(UNIQUE 키 + 지문)가 더 단순하고 같은 의미를 준다. 응답 코드 의미(409/422/`Idempotent-Replayed`)는 차용한다.
- **`@nestjs/locks`로 maintenance 단일 실행**: 스토어 직접 구현 필요. BullMQ `upsertJobScheduler` 잡은 워커 하나만 집으므로 그것으로 충분.
- **샌드박스 프로세서**: DI 불가·별도 파일. 모든 무거운 단계가 스텁이라 효과 없음. 전환 지점만 README에 기록.

## 에이전트 판단(사용자가 정하지 않은 기본값)

express 어댑터·포트 3200 / zod 검증 / 인프로세스 처리기 / BullMQ가 재시도 타이밍 소유(RDB는 같은 함수로 미러) / lease 30s·heartbeat 10s·단계 타임아웃 60s·콜백 타임아웃 30s·스윕 15s·보관 7일 / 백오프 base 1s·배수 2·상한 60s·full jitter·attempts 4·HANG 2회 / 큐별 concurrency 기본 analyze 2·plan 2·render 8·publish 4·notify 4 / Redis prefix `nq` / `APP_ROLE` 기본 `all` / 인증 없음 / `removeOnComplete {age: 3600}`·`removeOnFail {age: 86400}`(RDB가 이력 정본) / 스텁 공급자의 auto 콜백 지연 200ms.

## 리스크 목록

- 🟡 Prisma 7 MariaDB 어댑터 `updateMany` count 의미(변경 행 vs 매칭 행) — 구현 Task 1에서 실측
- 🟡 Nest 12 zod 파이프 API — 구현 시 확인, 없으면 직접 작성
- 🟡 MySQL 신규 DB·계정은 사용자가 root로 `scripts/mysql-setup.sql` 실행해야 e2e 가능 — 전 단계에서 안내
- 🟢 BullMQ `backoffStrategy` -1 반환 의미(공식 문서 확인)
- 🟢 Redis 8.6 로컬, appendonly=no — 설계가 전제로 삼음

## 구현 계획

**목표:** 승인된 설계(접근 A + 정합 장치 A)를 NestJS 12 + MySQL(Prisma 7) + BullMQ로 구현해 intent DoD 8항목을 `npm run lint`·`npm test`·`npm run test:e2e`·`npm run build`로 증명한다.
**아키텍처:** MySQL `video_jobs`/`video_job_steps`가 상태 정본이고 BullMQ 단계별 큐 5개 + maintenance 큐 1개가 실행만 전달한다. 처리기는 인프로세스 `WorkerHost`이며 claim CAS → heartbeat → 결과 트랜잭션 → 커밋 뒤 다음 큐 add 순서를 `StepProcessorBase`가 고정한다. 재시도 "결정"은 RDB(`StepStateMachine.fail`)가, 재시도 "스케줄"은 BullMQ(`attempts` + custom `backoffStrategy`)가 맡는다.
**기술 스택:** Node 24, NestJS 12(ESM), TypeScript 6, Prisma 7 + `@prisma/adapter-mariadb`, `@nestjs/bullmq` + `bullmq` + `ioredis`, zod, vitest, oxlint, prettier, npm.

### 전역 제약 (Global Constraints)
- ESM: 상대 import는 `.js` 확장자, `__dirname` 대신 `import.meta.dirname`, 테스트 mock은 `vi.fn()`
- 형제 프로젝트(`~/projects/personal/notion-api-server`)의 `tsconfig.json`·`tsconfig.build.json`·`vitest.config.ts`·`vitest.config.e2e.ts`·`.oxlintrc.json`·`.prettierrc`·`nest-cli.json`·`.gitignore`·`prisma.config.ts`를 그대로 복사해 시작한다(Prisma client 출력 `src/generated/prisma`, gitignore)
- 큐 트랜잭션은 `$transaction(fn, { isolationLevel: 'ReadCommitted' })`, 트랜잭션 안에서 네트워크 I/O(Redis add·외부 호출) 금지
- 조건부 UPDATE(CAS)는 `$executeRaw`로 쓰고 항상 바뀌는 컬럼(`attempt`·`epoch`·`claimed_until`·`updated_at=NOW(3)`)을 포함한다. 시간 비교는 전부 DB `NOW(3)`
- 설계 기본값을 그대로 쓴다: 포트 3200, prefix `nq`, lease 30s, heartbeat 10s, 단계 타임아웃 60s, 콜백 타임아웃 30s, 스윕 15s, 보관 7일, 백오프 base 1s·배수 2·상한 60s·full jitter, attempts 4, HANG 최대 2회, concurrency analyze 2·plan 2·render 8·publish 4·notify 4, `removeOnComplete {age: 3600}`·`removeOnFail {age: 86400}`
- 큐 이름 `video-analyze`·`video-plan`·`video-render`·`video-publish`·`video-notify`·`video-maintenance`, 단계 잡 이름 `step`, 콜백 적용 잡 이름 `apply-callback`(render 큐), 단계 jobId `<stepId>_<epoch>`, 콜백 잡 jobId `cb_<providerRequestId>`, 스케줄러 id `reconcile`·`stale-lease`·`callback-timeout`·`retention`
- 주석을 쓰지 않는다(요청 시 제외). `any`·`as`·`!`·lint 억제 주석 지양

### 계획 단계 결정 (설계 보충)
- **역할 분리는 `manualRegistration`이 아니라 동적 모듈로 한다.** NestJS 문서는 `register()` 전에는 "어떤 BullMQ 컴포넌트도 동작하지 않는다"고 적어 api 역할의 producer까지 막힐 수 있다. `PipelineModule.forRoot({ workers })`·`MaintenanceModule.forRoot({ workers })`가 `APP_ROLE`(bootstrap에서 읽음)에 따라 처리기 provider를 넣거나 뺀다. 설계 분담표의 해당 칸은 Task 3에서 이 결정으로 갱신한다.
- **재시도 결정은 RDB가 내린다.** `StepStateMachine.fail()`이 `retry`/`dead_letter`를 반환하고 처리기는 `retry`면 원래 오류를 다시 던져 BullMQ 백오프를 타고, `dead_letter`면 `UnrecoverableError`를 던진다. HANG 3회째·attempt 소진·PERMANENT 모두 이 경로라 `backoffStrategy`는 `computeBackoffMs(attemptsMade)`만 돌려주면 된다(-1 분기 불필요). RDB `available_at`은 같은 함수의 별도 난수라 BullMQ 지연과 수 초 어긋날 수 있고, 재발행 스윕의 기준은 `updated_at`이므로 `available_at`은 조회용이다.
- **BullMQ `attempts`와 RDB `max_attempts`는 같은 값(`ATTEMPTS_<STEP>`)이다.** stalled 2회(BullMQ `maxStalledCount` 기본 1 초과)로 BullMQ가 처리기 없이 잡을 failed로 보내면 RDB는 RUNNING+만료 lease로 남고 stale-lease 스윕이 epoch+1로 재발행한다.
- **마이그레이션은 형제와 같이 `prisma migrate diff --from-empty --to-schema-datamodel --script`로 `prisma/migrations/0_init/migration.sql`을 만들고, 로컬 적용은 `prisma db push`.** shadow DB 권한이 필요 없다.
- **요청 검증은 `StandardSchemaValidationPipe` + zod**(형제 AGENTS.md). Task 5에서 없으면 `ZodValidationPipe`(`PipeTransform`, 10줄 내)를 `src/common/zod.pipe.ts`에 둔다.
- **스텁 렌더 공급자의 auto 콜백은 `CallbackService.receive()` 직접 호출**이다. 모듈 의존은 `CallbacksModule → (없음)`, `ProvidersModule → CallbacksModule`, `PipelineModule → ProvidersModule·QueueModule·PrismaModule`로 순환이 없다.
- **e2e는 실제 MySQL(`nest_queue`)·Redis를 쓰고** `QUEUE_PREFIX=nq-test`, 테스트마다 표 5개 TRUNCATE(FK 순서: platform_posts·callback_events·step_attempts·video_job_steps·video_jobs)와 큐 6개 `obliterate({ force: true })`. 타이밍은 env로 단축: `BACKOFF_BASE_MS=50`·`BACKOFF_MAX_MS=200`·`STEP_TIMEOUT_MS=300`·`LEASE_MS=1000`·`HEARTBEAT_MS=200`·`CALLBACK_TIMEOUT_MS=500`·`RECONCILE_INTERVAL_MS=500`.

### Review Focus
- 같은 `Idempotency-Key`로 동시에 두 요청이 오면(UNIQUE 경합, P2002) 한쪽은 기존 잡을 200으로 돌려줘야 한다 — Task 5 테스트
- 콜백이 `WAITING_CALLBACK` 커밋보다 먼저 도착하면(행에 `external_request_id` 없음 → `not_found`) apply 잡이 TRANSIENT로 재시도돼야 하고, 끝내 없으면 attempts 소진으로 끝나야 한다 — Task 7 테스트 ④
- 취소가 단계 실행 중에 들어오면 결과 커밋이 `CANCELLED`를 덮어쓰지 않아야 한다 — Task 8 테스트
- 재발행 스윕이 방금 add된 잡(아직 `updated_at` 2×interval 미만)을 중복 add하지 않아야 하고, 같은 jobId add는 no-op이어야 한다 — Task 9 테스트
- `simulate.transientFailures`가 `attempts`보다 크면 DEAD_LETTER(attempt=max)로 끝나야 한다 — Task 6 테스트

---

## 태스크

### Task 1: scaffold-and-prisma

**파일:**
- 생성: `package.json`, `tsconfig.json`, `tsconfig.build.json`, `nest-cli.json`, `vitest.config.ts`, `vitest.config.e2e.ts`, `.oxlintrc.json`, `.prettierrc`, `.gitignore`, `.env.example`, `prisma.config.ts`, `prisma/schema.prisma`, `prisma/migrations/migration_lock.toml`, `prisma/migrations/0_init/migration.sql`, `scripts/mysql-setup.sql`
- 생성: `src/main.ts`, `src/app.module.ts`, `src/config/env.ts`, `src/prisma/prisma.module.ts`, `src/prisma/prisma.service.ts`, `src/health/health.controller.ts`
- 테스트: `src/config/env.spec.ts`, `test/helpers/db.ts`, `test/health.e2e-spec.ts`, `test/prisma-affected-rows.e2e-spec.ts`

**인터페이스:**
- 생산: `envSchema` (zod), `type AppConfig = z.infer<typeof envSchema>`, `loadConfig(source: NodeJS.ProcessEnv): AppConfig` — 키는 설계 환경 변수 전부(`PORT`, `DATABASE_URL`, `REDIS_HOST`, `REDIS_PORT`, `QUEUE_PREFIX`, `APP_ROLE: 'api'|'worker'|'all'`, `WORKER_ID`(기본 `${hostname}:${pid}`), `STEP_TIMEOUT_MS`, `LEASE_MS`, `HEARTBEAT_MS`, `CALLBACK_TIMEOUT_MS`, `RECONCILE_INTERVAL_MS`, `RETENTION_DAYS`, `BACKOFF_BASE_MS`, `BACKOFF_MAX_MS`, `CONCURRENCY_ANALYZE…NOTIFY`, `ATTEMPTS_ANALYZE…NOTIFY`), 숫자는 `z.coerce.number().int().positive()`
- 생산: `ConfigModule.forRoot({ isGlobal: true, validate: loadConfig })` → 주입은 `ConfigService<AppConfig, true>`
- 생산: `PrismaService extends PrismaClient`(형제와 동일, `connectionLimit: 10`), `PrismaModule`(global)
- 생산: Prisma 모델 `VideoJob`·`VideoJobStep`·`StepAttempt`·`CallbackEvent`·`PlatformPost`와 enum `JobStatus`·`StepName`·`StepStatus`·`AttemptOutcome`·`FailureClass` — 컬럼·제약은 설계 「데이터 모델」 표 그대로(`@map` snake_case, `@@map` 복수형 표 이름, `DateTime @db.DateTime(3)`, json은 `Json`)
- 생산: `test/helpers/db.ts` — `truncateAll(prisma: PrismaService): Promise<void>`(표 5개 FK 순서), `createTestApp(overrides?: Partial<Record<keyof AppConfig, string>>): Promise<INestApplication>`(`QUEUE_PREFIX='nq-test'`와 단축 타이밍 기본값 + overrides를 `process.env`에 쓴 뒤 `await import('../../src/app.module.js')`로 **동적 import**(AppModule이 모듈 정의 시점에 `APP_ROLE`을 읽으므로) → 컴파일 → `init()`), `obliterateQueues(app): Promise<void>`(큐 6개 `obliterate({ force: true })`)

- [ ] **Step 1: 실패하는 테스트 작성**
  - `env.spec.ts`: `loadConfig({ DATABASE_URL: 'mysql://u:p@h/db' })`가 기본값(`PORT 3200`, `QUEUE_PREFIX 'nq'`, `APP_ROLE 'all'`, `LEASE_MS 30000`, `ATTEMPTS_ANALYZE 4`, `CONCURRENCY_RENDER 8`)을 채운다; `APP_ROLE: 'x'`·`LEASE_MS: '-1'`·`DATABASE_URL` 누락은 throw
  - `health.e2e-spec.ts`: `GET /health` → 200 `{ ok: true, mysql: true }`(`redis`는 Task 3에서 추가)
  - `prisma-affected-rows.e2e-spec.ts`: 행 하나 만든 뒤 같은 값으로 `updateMany` → `count`를 기록하고, `$executeRaw`로 값이 바뀌지 않는 UPDATE의 반환값을 기록한다. 단언은 "둘 다 number"이고 콘솔에 두 값을 출력한다(결과를 README 함정 절에 적기 위한 실측)
- [ ] **Step 2: 테스트 실행해서 실패 확인** — 실행: `npm test -- src/config`, 기대: FAIL(모듈 없음)
- [ ] **Step 3: 구현**
  - `npm init -y` 후 형제 설정 파일 복사·`name`을 `nest-queue-api-server`로. 의존성: 형제 dependencies에서 `@notionhq/client`·`@nestjs/schedule` 제거, `@nestjs/bullmq`·`bullmq`·`ioredis`·`zod` 추가. scripts에 `db:push: prisma db push`, `db:generate: prisma generate`, `db:migrate:diff: prisma migrate diff --from-empty --to-schema-datamodel prisma/schema.prisma --script > prisma/migrations/0_init/migration.sql`
  - `scripts/mysql-setup.sql`: `CREATE DATABASE nest_queue`, `CREATE USER 'queue'@'172.31.%'`, `GRANT ALL ON nest_queue.* TO 'queue'@'172.31.%'`(형제 파일을 본뜸, 비밀번호는 placeholder)
  - `.env.example`: 설계 환경 변수 전부와 설명. `DATABASE_URL="mysql://queue:***@172.31.64.1:3306/nest_queue"`
  - `main.ts`: `dotenv/config` → `NestFactory.create(AppModule)` → `enableShutdownHooks()` → `listen(PORT)`
  - `HealthController.health(): Promise<{ ok: boolean; mysql: boolean }>` — `SELECT 1`
  - `prisma generate` → `prisma db push`(사용자가 `mysql-setup.sql` 실행 후) → `migrate diff`로 0_init 생성
- [ ] **Step 4: 테스트 통과 확인** — 실행: `npm run lint && npm run build && npm test && npm run test:e2e -- test/health test/prisma-affected-rows`, 기대: PASS, 콘솔에 affected-rows 실측 2값
- [ ] **Step 5: 커밋**

### Task 2: domain-primitives

**파일:**
- 생성: `src/pipeline/errors.ts`, `src/pipeline/backoff.ts`, `src/pipeline/failure-classifier.ts`, `src/pipeline/job-id.ts`, `src/jobs/job-status.ts`, `src/jobs/request-fingerprint.ts`, `src/pipeline/step-order.ts`
- 테스트: 각 파일 옆 `*.spec.ts`

**인터페이스:**
- 생산: `class TransientError extends Error`, `class PermanentError extends Error`, `class HangError extends Error`(단계 타임아웃·AbortSignal 전용)
- 생산: `computeBackoffMs(attempt: number, opts: { baseMs: number; maxMs: number; random?: () => number }): number` — `random() * min(maxMs, baseMs * 2^(attempt-1))`, attempt ≥ 1
- 생산: `classifyFailure(err: unknown): FailureClass` — 설계 「에러 처리」 표: `PermanentError`·zod `ZodError`·Prisma `P2002`/`P2003`·HTTP 400/404(`{ status }` 가진 오류) → PERMANENT; `HangError`·`AbortError`(`err.name === 'AbortError'`) → HANG; `TransientError`·MySQL 1213/1205·`ECONNRESET`/`ETIMEDOUT`·HTTP 429/5xx·그 외 전부 → TRANSIENT
- 생산: `buildStepJobId(stepId: string, epoch: number): string`(`${stepId}_${epoch}`), `parseStepJobId(jobId: string): { stepId: string; epoch: number } | null`, `buildCallbackJobId(providerRequestId: string): string`(`cb_${id}`)
- 생산: `deriveJobStatus(steps: ReadonlyArray<{ status: StepStatus }>, cancelled: boolean): JobStatus` — 설계 파생 규칙(DEAD_LETTER > CANCELLED > COMPLETED(전부) > RUNNING(RUNNING/WAITING_CALLBACK 하나라도) > QUEUED)
- 생산: `requestFingerprint(method: string, path: string, body: unknown): string` — 키 정렬 canonical JSON의 sha256 hex
- 생산: `STEP_ORDER: readonly StepName[]`(ANALYZE, PLAN, RENDER, PUBLISH, NOTIFY), `nextStep(name: StepName): StepName | null`, `queueNameOf(name: StepName): QueueName`

- [ ] **Step 1: 실패하는 테스트 작성** — `backoff.spec`: `random: () => 1`일 때 attempt 1·2·7이 1000·2000·60000(상한); `random: () => 0`은 0; 100회 난수 결과가 `[0, 상한]` 안. `failure-classifier.spec`: 표의 각 신호 → 분류(최소 9케이스, 미분류 `new Error('x')` → TRANSIENT). `job-id.spec`: 왕복, `'abc'`·`'a_b'` → null. `job-status.spec`: 파생 5규칙 각 1케이스 + 우선순위(DEAD_LETTER와 RUNNING 공존 → DEAD_LETTER). `request-fingerprint.spec`: 키 순서 무관 동일, 본문 한 값 차이 → 다름, 64자 hex. `step-order.spec`: `nextStep('NOTIFY') === null`
- [ ] **Step 2: 실행** — `npm test -- src/pipeline src/jobs`, 기대: FAIL
- [ ] **Step 3: 구현** — 위 시그니처대로. 순수 함수, Nest 의존 없음
- [ ] **Step 4: 통과 확인** — `npm run lint && npm test`, 기대: PASS
- [ ] **Step 5: 커밋**

### Task 3: queue-module-and-dispatcher

**파일:**
- 생성: `src/queue/queue.constants.ts`, `src/queue/queue.module.ts`, `src/queue/worker-options.ts`, `src/pipeline/step-dispatcher.ts`
- 수정: `src/health/health.controller.ts`(응답에 `redis: boolean` 추가 — maintenance 큐 주입 후 `(await queue.client).ping() === 'PONG'`), `src/app.module.ts`, `wiki/raw/2026-11-30-job-queue-platform.md` 분담표의 `manualRegistration` 칸 → "역할별 동적 모듈"
- 테스트: `src/pipeline/step-dispatcher.spec.ts`, `test/queue-module.e2e-spec.ts`

**인터페이스:**
- 생산: `QUEUE_NAMES = { ANALYZE: 'video-analyze', …, MAINTENANCE: 'video-maintenance' } as const`, `type QueueName`, `STEP_QUEUES: readonly QueueName[]`(단계 5개), `JOB_NAMES = { STEP: 'step', APPLY_CALLBACK: 'apply-callback', RECONCILE: 'reconcile', STALE_LEASE: 'stale-lease', CALLBACK_TIMEOUT: 'callback-timeout', RETENTION: 'retention' } as const`
- 생산: `QueueModule` — `BullModule.forRootAsync`(`connection {host, port}`, `prefix: QUEUE_PREFIX`, `defaultJobOptions { removeOnComplete: { age: 3600 }, removeOnFail: { age: 86400 } }`) + `registerQueue` 6개, 전부 export
- 생산: `workerOptionsFor(step: StepName, cfg: AppConfig): { concurrency: number; settings: { backoffStrategy: (attemptsMade: number) => number } }` — Task 6 처리기의 `@Processor(name, options)` 두 번째 인자. 데코레이터 인자는 모듈 로드 시점이므로 `loadConfig(process.env)`로 읽는다
- 생산: `StepDispatcher.enqueueStep(step: { id: string; name: StepName; epoch: number }, priority: number): Promise<void>` — `queue.add(JOB_NAMES.STEP, { stepId }, { jobId: buildStepJobId(id, epoch), priority, attempts: ATTEMPTS_<name>, backoff: { type: 'custom' } })`; add 예외는 `Logger.warn` 후 삼킨다(행이 정본, 스윕이 복구). `StepDispatcher.removeStepJob(step): Promise<boolean>`(`queue.getJob` → `remove()` best effort, 실패 false). `StepDispatcher.queueOf(name: StepName): Queue`

- [ ] **Step 1: 실패하는 테스트 작성** — `step-dispatcher.spec`(Queue를 `vi.fn()` add로 모킹): jobId·priority·attempts·`backoff.type==='custom'` 단언, add reject 시 resolve. `queue-module.e2e-spec`: `createTestApp()` 뒤 큐 6개 `getQueueToken` 주입 가능, `queue.opts.prefix === 'nq-test'`, `/health` redis true
- [ ] **Step 2: 실행** — `npm test -- step-dispatcher`, 기대: FAIL
- [ ] **Step 3: 구현** — 위 시그니처대로
- [ ] **Step 4: 통과 확인** — `npm run lint && npm test && npm run test:e2e -- test/queue-module test/health`, 기대: PASS
- [ ] **Step 5: 커밋**

### Task 4: step-state-machine

**파일:**
- 생성: `src/pipeline/step-state-machine.ts`, `src/pipeline/transitions.ts`
- 테스트: `src/pipeline/transitions.spec.ts`, `test/step-state-machine.e2e-spec.ts`

**인터페이스:**
- 소비: Task 1 Prisma 모델, Task 2 `computeBackoffMs`·`nextStep`·`deriveJobStatus`
- 생산: `isTransitionAllowed(from: StepStatus, to: StepStatus): boolean` — 설계 상태 머신 표의 허용 쌍만 true
- 생산: `type NextStep = { id: string; name: StepName; epoch: number; priority: number }` — 커밋 뒤 `StepDispatcher.enqueueStep`에 넘기는 재발행 대상
- 생산: `StepStateMachine`(Injectable, PrismaService·ConfigService 주입) 메서드:
  - `type CreateJobInput = { idempotencyKey: string; requestFingerprint: string; sourceUrl: string; title: string; options: Prisma.InputJsonValue | null; callbackUrl: string | null; priority: number; simulate: Prisma.InputJsonValue | null }`
  - `createJob(input: CreateJobInput): Promise<{ job: VideoJob; firstStep: VideoJobStep }>` — 트랜잭션: job + 단계 5행(ANALYZE QUEUED, 나머지 PENDING, `max_attempts = ATTEMPTS_<name>`)
  - `claim(stepId: string, expectedEpoch: number, workerId: string): Promise<{ claimed: true; step: VideoJobStep; attemptsTotal: number } | { claimed: false; reason: 'epoch' | 'not_claimable' }>` — `attemptsTotal`은 이 단계의 `step_attempts` 총 수(모든 epoch, 이번 시도 포함) — `$executeRaw UPDATE … SET status='RUNNING', attempt=attempt+1, claimed_by, claimed_until=NOW(3)+INTERVAL LEASE_MS, started_at=NOW(3), updated_at=NOW(3) WHERE id=? AND epoch=? AND (status='QUEUED' OR (status='RUNNING' AND claimed_until<NOW(3)))` 후 affected 0이면 행을 읽어 reason 결정; 성공 시 `step_attempts` 행 생성 후 COUNT
  - `heartbeat(stepId, workerId, attempt): Promise<boolean>` — `claimed_until` 연장, `WHERE claimed_by=? AND attempt=? AND status='RUNNING'`
  - `isJobCancelled(jobId): Promise<boolean>`
  - `complete(stepId, owner: { workerId: string; attempt: number }, output: Prisma.InputJsonValue): Promise<{ next: NextStep | null; jobCompleted: boolean } | null>` — 트랜잭션: 소유권 조건 UPDATE(affected 0 → null 반환), attempt outcome COMPLETED, 다음 단계 `PENDING→QUEUED`, 잡 `current_step`·status·`completed_at` 갱신
  - `fail(stepId, owner, failure: { failureClass: FailureClass; error: string }): Promise<{ decision: 'retry'; availableAt: Date } | { decision: 'dead_letter' } | null>` — attempt outcome 기록, HANG 횟수는 `step_attempts WHERE step_id=? AND epoch=? AND outcome='HANG'` COUNT(재투입으로 epoch가 바뀌면 다시 센다); `retry`면 `status='QUEUED', available_at=NOW(3)+computeBackoffMs(attempt)`; `dead_letter`면 `DEAD_LETTER`+잡 DEAD_LETTER
  - `markWaitingCallback(stepId, owner, externalRequestId: string): Promise<boolean>`
  - `applyCallback(externalRequestId: string, result: { status: 'succeeded' | 'failed'; outputUrl?: string; error?: string }): Promise<{ result: 'applied'; next: NextStep | null; jobCompleted: boolean } | { result: 'not_waiting' | 'not_found' }>` — `WAITING_CALLBACK` CAS → succeeded면 `complete`와 같은 전이(내부 `advance(tx, step)` 공유), failed면 DEAD_LETTER(PERMANENT)
  - `requeueWaitingCallback(stepId): Promise<NextStep | 'dead_letter' | null>` — 콜백 타임아웃 폴백이 "모름"일 때: `WAITING_CALLBACK` → attempt<max면 epoch+1·QUEUED·`available_at=NOW(3)`, 아니면 DEAD_LETTER
  - `retryDeadLetter(stepId): Promise<NextStep | null>` — `DEAD_LETTER→QUEUED`, `epoch+1, attempt=0, available_at=NOW(3)`, 잡 status 재파생
  - `discardDeadLetter(stepId): Promise<boolean>` — 잡·비종결 단계 전부 CANCELLED
  - `cancelJob(jobId): Promise<{ cancelled: boolean; removable: Array<{ id: string; name: StepName; epoch: number }> }>` — 종결(COMPLETED/CANCELLED/DEAD_LETTER)이면 `cancelled: false`
  - `requeueStale(stepId): Promise<NextStep | 'dead_letter' | null>` — `RUNNING AND claimed_until<NOW(3)` → attempt<max면 epoch+1 QUEUED, 아니면 DEAD_LETTER
  - 반환하는 `next`/재발행 대상은 호출자가 **커밋 뒤** `StepDispatcher.enqueueStep`을 부른다(이 클래스는 Redis를 모른다)

- [ ] **Step 1: 실패하는 테스트 작성** — `transitions.spec`: 허용 10쌍 true, `COMPLETED→QUEUED`·`PENDING→RUNNING`·`DEAD_LETTER→RUNNING` false. `step-state-machine.e2e-spec`(실 DB, `truncateAll`): ① `createJob` 뒤 단계 5행·첫 단계 QUEUED·잡 QUEUED ② `claim` 성공 attempt=1, 같은 stepId 두 번째 `claim` → `not_claimable`, epoch 불일치 → `epoch` ③ 다른 workerId로 `complete` → null, 소유자 `complete` → next=PLAN QUEUED ④ `fail` TRANSIENT 3회 → retry(available_at > now), 4회째 → dead_letter·잡 DEAD_LETTER ⑤ PERMANENT 1회 → dead_letter ⑥ HANG 2회 retry, 3회째 dead_letter ⑦ `retryDeadLetter` → epoch 2·attempt 0·QUEUED·잡 QUEUED ⑧ `cancelJob` 중 RUNNING 단계가 있으면 그 단계 `complete` → null ⑨ `requeueStale`: `LEASE_MS=1`로 claim 뒤 5ms 대기 → 재발행 대상 반환 ⑩ 마지막 단계 complete → `jobCompleted: true`, `completed_at` 설정 ⑪ `markWaitingCallback` 뒤 `applyCallback(succeeded)` → `applied`·next=PUBLISH, 재호출 → `not_waiting`, 모르는 id → `not_found`; `requeueWaitingCallback` → epoch+1 QUEUED ⑫ 두 번째 epoch에서 claim의 `attemptsTotal`이 이전 epoch 시도까지 센다
- [ ] **Step 2: 실행** — `npm run test:e2e -- test/step-state-machine`, 기대: FAIL
- [ ] **Step 3: 구현** — 위 시그니처대로. 트랜잭션마다 `deriveJobStatus`로 잡 status를 다시 쓴다
- [ ] **Step 4: 통과 확인** — `npm run lint && npm test && npm run test:e2e -- test/step-state-machine`, 기대: PASS
- [ ] **Step 5: 커밋**

### Task 5: jobs-api

**파일:**
- 생성: `src/jobs/jobs.module.ts`, `src/jobs/jobs.controller.ts`, `src/jobs/jobs.service.ts`, `src/jobs/jobs.schemas.ts`, `src/common/zod.pipe.ts`(필요 시)
- 테스트: `test/jobs-api.e2e-spec.ts`

**인터페이스:**
- 소비: Task 4 `StepStateMachine.createJob/cancelJob`, Task 3 `StepDispatcher`, Task 2 `requestFingerprint`
- 생산: `createJobSchema`(zod: `sourceUrl: string.url()`, `title: string.min(1).max(256)`, `options?: record`, `callbackUrl?: string.url()`, `priority?: int 0~10 기본 0`, `simulate?: simulateSchema`), `simulateSchema`(`analyze|plan|render|publish|notify?: 'transient'|'permanent'|'hang'`, `transientFailures?: int ≥1 기본 1`, `renderCallback?: 'auto'|'never' 기본 'auto'`, `renderStatus?: 'succeeded'|'failed'|'unknown' 기본 'unknown'`(타임아웃 폴백 조회 응답)), `type SimulateOptions`
- 생산: `src/jobs/job-view.ts` — `type StepView = { id; name; status; attempt; maxAttempts; epoch; failureClass; lastError; externalRequestId; startedAt; finishedAt }`, `type JobView = { id; status; currentStep; priority; title; sourceUrl; callbackUrl; createdAt; completedAt; steps: StepView[]; attempts: { total: number; lastOutcome: AttemptOutcome | null } }`, `toJobView(job: VideoJob & { steps: VideoJobStep[]; }, attempts: StepAttempt[]): JobView`
- 생산: `JobsService.submit(idempotencyKey: string, body: CreateJobDto, fingerprint: string): Promise<{ kind: 'created' | 'replayed'; job: JobView } | { kind: 'conflict' }>` — 키로 조회 → 없으면 `createJob` 후 **트랜잭션 밖** `enqueueStep`; P2002 경합이면 재조회해 replayed; 지문 다르면 conflict
- 생산: `JobsService.get(id): Promise<JobView | null>`(잡 + 단계 + 시도 요약 `{ attempts: number; lastOutcome }`), `list(status?: JobStatus, limit = 50)`, `cancel(id): Promise<JobView | 'terminal' | null>`(cancelJob 뒤 removable마다 `removeStepJob`)
- 생산: `JobsController` 라우트·응답 코드는 설계 「인터페이스」 표(202/200+`Idempotent-Replayed: true`/422/400/409/404)

- [ ] **Step 1: 실패하는 테스트 작성** — `jobs-api.e2e-spec`(`APP_ROLE=api`라 처리되지 않음): ① 202, 본문 `jobId`·`status: 'QUEUED'`·`statusUrl`, DB 단계 5행, Redis `video-analyze` waiting 1 ② 같은 키·같은 본문 → 200 + 헤더, 잡 수 1 ③ 같은 키·다른 title → 422 ④ 키 없음 400, `sourceUrl` 비정상 400 ⑤ 같은 키 `Promise.all` 10건 동시 → 202 하나·200 아홉, 잡 1건 ⑥ `GET /jobs/:id` 단계 5개, 없는 id 404 ⑦ `POST /jobs/:id/cancel` → 200 CANCELLED, Redis waiting 0, 재호출 409 ⑧ `GET /jobs?status=CANCELLED` 포함
- [ ] **Step 2: 실행** — `npm run test:e2e -- test/jobs-api`, 기대: FAIL
- [ ] **Step 3: 구현** — 위 시그니처대로. `StandardSchemaValidationPipe` 부재 시 `ZodValidationPipe` 작성
- [ ] **Step 4: 통과 확인** — `npm run lint && npm test && npm run test:e2e -- test/jobs-api`, 기대: PASS
- [ ] **Step 5: 커밋**

### Task 6: providers-and-step-processors

**파일:**
- 생성: `src/providers/providers.module.ts`, `src/providers/interfaces.ts`, `src/providers/simulation.ts`, `src/providers/stubs/llm-analyzer.stub.ts`, `src/providers/stubs/render-provider.stub.ts`, `src/providers/stubs/publish-platform.stub.ts`, `src/providers/stubs/webhook-sender.stub.ts`
- 생성: `src/pipeline/pipeline.module.ts`, `src/pipeline/step-processor.base.ts`, `src/pipeline/processors/analyze.processor.ts`, `plan.processor.ts`, `render.processor.ts`, `publish.processor.ts`, `notify.processor.ts`
- 수정: `src/app.module.ts`(`PipelineModule.forRoot({ workers: APP_ROLE !== 'api' })`)
- 테스트: `src/providers/simulation.spec.ts`, `src/pipeline/step-processor.base.spec.ts`, `test/pipeline-happy-path.e2e-spec.ts`, `test/pipeline-retry.e2e-spec.ts`

**인터페이스:**
- 소비: Task 4 `StepStateMachine`, Task 3 `StepDispatcher`·`workerOptionsFor`·`QUEUE_NAMES`, Task 2 errors·`classifyFailure`
- 생산: 토큰 `LLM_ANALYZER`·`RENDER_PROVIDER`·`PUBLISH_PLATFORM`·`WEBHOOK_SENDER`(`Symbol`)와 인터페이스 `LlmAnalyzer.analyze(input: { sourceUrl; title }, signal): Promise<{ transcript: string; summary: string }>`, `RenderProvider.submit(input: { jobId; plan }, signal): Promise<{ requestId: string }>` + `getStatus(requestId): Promise<'succeeded' | 'failed' | 'unknown'>`, `PublishPlatform.publish(input, signal): Promise<{ platformPostId: string }>`, `WebhookSender.send(url: string, payload: unknown, signal): Promise<void>`
- 생산: `applySimulation(step: StepName, simulate: SimulateOptions | null, attemptsTotal: number, signal: AbortSignal): Promise<void>` — `transient`면 `attemptsTotal <= transientFailures`일 때 `TransientError`(epoch를 넘어 누적 — DLQ 재투입 뒤 성공을 시뮬레이션하기 위함), `permanent`면 `PermanentError`, `hang`이면 signal abort까지 대기 후 `HangError`
- 생산: `StubRenderProvider` — `submit`은 `requestId = randomUUID()`를 돌려주고 `simulate.renderCallback === 'auto'`면 200ms 뒤 `CallbackService.receive({ providerRequestId, status: 'succeeded', outputUrl })`(Task 7 — 이 태스크에서는 `RENDER_CALLBACK_SINK` 토큰에 `{ receive }` 인터페이스만 두고 Task 7이 구현을 바인딩; 그때까지 no-op sink 제공). `getStatus`는 submit 때 `requestId → simulate.renderStatus`를 넣어 둔 메모리 맵에서 돌려준다(없으면 `unknown`)
- 생산: `abstract class StepProcessorBase extends WorkerHost` — `constructor(stateMachine, dispatcher, config)`, `abstract readonly stepName: StepName`, `abstract run(ctx: StepContext): Promise<StepOutcome>`, `process(job: Job<{ stepId: string }>)`가 설계 「처리기 공통 흐름」 1~8을 고정: epoch 비교 → claim → heartbeat 타이머(`setInterval(HEARTBEAT_MS)`) → 취소 확인 → `AbortSignal.timeout(STEP_TIMEOUT_MS)`로 `run` → `complete`(next 있으면 커밋 뒤 `enqueueStep`) / `waiting_callback`이면 `markWaitingCallback` → 실패 시 `classifyFailure` → `fail` → `retry`면 rethrow, `dead_letter`면 `throw new UnrecoverableError(message)` → `complete`/`fail`이 null(소유권 상실·취소됨)이면 로그만 남기고 정상 반환 → finally heartbeat 정지. `type StepContext = { job: VideoJob; step: VideoJobStep; attempt: number; attemptsTotal: number; simulate: SimulateOptions | null; signal: AbortSignal }`, `type StepOutcome = { kind: 'completed'; output: Prisma.InputJsonValue } | { kind: 'waiting_callback'; externalRequestId: string }`
- 생산: 처리기 5개 `@Processor(QUEUE_NAMES.X, workerOptionsFor('X', cfg))`. analyze → `LlmAnalyzer`; plan → output `{ scenes: n }`; render → `RenderProvider.submit` 후 `waiting_callback`; publish → `platform_posts` upsert(UNIQUE `platform_post_id`·`(job_id, platform)`, 중복이면 기존 사용); notify → `callbackUrl` 있으면 `WebhookSender.send`, 없으면 skip. render 처리기는 `job.name === 'apply-callback'`도 분기한다(Task 7이 채움, 여기서는 throw `UnrecoverableError('not implemented')`)
- 생산: `PipelineModule.forRoot({ workers: boolean }): DynamicModule` — `workers`가 false면 처리기 provider 제외

- [ ] **Step 1: 실패하는 테스트 작성** — `simulation.spec`: transient 1회 설정 시 attemptsTotal 1 throw·2 통과, permanent throw, hang은 abort 뒤 `HangError`. `step-processor.base.spec`(stateMachine·dispatcher `vi.fn()`): claim 실패 → run 미호출·반환; complete next 있음 → `enqueueStep` 호출이 `complete` resolve **이후**; fail retry → 원래 오류 rethrow; fail dead_letter → `UnrecoverableError`; fail null → throw 없이 반환; 옛 epoch → no-op. `pipeline-happy-path.e2e-spec`(`APP_ROLE=all`, `renderCallback: 'auto'`): POST 뒤 `waitFor(status === 'COMPLETED', 10s)`, 단계 5개 COMPLETED·attempt 1·`step_attempts` 5행, `platform_posts` 1행, 잡 `completed_at`. `pipeline-retry.e2e-spec`: ① `analyze: 'transient', transientFailures: 2` → COMPLETED, ANALYZE attempt 3, attempts outcome [TRANSIENT, TRANSIENT, COMPLETED] ② `plan: 'permanent'` → 잡 DEAD_LETTER, PLAN `failure_class PERMANENT`, RENDER PENDING ③ `analyze: 'hang'`(STEP_TIMEOUT 300ms) → attempt 3 뒤 DEAD_LETTER, outcome HANG×3 ④ `transientFailures: 10` → DEAD_LETTER, attempt=4
- [ ] **Step 2: 실행** — `npm test -- src/pipeline src/providers`, 기대: FAIL
- [ ] **Step 3: 구현** — 위 시그니처대로
- [ ] **Step 4: 통과 확인** — `npm run lint && npm test && npm run test:e2e -- test/pipeline-happy-path test/pipeline-retry`, 기대: PASS
- [ ] **Step 5: 커밋**

### Task 7: render-callbacks

**파일:**
- 생성: `src/callbacks/callbacks.module.ts`, `src/callbacks/callbacks.controller.ts`, `src/callbacks/callbacks.service.ts`, `src/callbacks/callbacks.schemas.ts`
- 수정: `src/providers/providers.module.ts`(`RENDER_CALLBACK_SINK` → `CallbackService`), `src/pipeline/processors/render.processor.ts`(`apply-callback` 분기), `src/app.module.ts`
- 테스트: `test/render-callback.e2e-spec.ts`

**인터페이스:**
- 소비: Task 4 `applyCallback`, Task 3 `StepDispatcher.queueOf('RENDER')`, Task 2 `buildCallbackJobId`
- 생산: `renderCallbackSchema`(`providerRequestId: string.min(1)`, `status: 'succeeded' | 'failed'`, `outputUrl?: url`, `error?: string`)
- 생산: `CallbackService.receive(payload: RenderCallback): Promise<{ accepted: true; duplicate: boolean }>` — `callback_events` create, P2002면 `duplicate: true`; 트랜잭션 밖에서 render 큐에 `add('apply-callback', { providerRequestId }, { jobId: buildCallbackJobId(id), attempts: ATTEMPTS_RENDER, backoff: { type: 'custom' } })`
- 생산: `CallbackService.apply(providerRequestId): Promise<'applied' | 'duplicate' | 'retry'>` — 이벤트 읽기 → `stateMachine.applyCallback` → `result: 'applied'`면 `applied_at` 기록 + `next` 있으면 `enqueueStep`; `not_waiting`이면 `duplicate`(로그); `not_found`면 `retry`(render 처리기가 `TransientError`를 던져 BullMQ 재시도)
- 생산: `POST /callbacks/render` → 200 `{ accepted, duplicate }`

- [ ] **Step 1: 실패하는 테스트 작성** — `render-callback.e2e-spec`(`APP_ROLE=all`): ① `renderCallback: 'never'` → `waitFor(RENDER WAITING_CALLBACK)`, `external_request_id` 존재 → HTTP 콜백 succeeded → 잡 COMPLETED, `callback_events.applied_at` 설정 ② 같은 콜백 재전송 → `{ accepted: true, duplicate: true }`, 상태 불변 ③ 콜백 `status: 'failed'` → RENDER DEAD_LETTER(PERMANENT), 잡 DEAD_LETTER ④ 존재하지 않는 providerRequestId 콜백 → 200, apply 잡이 재시도되다가(attempts 소진) failed, DB 영향 없음 ⑤ 본문 검증 실패 400
- [ ] **Step 2: 실행** — `npm run test:e2e -- test/render-callback`, 기대: FAIL
- [ ] **Step 3: 구현** — 위 시그니처대로
- [ ] **Step 4: 통과 확인** — `npm run lint && npm test && npm run test:e2e -- test/render-callback test/pipeline-happy-path`, 기대: PASS
- [ ] **Step 5: 커밋**

### Task 8: dead-letter-api-and-cancel

**파일:**
- 생성: `src/jobs/dead-letters.controller.ts`
- 수정: `src/jobs/jobs.service.ts`(`listDeadLetters`, `retryDeadLetter`, `discardDeadLetter`), `src/jobs/jobs.module.ts`
- 테스트: `test/dead-letters.e2e-spec.ts`, `test/cancel.e2e-spec.ts`

**인터페이스:**
- 소비: Task 4 `retryDeadLetter`·`discardDeadLetter`·`cancelJob`, Task 3 `enqueueStep`
- 생산: `JobsService.listDeadLetters(): Promise<DeadLetterView[]>`(`{ stepId, jobId, stepName, attempt, failureClass, lastError, title, updatedAt }`), `retryDeadLetter(stepId): Promise<StepView | 'not_dead_letter' | null>`(전이 뒤 커밋 밖 `enqueueStep`), `discardDeadLetter(stepId): Promise<JobView | 'not_dead_letter' | null>`
- 생산: `GET /dead-letters` 200, `POST /dead-letters/:stepId/retry` 200/409/404, `POST /dead-letters/:stepId/discard` 200/409/404

- [ ] **Step 1: 실패하는 테스트 작성** — `dead-letters.e2e-spec`: ① `plan: 'transient', transientFailures: 5`(attempts 4 소진 → DEAD_LETTER, 목록 1건·`failureClass TRANSIENT`) → `POST /dead-letters/:stepId/retry` 200 → 5번째 누적 시도 실패 뒤 6번째 성공 → 잡 COMPLETED, PLAN epoch 2·attempt 2 ② retry를 DEAD_LETTER 아닌 단계에 → 409 ③ discard → 잡 CANCELLED, 후속 단계 CANCELLED. `cancel.e2e-spec`: ① `analyze: 'hang'` 실행 중 `POST /jobs/:id/cancel` → 200, 이후 ANALYZE 상태가 CANCELLED로 유지(타임아웃 뒤 fail이 덮지 않음), PLAN 미실행 ② QUEUED 상태 취소 뒤 Redis 잡 없음
- [ ] **Step 2: 실행** — `npm run test:e2e -- test/dead-letters test/cancel`, 기대: FAIL
- [ ] **Step 3: 구현** — 위 시그니처대로. `fail`·`complete`는 `WHERE status='RUNNING'`이라 CANCELLED를 덮지 못한다는 점을 그대로 쓴다
- [ ] **Step 4: 통과 확인** — `npm run lint && npm test && npm run test:e2e -- test/dead-letters test/cancel`, 기대: PASS
- [ ] **Step 5: 커밋**

### Task 9: maintenance-and-stats

**파일:**
- 생성: `src/maintenance/maintenance.module.ts`, `src/maintenance/maintenance.service.ts`, `src/maintenance/maintenance.processor.ts`, `src/maintenance/maintenance.scheduler.ts`, `src/maintenance/queues.controller.ts`
- 수정: `src/app.module.ts`
- 테스트: `src/maintenance/maintenance.service.spec.ts`, `test/maintenance.e2e-spec.ts`, `test/queue-stats.e2e-spec.ts`

**인터페이스:**
- 소비: Task 4 `requeueStale`·`applyCallback`, Task 3 `StepDispatcher`·큐 6개, Task 6 `RenderProvider.getStatus`
- 생산: `MaintenanceService.reconcileQueued(): Promise<number>` — `QUEUED AND updated_at < NOW(3) - 2×RECONCILE_INTERVAL_MS` 행마다 `queue.getJob(jobId)` 없으면 `enqueueStep`; `recoverStaleLeases(): Promise<number>` — `RUNNING AND claimed_until < NOW(3)` → `requeueStale` → add; `resolveCallbackTimeouts(): Promise<number>` — `WAITING_CALLBACK AND updated_at < NOW(3) - CALLBACK_TIMEOUT_MS` → `getStatus` → succeeded면 `applyCallback(succeeded)`, failed면 `applyCallback(failed)`, unknown이면 `requeueWaitingCallback` → `NextStep`이면 add; `purgeExpired(): Promise<number>` — 종결 잡 `completed_at`(없으면 `updated_at`) < NOW() - RETENTION_DAYS, 1,000건 단위 `deleteMany`
- 생산: `MaintenanceProcessor`(`@Processor(QUEUE_NAMES.MAINTENANCE, { concurrency: 1 })`, `job.name` switch 4종), `MaintenanceScheduler implements OnApplicationBootstrap` — `upsertJobScheduler(id, { every }, { name })` 4개(every: reconcile·stale-lease = RECONCILE_INTERVAL_MS, callback-timeout = CALLBACK_TIMEOUT_MS, retention = 3,600,000). `MaintenanceModule.forRoot({ workers })`가 false면 processor·scheduler 제외
- 생산: `GET /queues/stats` → `{ queues: Record<QueueName, { waiting; active; delayed; failed; completed }>, db: { queued: number; oldestQueuedAgeMs: number | null } }`

- [ ] **Step 1: 실패하는 테스트 작성** — `maintenance.service.spec`(prisma·queue 모킹): reconcile은 `getJob`이 null인 행만 add; 최근 행(2×interval 미만)은 건너뜀. `maintenance.e2e-spec`(`APP_ROLE=all`, 간격 500ms): ① `StepStateMachine.createJob`을 직접 호출(enqueue 없음 = add 실패 상황) → `updated_at`을 raw UPDATE로 2초 과거로 → `reconcileQueued()` 직접 호출 1 반환 → `getJob` 존재 → 같은 호출 다시 0 → 워커가 처리해 잡 COMPLETED ② `renderCallback: 'never'` + CALLBACK_TIMEOUT 500ms + `renderStatus: 'succeeded'` → 잡 COMPLETED; `renderStatus: 'failed'` → RENDER DEAD_LETTER; 기본 `unknown`이면 `requeueWaitingCallback`으로 RENDER가 QUEUED(epoch 2)로 돌아가 다시 WAITING_CALLBACK ③ 완료 잡의 `completed_at`을 8일 전으로 UPDATE → `purgeExpired()` 1, 단계·시도 행 cascade 삭제 ④ 스케줄러 4개가 `getJobSchedulers()`에 존재. `queue-stats.e2e-spec`: 접수 2건(`APP_ROLE=api`) → `db.queued === 2`, `queues['video-analyze'].waiting === 2`, `oldestQueuedAgeMs ≥ 0`
- [ ] **Step 2: 실행** — `npm run test:e2e -- test/maintenance test/queue-stats`, 기대: FAIL
- [ ] **Step 3: 구현** — 위 시그니처대로
- [ ] **Step 4: 통과 확인** — `npm run lint && npm test && npm run test:e2e`, 기대: 전부 PASS
- [ ] **Step 5: 커밋**

### Task 10: readme-and-final-gates

**파일:**
- 생성: `README.md`
- 수정: `.env.example`(검토), `package.json`(scripts 정리)
- 테스트: 기존 전체

**인터페이스:** 없음

- [ ] **Step 1: README 목차 고정** — 1. 개요(비즈몽 추론 구성과 목적) 2. 시스템 아키텍처(Mermaid flowchart: 요청자 → API → MySQL/Redis → 워커 → 공급자 스텁 → 콜백) 3. 데이터 모델(표 5개 요약 + ER Mermaid) 4. 단계 상태 머신(Mermaid stateDiagram + 전이 표) 5. 처리기 공통 흐름(8단계) 6. BullMQ / 애플리케이션 분담표(설계 표 + 동적 모듈 결정) 7. 실패 분류·백오프·DLQ 운영 8. Redis 유실 복구와 maintenance 4종 9. 외부 콜백 흐름 10. API 표 11. 환경 변수 표 12. 로컬 실행(`mysql-setup.sql` → `.env` → `npm run db:push` → `npm run start:dev`)과 테스트 13. 3시스템 비교 요약(nemo-aps `ui_async_job` / nemo-etl `etl_run_requests` / 이 구현 — intent 「업무 배경」 기준 재시도·백오프·DLQ·우선순위·선점 방식·멱등) 14. 함정과 실측(Task 1 affected-rows 결과, MySQL READ COMMITTED, 콜백 선착, 샌드박스 전환 지점, 보관 대안 월 파티션)
- [ ] **Step 2: 작성** — 설계 문서를 복사하지 말고 README 독자(처음 보는 개발자) 기준으로 다시 쓴다. 코드 식별자는 실제 파일·클래스명과 일치시킨다
- [ ] **Step 3: 최종 게이트** — `npm run lint && npm run build && npm test && npm run test:e2e`, 기대: 전부 PASS; `npm run start:dev`로 기동해 `curl -XPOST localhost:3200/jobs` 1건 완료 확인(`GET /jobs/:id` COMPLETED)
- [ ] **Step 4: DoD 대조** — intent DoD 8항목 각각에 증명 테스트 파일명을 적어 통합본 `## 결정 기록` 아래 `## 완료 증거` 절로 추가
- [ ] **Step 5: 커밋**

=== 이슈 트래커 태스크-이슈 매핑 ===
project: (사용 안 함)
parentIssue: (사용 안 함)
taskIssues: (사용 안 함)

- Artifact 리뷰: md

## 완료 증거 (2026-12-01)

| # | intent DoD | 증명 |
|---|---|---|
| 1 | `POST /jobs` 접수 → RDB 행 + BullMQ 잡 → `QUEUED` | `test/jobs-api.e2e-spec.ts` "accepts a new job with 202…"(Redis `getJob` 직접 확인). 설계 변경: 같은 트랜잭션 add가 아니라 **커밋 뒤 add + reconcile 재발행 스윕**(`test/maintenance.e2e-spec.ts` "reconcileQueued re-adds…") |
| 2 | 같은 `Idempotency-Key` 재요청은 기존 응답 | `test/jobs-api.e2e-spec.ts` replay 200·다른 본문 422·동시 10건 1잡 |
| 3 | TRANSIENT 지수 백오프 재시도, PERMANENT 즉시 DLQ | 단위 `backoff.spec`·`failure-classifier.spec`·`step-processor.base.spec`·`worker-options.spec`; e2e `test/pipeline-retry.e2e-spec.ts`·`test/step-state-machine.e2e-spec.ts` |
| 4 | attempts 소진 → `DEAD_LETTER`, 재투입 API | `test/pipeline-retry.e2e-spec.ts` "transient x10…"; `test/dead-letters.e2e-spec.ts` ①. 라우트는 intent의 `/jobs/:id/retry`가 아니라 단계 단위 `POST /dead-letters/:stepId/retry` |
| 5 | hang(stalled) 회수·재시도, RDB 정합 | 단위 `step-processor.base.spec`(HANG·heartbeat)·`maintenance.service.spec`(stale); e2e `test/step-state-machine.e2e-spec.ts`(lease 만료 가로채기·epoch+1·HANG 3회 DLQ)·`test/pipeline-retry.e2e-spec.ts` "analyze hang…" |
| 6 | 다단계가 단계별 큐를 거쳐 완료, 전이 기록 | `test/pipeline-happy-path.e2e-spec.ts`(5단계·attempt 5행·callback_events·platform_posts), `test/render-callback.e2e-spec.ts` |
| 7 | README에 Mermaid 다이어그램·상태 머신·스키마·분담표·근거 | `README.md` 2·3·4·6·8·9·14절 (사람 확인) |
| 8 | lint·test·test:e2e·build 통과 | 2026-12-01 Task 10 게이트: 단위 150·e2e 66 PASS, `PORT=3299` 스모크 접수→COMPLETED |

## 결정 기록

- 2026-11-30 접근 A(RDB 정본 + BullMQ 전달), 정합 장치 A(단계 행 outbox + 재발행 스윕), 섹션 1~5 사용자 승인
- 2026-12-01 구현 완료. 최종 리뷰에서 RENDER가 공급자 호출 뒤 WAITING_CALLBACK을 커밋하던 것을 설계대로 "커밋 → 트랜잭션 밖 호출(StepOutcome.afterCommit)"로 고치고(abb8fbf), 성공 단계의 failure_class·last_error를 지우도록 complete/applyCallback을 바꿨다. 이연 Minor: APP_ROLE=worker가 all과 동일(HTTP 항상 기동), 취소 시 열린 step_attempts 미종결, markWaitingCallback이 claimed_by 유지, applyCallback은 external_request_id findFirst(비유니크), 콜백 엔드포인트 인증 없음, RenderProvider.getStatus가 outputUrl 미반환, deploy 스크립트·@nestjs/mau 미사용
- 2026-12-01 DB 세션 타임존을 UTC로 고정(`PrismaMariaDb({ timezone: 'Z' })`). Task 4 실측: MySQL 세션 time_zone이 SYSTEM(KST)이면 `NOW(3)`로 쓴 `available_at`·`claimed_until`을 Prisma(어댑터가 DATETIME을 UTC로 읽음)로 읽을 때 9시간 어긋나고 `@default(now())` 컬럼과도 어긋난다. README 함정 절 대상
- 2026-12-01 jobId 구분자를 `:`에서 `_`로 변경(Task 3 실측: bullmq 6.7 `Job.validateOptions`가 `:` 포함 custom jobId를 거부, 3토막 예외는 삭제 예고된 호환 경로). 단계 `<stepId>_<epoch>`, 콜백 `cb_<providerRequestId>`
- 2026-12-01 설계 통합본 사용자 승인 (이전 세션 승인 질문이 네트워크 중단으로 유실되어 재확인). 브랜치 `feature/job-queue-platform`, in-place(빈 main이라 worktree 불가)
