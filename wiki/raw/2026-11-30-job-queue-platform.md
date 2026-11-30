---
type: decision
project: shared
status: approved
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

**정합 장치 A. 단계 행 = outbox + 재발행 스윕** (사용자 승인). 접수·전이 트랜잭션이 행을 `QUEUED`로 커밋한 뒤 `queue.add(jobId = "<stepId>:<epoch>")`를 호출한다. add가 실패하거나 Redis가 비어도 행이 남고, maintenance 스윕이 `QUEUED`인데 Redis에 없는 행을 다시 add한다. jobId가 행 id + epoch라 재발행은 멱등이다.

이유: 분석 세션 추론과 1:1 대응, Redis(appendonly=no) 유실에도 RDB에서 복구, "애플리케이션의 몫"이 코드로 드러남, Prisma 7 MariaDB 어댑터와 `@nestjs/outbox` 호환 미검증 리스크 회피.

## 아키텍처

```
요청자 ──POST /jobs (Idempotency-Key)──> NestJS API (APP_ROLE=api|worker|all)
                                          │ 트랜잭션(READ COMMITTED): video_jobs + video_job_steps 5행(첫 단계 QUEUED, 나머지 PENDING)
                                          │ 커밋 뒤: queue.add(name, {stepId}, {jobId: `${stepId}:${epoch}`, priority})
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
| `manualRegistration` + `BullRegistrar`로 역할 분리 | 단계 타임아웃(AbortSignal), 취소 체크포인트 |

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

공급자 호출 전 `WAITING_CALLBACK + external_request_id` 커밋 → 트랜잭션 밖에서 호출 → 공급자 스텁은 `simulate.renderCallback`이 `auto`면 지연 뒤 `CallbackService.receive()`를 직접 호출(e2e는 HTTP로도 보냄), `never`면 보내지 않음 → `POST /callbacks/render`는 `callback_events` upsert(중복이면 기존 반환) 후 즉시 200, `apply-callback` 잡(jobId `cb:<provider_request_id>`)을 render 큐에 add → apply 처리기가 CAS 전이 후 `applied_at` 기록, affected 0이면 "이미 처리/타임아웃" 로그만. 콜백이 행보다 먼저 오면 apply가 TRANSIENT로 재시도된다.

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

## 결정 기록

- 2026-11-30 접근 A(RDB 정본 + BullMQ 전달), 정합 장치 A(단계 행 outbox + 재발행 스윕), 섹션 1~5 사용자 승인
- 2026-12-01 설계 통합본 사용자 승인 (이전 세션 승인 질문이 네트워크 중단으로 유실되어 재확인). 브랜치 `feature/job-queue-platform`, in-place(빈 main이라 worktree 불가)
