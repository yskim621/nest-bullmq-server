---
title: 큐 플랫폼 운영 복원력 보강 — Rate Limit·테넌트 공정성·HITL 검수·DLQ 알람·관측성
type: source
status: accepted
accepted: 2026-12-01
requester: 세션 사용자 (karl / yskim621)
source: 대화 — 사용자가 제시한 면접 답변 구조 3영역(비동기 큐·트래픽 제어 / 상태 머신·재개·HITL / 외부 API 장애 복구·웹훅·관측성)
dooray: 사용 안 함
---

## 업무 배경
- 2026-12-01 완료된 `job-queue-platform`(wiki/raw/2026-11-30-job-queue-platform.md, published)은 비즈몽 추론 구성을 NestJS + MySQL + BullMQ로 구현한 레퍼런스다. (출처: 통합본 완료 증거)
- 사용자가 같은 주제의 면접 답변 구조를 정리했고, 거기서 제시한 해법이 코드에 실제로 있는지 대조해 없으면 적용하기를 원한다. (출처: 사용자 요청 원문)
- 메인 세션이 코드 grep으로 갭을 확정했다(2026-12-01): 있음 12건, 부분 1건, 없음 6건. (출처: 세션 대조 표)

## 문제
- 면접에서 말하는 해법 중 코드로 보여 줄 수 없는 항목이 6개 있다 — 외부 벤더 Rate Limiter·429 대응, 테넌트 공정성, HITL 검수 대기, DLQ 알람, correlation id·비용/실패율 지표, Durable Workflow 전환 기준(문서). (출처: 세션 대조 표)
- render 공급자 요청 id가 `randomUUID()`라 재시도(epoch)마다 새 id가 나가, 공급자 쪽 중복 렌더를 결정적 키(job+step+epoch)로 차단한다고 말할 수 없다. (출처: `src/pipeline/processors/render.processor.ts`)

## 의도
- 사용자가 제시한 3영역 해법이 모두 코드와 테스트로 존재해, README의 "애플리케이션이 맡는 것" 표와 면접 답변이 1:1로 대응하게 한다. (출처: 사용자 요청 원문)

## 성공 지표
- 갭 6건 + 부분 1건 → 전부 구현·테스트됨(0/7 → 7/7) — 확인: 통합본 완료 증거 표, 머지 전
- 기존 게이트 유지: lint·build·단위·e2e 전부 PASS(현재 154/67) — 확인: 명령, 머지 전

## 범위
- 포함: (1) 큐별 Rate Limiter(BullMQ `limiter`)와 429 수신 시 워커 일시 정지(`rateLimit`) (2) 테넌트 식별자와 테넌트별 동시 실행 상한(공정성) (3) HITL 검수 대기 상태와 승인/반려 API, 승인 시 수정 메타데이터를 새 버전으로 저장하고 RENDER만 재큐 (4) DEAD_LETTER 진입 알람(알람 sink 인터페이스 + 웹훅/로그 스텁) (5) correlation id(=jobId) 로그·공급자 호출·콜백 관통, 단계별 소요·비용·실패율 지표(`/queues/stats` 확장 또는 별도 엔드포인트) (6) render 공급자 요청 id를 결정적 키(`<stepId>_<epoch>`)로 (7) README: 분담표·상태 머신·API 갱신, Durable Workflow(Temporal/Step Functions) 전환 기준 절
- 제외: 실제 Slack 연동(웹훅 URL 호출 스텁까지), 오토스케일러 구현(지표 노출까지), S3 산출물 저장, 인증/인가, 프론트엔드 검수 UI

## DoD
- `simulate`로 429를 내는 공급자 호출이 있으면 그 큐의 워커가 설정 시간 일시 정지하고, 큐별 limiter(max/duration)가 env로 설정된다 — 확인: 단위·e2e
- 같은 테넌트의 잡이 상한을 넘으면 초과분은 다른 테넌트 잡을 막지 않고 지연 재시도(attempt 미소모)된다 — 확인: e2e
- 검수 필수 잡은 PLAN 뒤 `WAITING_REVIEW`로 멈추고, 승인(수정 메타데이터 포함) 시 PLAN output 새 버전 저장 + RENDER만 QUEUED, 반려 시 CANCELLED — 확인: e2e
- 단계가 DEAD_LETTER가 되면 알람 sink가 1회 호출된다(웹훅 URL 설정 시 HTTP, 없으면 로그) — 확인: 단위·e2e
- 모든 워커·콜백 로그와 공급자 호출 입력에 correlation id(jobId)가 포함되고, 지표 엔드포인트가 단계별 시도 수·실패율·평균 소요·누적 비용을 돌려준다 — 확인: e2e
- render 요청 id가 `<stepId>_<epoch>`로 결정적이며 같은 epoch 재시도에서 공급자에 같은 id가 간다 — 확인: 단위
- README 분담표·API 표·상태 머신·환경 변수 갱신과 Durable Workflow 전환 기준 절 — 확인: 사람 확인
- `npm run lint`, `npm run build`, `npm test`, `npm run test:e2e` 통과 — 확인: 명령

## 제약
- 기존 스택·규칙 유지(NestJS 12 ESM, Prisma 7 MariaDB 어댑터, bullmq 6.7, zod, 주석·any·as 금지). (출처: 기존 통합본 전역 제약)
- Prisma 스키마 변경은 `prisma/migrations/0_init` 갱신(`migrate diff`) + 로컬 `db push`. e2e는 실 MySQL·Redis.
- BullMQ 6의 실제 API를 `node_modules` d.ts로 확인해 쓴다(`WorkerOptions.limiter`, `Worker.rateLimit`, `RateLimitError`, `DelayedError`·`moveToDelayed`).
- 기존 e2e 67건이 깨지지 않아야 한다(검수는 기본 꺼짐, 테넌트 상한은 기본 충분히 크게).

## 미결 질문
- [x] 테넌트 식별자 → 답변: 요청 본문 `tenantId`(선택, 기본 `default`), `video_jobs.tenant_id` + 인덱스, 상한 env `TENANT_MAX_ACTIVE`(기본 2). 2026-12-01 사용자 선택
- [x] HITL 위치·활성화 → 답변: PLAN 뒤 REVIEW 단계 삽입(ANALYZE→PLAN→REVIEW→RENDER→PUBLISH→NOTIFY), `reviewRequired` 요청 필드(기본 false면 자동 통과), `POST /jobs/:id/review { decision, plan? }`. 2026-12-01 사용자 선택
- [x] DLQ 알람 전달 → 답변: `ALERT_WEBHOOK_URL` 설정 시 HTTP POST(Slack incoming webhook 호환 `{ text }`), 없으면 로그. 2026-12-01 에이전트 기본값(사용자 고지)
- [x] 작업 브랜치 → 답변: in-place 피처 브랜치 `feature/queue-resilience-hardening`. 2026-12-01 사용자 선택

## 변경 이력
- 2026-12-01 구현 완료·검증 통과(단위 204·e2e 84·검수 흐름 스모크). 문제를 풀었는가: 예 — 갭 6건+부분 1건 전부 코드·테스트로 존재(7/7). 미결 4건 전부 답변·반영. 설계 이탈 2건은 실측 근거로 기록(429 뒤 DelayedError, started_at DB 시계)
- 2026-12-01 수락. 미결 4건 답변 반영
- 2026-12-01 최초 작성 (사용자 요청 + 세션 갭 대조)
