---
title: 비즈몽 추론 구성을 바탕으로 한 NestJS + MySQL + Prisma + BullMQ 비동기 잡 큐 시스템 구현
type: source
status: accepted
accepted: 2026-11-30
requester: 세션 사용자 (karl)
source: 대화 | file:~/.claude/projects/-home-karl-projects-nemo-aps-nemo-message-queue-system-diagram/8b8b3aeb-2958-486d-bd8e-63f4fa427ae2.jsonl (분석 세션 다이제스트)
dooray: 사용 안 함
---

## 업무 배경
- 2026-11-24~30 분석 세션(8b8b3aeb)에서 르몽(비즈몽) Backend Engineer 공고의 "Message Queue 기반 비동기 작업" 요구를 기준으로 nemo-aps `ui_async_job`·nemo-etl `etl_run_requests`·대규모 브로커 MQ를 비교하고, 비즈몽의 큐 구성을 "BullMQ(Redis) 전달 + RDB 상태 정본 + 단계별 큐 + 외부 콜백"으로 추론했다. (출처: 세션 다이제스트 1118줄 종합 리포트)
- 그 추론을 코드로 옮겨 실제 동작하는 레퍼런스 구현을 개인 프로젝트(`~/projects/personal`)에 남기려는 것이 지금의 요청이다. (출처: 사용자 요청 원문)
- 목적은 학습·포트폴리오용 레퍼런스 구현이다. (추정 — 사용자가 용도를 명시하지 않음)

## 문제
- 분석 결과가 세션 리포트로만 존재하고 동작하는 코드가 없다. 재시도·백오프·DLQ·멱등·outbox·상태 머신 같은 "애플리케이션의 몫"이 설계 문장으로만 남아 있어 검증·시연이 불가능하다. (출처: 다이제스트 「미해결·다음 액션」 "리포트 제안 사항은 전부 미구현")
- 실제 사례: 분석 세션에서 "BullMQ PostgreSQL 백엔드 성숙도", "실패 분류·DLQ 운영·처리 멱등성·outbox는 직접 설계" 항목이 확인 불가로 남았다 — 코드가 없으니 끝까지 못 간 것이다. (출처: 다이제스트 965줄·808줄)

## 의도
- 사용자(karl)가 비즈몽식 비동기 잡 플랫폼을 NestJS + MySQL + Prisma + BullMQ로 처음부터 끝까지 구현해, 큐 시스템 기능 전체와 애플리케이션이 직접 설계해야 하는 부분(1차)을 모두 갖춘 서버를 만들고, 시스템 아키텍처를 README에 남긴다. (출처: 사용자 요청 원문)

## 성공 지표
- 분석 세션이 "애플리케이션의 몫"으로 분류한 항목(실패 분류 TRANSIENT/HANG/PERMANENT, DLQ 운영, 처리 멱등성, 상태 머신, Redis 내구성 보완(outbox), 잔여 정리)의 구현 커버리지 — 지금 0/6 → 목표 6/6 — 확인: 테스트 + README 분담표, 머지 전
- BullMQ 옵션으로 해결하는 항목(attempts/backoff/delay/priority/jobId 중복 방지/removeOn*/concurrency/stalled 회수/UnrecoverableError)의 사용 여부 — 지금 0 → 목표 전부 사용 — 확인: 코드·테스트, 머지 전
- 로컬 E2E(접수 → 처리 → 완료/실패 → DLQ → 재투입)가 한 명령으로 통과 — 지금 없음 → 목표 통과 — 확인: 명령(`npm run test:e2e`), 머지 전

## 범위
- 포함: 잡 접수 HTTP API(멱등 키 포함), RDB(MySQL/Prisma) 잡 상태 정본과 상태 머신, BullMQ 큐·워커(단계별 큐), 재시도·백오프·실패 분류·DLQ(조회·재투입·폐기), outbox 또는 동등한 RDB↔Redis 정합 장치, 외부 콜백(webhook) 발송 단계, 잡 조회·취소 API, 보관 주기(정리 잡), README 시스템 아키텍처(다이어그램 + BullMQ/애플리케이션 분담표 + 3시스템 비교 요약)
- 제외: 실제 영상/문서 처리·LLM 호출(스텁·시뮬레이션으로 대체), k8s 매니페스트·배포 파이프라인, 인증/인가, 프론트엔드·운영 UI, 멀티 테넌트, 메트릭 수집기 연동(Prometheus 등)

## DoD
- `POST /jobs`로 접수하면 같은 트랜잭션에서 RDB 행이 생기고 BullMQ 잡이 Redis에 들어간다 → 상태 `QUEUED` — 확인: e2e 테스트
- 같은 `Idempotency-Key`로 재요청하면 새 잡이 생기지 않고 기존 응답이 돌아온다 — 확인: e2e 테스트
- 워커가 TRANSIENT 실패를 내면 지수 백오프(jitter)로 재시도되고, PERMANENT 실패(UnrecoverableError)는 즉시 DLQ로 간다 — 확인: 단위·e2e 테스트
- attempts 소진 시 `DEAD_LETTER` 상태가 되고 `POST /jobs/:id/retry`로 재투입된다 — 확인: e2e 테스트
- 워커가 hang(stalled)되면 BullMQ stalled 회수로 재시도되고 RDB 상태가 어긋나지 않는다 — 확인: 단위 테스트(시뮬레이션)
- 다단계(예: 전처리 → 처리 → 콜백) 파이프라인이 단계별 큐를 거쳐 완료되고 각 단계 전이가 RDB에 기록된다 — 확인: e2e 테스트
- README에 아키텍처 다이어그램(Mermaid), 상태 머신, 테이블 스키마, BullMQ/애플리케이션 분담표, 설계 근거가 있다 — 확인: 사람 확인
- `npm run lint`, `npm test`, `npm run test:e2e`, `npm run build`가 통과한다 — 확인: 명령

## 제약
- 스택은 형제 프로젝트 `~/projects/personal/notion-api-server` 관례를 따른다: Node 24, NestJS 12(ESM, 상대 import `.js`), TypeScript 6, Prisma 7 + `@prisma/adapter-mariadb`, vitest, oxlint, prettier, npm. (출처: 형제 프로젝트 package.json·AGENTS.md)
- NestJS 1st-party 패키지(`@nestjs/bullmq`, `@nestjs/outbox`, `@nestjs/idempotency`, `@nestjs/locks`)가 있으면 직접 구현보다 우선 검토한다. (출처: 형제 AGENTS.md)
- MySQL은 Windows 호스트 MySQL 8.4(WSL에서 172.31.64.1:3306)에 **새 DB·계정**을 만들어 쓴다. WSL에는 docker·mysqld가 없다. 계정 생성은 root 권한이라 사용자가 `scripts/mysql-setup.sql`을 직접 실행한다. (출처: 환경 실측 2026-11-30)
- Redis는 WSL 로컬 8.6.1(6379, appendonly=no, noeviction)을 쓴다. 내구성 보완은 RDB 정본 + outbox/재동기화로 설계에서 다룬다. (출처: 환경 실측)
- 외부 서비스(영상 처리·LLM·콜백 수신처)는 네트워크 없이 돌 수 있게 스텁으로 둔다.

## 미결 질문
- [x] 샘플 도메인을 비즈몽식(영상 업로드 → 전사/요약(LLM 스텁) → 콜백) 파이프라인으로 둘지, 더 중립적인 예제로 둘지 → 답변: 비즈몽식 영상 파이프라인(analyze → plan → render(외부 콜백 스텁) → publish). 2026-11-30 사용자 선택
- [x] Redis 내구성 보완을 `@nestjs/outbox`(MySQL 스토어, 1st-party)로 할지 직접 구현(jobId=행 id 재발행 스윕)으로 할지 → 답변: 직접 구현(단계 행 = outbox, jobId=stepId:epoch 재발행 스윕). 2026-11-30 설계에서 사용자 선택
- [x] 샌드박스 프로세서(별도 프로세스, DI 불가)를 쓸지 인프로세스 워커로 갈지 → 답변: 인프로세스 WorkerHost(무거운 단계가 전부 스텁이라 효과 없음, 에이전트 판단·설계 승인에 포함). 2026-11-30
- [x] 새 DB 이름·계정명 → 답변: DB `nest_queue`, 계정 `queue`@'172.31.%'. 2026-11-30 사용자 선택

## 변경 이력
- 2026-12-01 구현 완료·검증 통과(단위 154·e2e 67·스모크). 문제를 풀었는가: 예 — "애플리케이션의 몫" 6항목(실패 분류·DLQ 운영·처리 멱등·상태 머신·Redis 유실 복구·보관 정리) 전부 코드·테스트로 구현, BullMQ 옵션 전부 사용(delay는 custom backoff 경유). 미결 질문 4건 전부 답변·구현 반영. DoD 1은 설계 결정으로 "같은 트랜잭션 add"→"커밋 뒤 add + 재발행 스윕", DoD 4 라우트는 단계 단위 `/dead-letters/:stepId/retry`(통합본 「완료 증거」)
- 2026-11-30 수락. 샘플 도메인·DB 이름 미결 2건 답변 반영
- 2026-11-30 설계 승인 후 미결 2건(정합 장치·샌드박스) 답변 반영
- 2026-11-30 최초 작성 (사용자 요청 + 분석 세션 8b8b3aeb 다이제스트 + 환경 실측)
