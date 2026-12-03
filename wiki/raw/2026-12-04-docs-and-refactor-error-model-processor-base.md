---
title: 구조 문서화와 리팩토링 — 도메인 에러 모델, 처리기 템플릿 공통화, Redis add 단일화
type: decision
status: active
project: shared
description: docs/ 4편(구조·기능·에러·공통 로직)을 쓰고, 서비스 센티널 반환을 DomainError+전역 필터로, 처리기 보일러플레이트를 베이스·deps·데코레이터로, 큐 add를 StepDispatcher로 모았다
tags: [refactor, error-handling, domain-error, exception-filter, step-processor, dispatcher, docs]
sources: [src/common/errors/domain-error.ts, src/common/errors/api-exception.filter.ts, src/pipeline/step-processor.base.ts, src/pipeline/step-processor.deps.ts, src/pipeline/step-processor.decorator.ts, src/pipeline/step-dispatcher.ts, src/pipeline/step-state-machine.ts, src/providers/interfaces.ts, docs/]
timestamp: 2026-12-04
---

## 요약
사용자가 ① 시스템 구조 ② 기능 목록 ③ 예외 처리·에러 코드 분류 ④ 공통 로직·추상화 방식을 문서화하고, 재사용성·확장성을 높이는 리팩토링을 요청했다(2026-12-04). 문서는 `docs/01~04`로 쓰고, 리팩토링은 행동을 바꾸지 않는 범위에서 여섯 묶음으로 했다. 단위 205건·e2e 84건 통과.

## 배경
- 컨트롤러마다 서비스의 문자열 센티널(`'not_waiting'`, `'terminal'`, `null`)을 `NotFoundException`·`ConflictException`으로 번역하는 코드가 반복됐고, 오류 응답에 기계가 읽을 코드가 없었다. "에러 코드 분류"를 문서화하려면 코드가 먼저 있어야 했다.
- 처리기 6개가 `@Processor(QUEUE, workerOptionsFor(step, loadConfig(process.env)))`, 생성자 4개 의존성 재선언, `applySimulation(...)` 5줄, `costCents: STEP_COST_CENTS[...]`를 똑같이 반복했다.
- `CallbackService`가 디스패처를 우회해 `queueOf(RENDER).add`를 직접 불러 add 정책(attempts·backoff·실패 삼킴)이 두 곳에 있었다.
- `MaintenanceService`가 타임아웃 폴백 때 스텁 URL `https://render.stub/<id>.mp4`를 직접 만들었다. 실제 공급자로 바꾸면 깨지는 추상화 누수였다.
- 상태 머신에 DEAD_LETTER UPDATE 3벌, COMPLETED UPDATE 2벌이 거의 같은 문장으로 있었다.

## 결정
- **에러 모델**: `DomainError(code, message)` 한 클래스 + `ERROR_CODES` 코드→HTTP 표 + `@Catch()` 전역 `ApiExceptionFilter`. 서비스가 던지고 컨트롤러는 HTTP를 모른다. 상태 머신은 HTTP를 모르므로 `null`/`'not_waiting'` 반환을 유지하고 `JobsService`가 코드로 번역한다. 응답은 `{ statusCode, code, message, details? }`이며 기존 상태 코드는 그대로다(e2e 무변경 통과로 확인). 클래스 계층 대신 코드 하나로 둔 이유: 코드가 이미 의미를 담고, 표 한 곳이 정본이 되기 때문.
- **처리기**: 시뮬레이션 주입·비용 기본값을 `StepProcessorBase.execute/settle`로 올렸다. 네 의존성은 `StepProcessorDeps` Injectable로 묶어 생성자 재선언을 1개로 줄였다. Nest 속성 주입은 `!` 단언이 필요해(전역 제약: `!` 지양) 택하지 않았다. `@StepProcessor(step)`이 큐 이름·워커 옵션을 단계 이름에서 유도한다.
- **디스패처**: `enqueueCallbackApply` 추가, 공통 `add`가 attempts·custom backoff·경고 삼킴을 한 곳에서 맡는다. "add 실패를 삼키고 reconcile이 메운다"는 정책이 한 곳에만 있어야 하기 때문.
- **공급자 경계**: `RenderProvider.getStatus → RenderResult`(succeeded는 outputUrl, failed는 error 동반). 결과의 내용은 공급자가 소유한다.
- **상태 머신**: `markCompleted(tx, guard, output)`·`markDeadLetter(tx, step, guard, class, error)` 헬퍼와 `CLEAR_CLAIM`·`CLEAR_FAILURE` SQL 조각. 공개 시그니처는 유지했다.
- **문서 위치**: README(56KB)에 덧붙이지 않고 `docs/` 4파일로 분리, README 1절에서 링크. 리팩토링 뒤에 썼으므로 최종 코드와 일치한다.

## 대안
- 단계별 env 키·시뮬레이션 스키마를 `STEP_ORDER`에서 생성: zod `z.object(shape)`에 동적 키를 넣으면 `as` 단언 없이는 타입이 깨져 명시 선언을 유지했다. 대신 `Record<StepName, …>` 상수가 컴파일 오류로 누락을 알리는 점을 문서에 적었다.
- 상태 머신 분할(검수·DLQ·콜백 서비스로): 정확성의 핵심이라 공개 API를 그대로 두고 내부 중복만 걷었다.
- `ConfigService.get(key, { infer: true })` 래퍼: 호출부가 많아 변경 폭 대비 이득이 작아 보류.

## 트레이드오프
- 오류 본문에 `code`·`details`가 추가됐다(기존 `error` 필드는 사라짐). 상태 코드만 보던 클라이언트는 영향 없다.
- `StepProcessorDeps`는 간접 계층 하나를 더한다. 처리기 단위 테스트는 provider 목록에 `StepProcessorDeps` 한 줄을 추가해야 한다.
- 처리기가 `costCents`를 생략하면 단가표 기본값이 들어간다. 기본값을 바꾸려면 `providers/costs.ts`.

## 검증
- `npm run lint`, `npm run build` 통과. `npm test` 22파일 205건(디스패처 `enqueueCallbackApply` 2건 추가, 콜백 서비스의 큐 add 실패 테스트는 디스패처로 이동). `npm run test:e2e` 17파일 84건 무변경 통과.
- 임시 e2e로 필터의 실제 응답 본문을 찍어 `docs/03-error-handling.md`에 옮겼다.
