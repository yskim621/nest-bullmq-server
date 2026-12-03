---
title: 로컬 MySQL·Redis를 Docker Compose 컨테이너로 전환 — 호스트 포트 3308·6380
type: decision
status: active
project: shared
description: Windows 호스트 MySQL 대신 compose 컨테이너를 쓰고, 호스트에 이미 떠 있는 MySQL(3306)·컨테이너(3307)·로컬 Redis(6379)와 겹치지 않게 3308·6380으로 노출한다
tags: [docker-compose, mysql, redis, local-dev, e2e, wsl2]
sources: [docker-compose.yml, .env.example, README.md, scripts/mysql-setup.sql]
timestamp: 2026-12-03
---

## 요약
로컬 개발·e2e 인프라를 Windows 호스트 MySQL 8.4 + WSL 로컬 redis-server에서 `docker-compose.yml`의 MySQL 8.4·Redis 8 컨테이너로 바꿨다. 호스트 포트는 3308(MySQL)·6380(Redis)이고, DB·계정은 컨테이너 환경 변수(`MYSQL_DATABASE`·`MYSQL_USER`·`MYSQL_PASSWORD`)로 만들어 `scripts/mysql-setup.sql`은 지웠다.

## 배경
- README 12절은 "WSL에 docker·mysqld가 없다"는 전제로 Windows 호스트 MySQL을 `172.31.x.x` 대역으로 접속하게 안내했다. 계정은 `'queue'@'172.31.%'`로 호스트 환경에 묶여 있었고, 새 환경에서 재현하려면 Windows에서 root로 SQL을 직접 실행해야 했다.
- 사용자가 2026-12-03에 MySQL, 이어서 Redis도 docker 기반으로 바꾸고 테스트로 검증하기를 요청했다.
- 작업 시점 이 PC는 Docker Desktop이 꺼져 있었고, 기동하자 WSL 통합 소켓이 자동으로 올라왔다. 호스트에는 Windows MySQL(3306), 다른 프로젝트 컨테이너 `dooray-agent-mysql`(3307), WSL 로컬 redis-server(6379)가 이미 떠 있었다.

## 결정
- 컨테이너 포트를 기본값이 아닌 3308·6380으로 노출한다. WSL2 배포판들은 네트워크 네임스페이스를 공유하므로 Docker Desktop이 publish한 포트와 WSL 로컬 데몬이 같은 localhost 포트를 두고 충돌한다. 기존 서비스(호스트 MySQL·로컬 Redis)는 다른 용도로 쓰일 수 있어 끄지 않았다.
- DB·계정은 init SQL 대신 MySQL 이미지의 `MYSQL_*` 환경 변수로 만든다. bind mount가 없어 Windows 쪽 docker CLI로 실행해도 경로 문제가 없고, 계정 호스트 제약(`172.31.%`)도 사라진다. `scripts/mysql-setup.sql`은 역할이 없어져 삭제했고, gitignore 대상인 `scripts/*.local.sql` 규칙은 로컬에 남은 실제 자격증명 파일이 추적되지 않도록 유지했다.
- MySQL 서버 기본 collation을 `utf8mb4_unicode_ci`로 맞춘다. Prisma 마이그레이션이 테이블마다 그 collation을 명시하므로 동작에는 영향이 없지만, 기존 setup SQL과 같은 기본값을 둬 ad-hoc 테이블도 같은 규칙을 따르게 했다.
- Redis는 `appendonly yes`로 영속화한다. 상태 정본은 MySQL이고 Redis 유실은 `reconcile`이 메우지만, 재시작마다 큐가 비는 것보다는 개발 편의상 남겨 두는 쪽이 낫다.
- `.env.example`뿐 아니라 작업자의 로컬 `.env`도 컨테이너 주소로 바꿨다. 호스트 MySQL 자격증명은 더 쓰지 않는다.

## 대안
- 호스트 MySQL을 유지하고 Redis만 컨테이너로: 요청이 둘 다 docker 기반이었고, 호스트 MySQL은 Windows root 작업이 필요해 재현성이 낮다.
- 기본 포트 3306·6379를 쓰고 기존 호스트 서비스를 중지: 다른 프로젝트가 쓰는 서비스를 끄는 것은 요청 범위 밖이다.
- setup SQL을 `/docker-entrypoint-initdb.d/`에 bind mount: 호스트 제약을 `%`로 고치면 가능하지만 환경 변수 3개로 같은 결과를 얻는다.

## 트레이드오프
- 기본 포트가 아니라 `.env.example`을 그대로 쓰지 않는 환경(예: 3306이 비어 있는 CI)에서는 compose의 포트 매핑을 바꿔야 한다.
- `allowPublicKeyRetrieval: true`(README 14절) 전제는 컨테이너 MySQL 8.4에서도 그대로 필요하다.

## 검증
- `docker compose up -d --wait` 뒤 mysql·redis healthy, `npm run db:push`로 6개 테이블 생성.
- `npm run lint`, `npm test`(22 파일 204건), `npm run test:e2e`(17 파일 84건) 통과. e2e 뒤 `nq-test*` 키가 컨테이너 Redis에 35개, 로컬 6379 Redis에 0개로 BullMQ가 컨테이너를 쓴 것을 확인했다.
