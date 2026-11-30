-- Windows 호스트 MySQL 8.4 에 nest-queue-api-server 용 DB·계정을 만든다.
-- WSL2 는 호스트에 172.31.x.x 대역으로 접속하므로 계정 호스트를 '172.31.%' 로 둔다.
-- 이 파일을 scripts/mysql-setup.local.sql 로 복사해 계정명·비밀번호(CHANGE_ME)를 바꾼 뒤
-- Windows 에서 root 로 실행한다: mysql -u root -p < scripts\mysql-setup.local.sql
-- 같은 계정·비밀번호를 .env 의 DATABASE_URL 에 넣는다. (*.local.sql 은 gitignore 대상)

CREATE DATABASE IF NOT EXISTS nest_queue
  DEFAULT CHARACTER SET utf8mb4
  DEFAULT COLLATE utf8mb4_unicode_ci;

CREATE USER IF NOT EXISTS 'queue'@'172.31.%' IDENTIFIED BY 'CHANGE_ME';
GRANT ALL PRIVILEGES ON nest_queue.* TO 'queue'@'172.31.%';
FLUSH PRIVILEGES;
