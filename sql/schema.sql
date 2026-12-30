-- ============================================================================
-- db-inspector SQL Schema & Least-Privilege Inspection Account Reference
-- ============================================================================
--
-- [1] Target MySQL least-privilege inspection account (run on target instances)
--     Strictly grant PROCESS and REPLICATION CLIENT only. NEVER grant SELECT ON *.*!
--
-- CREATE USER 'db_inspect'@'10.x.x.x' IDENTIFIED BY 'StrongUniquePassword!'
--   WITH MAX_USER_CONNECTIONS 3;
--
-- GRANT PROCESS, REPLICATION CLIENT ON *.* TO 'db_inspect'@'10.x.x.x';
-- FLUSH PRIVILEGES;
--
-- ============================================================================
-- [2] Operations Metadata Database (run on internal ops MySQL)
-- ============================================================================

CREATE DATABASE IF NOT EXISTS db_inspector DEFAULT CHARSET=utf8mb4;
USE db_inspector;

-- 1. Inspection batch summary
CREATE TABLE IF NOT EXISTS inspect_runs (
  run_id            VARCHAR(32)  NOT NULL PRIMARY KEY COMMENT 'e.g. 20261230_0900',
  started_at        DATETIME     NOT NULL,
  finished_at       DATETIME     DEFAULT NULL,
  total_instances   INT          NOT NULL DEFAULT 0,
  healthy_count     INT          NOT NULL DEFAULT 0,
  p0_count          INT          NOT NULL DEFAULT 0,
  p1_count          INT          NOT NULL DEFAULT 0,
  missing_mon_count INT          NOT NULL DEFAULT 0,
  report_url        VARCHAR(512) DEFAULT NULL,
  status            VARCHAR(16)  NOT NULL DEFAULT 'RUNNING' COMMENT 'RUNNING/SUCCESS/FAILED',
  KEY idx_started_at (started_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- 2. Structured inspection findings
CREATE TABLE IF NOT EXISTS inspect_findings (
  id           BIGINT       NOT NULL AUTO_INCREMENT PRIMARY KEY,
  run_id       VARCHAR(32)  NOT NULL,
  instance_id  VARCHAR(128) NOT NULL,
  engine       VARCHAR(32)  NOT NULL DEFAULT 'mysql',
  biz          VARCHAR(64)  DEFAULT '',
  severity     VARCHAR(8)   NOT NULL COMMENT 'P0 / P1 / INFO',
  category     VARCHAR(32)  NOT NULL COMMENT 'alive / meta / disk / conn / repl / innodb / slow / host / role / param / trx',
  rule_name    VARCHAR(64)  NOT NULL,
  summary      VARCHAR(512) NOT NULL,
  metric_val   DOUBLE       DEFAULT NULL,
  silenced     TINYINT(1)   NOT NULL DEFAULT 0,
  created_at   DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP,
  KEY idx_run_sev (run_id, severity),
  KEY idx_inst_rule (instance_id, rule_name, created_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- 3. Critical parameter snapshots (for day-over-day exact Diff)
CREATE TABLE IF NOT EXISTS inspect_param_snapshots (
  id           BIGINT       NOT NULL AUTO_INCREMENT PRIMARY KEY,
  run_id       VARCHAR(32)  NOT NULL,
  instance_id  VARCHAR(128) NOT NULL,
  params_hash  CHAR(64)     NOT NULL COMMENT 'SHA256 of canonical sorted JSON',
  params_json  JSON         NOT NULL,
  collected_at DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP,
  UNIQUE KEY uk_inst_run (instance_id, run_id),
  KEY idx_inst_time (instance_id, collected_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
