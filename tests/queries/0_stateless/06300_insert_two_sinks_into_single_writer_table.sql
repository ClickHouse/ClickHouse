-- Tags: log-engine

-- An INSERT whose views write into one TinyLog/Log/StripeLog/File table from two places fails at once,
-- instead of waiting `lock_acquire_timeout` for a lock that its own first sink holds.

SET lock_acquire_timeout = 5;

DROP TABLE IF EXISTS src_tinylog;
DROP TABLE IF EXISTS src2_tinylog;
DROP TABLE IF EXISTS tgt_tinylog;
DROP TABLE IF EXISTS src_log;
DROP TABLE IF EXISTS src2_log;
DROP TABLE IF EXISTS tgt_log;
DROP TABLE IF EXISTS src_stripelog;
DROP TABLE IF EXISTS src2_stripelog;
DROP TABLE IF EXISTS tgt_stripelog;
DROP TABLE IF EXISTS src_file;
DROP TABLE IF EXISTS src2_file;
DROP TABLE IF EXISTS tgt_file;
DROP TABLE IF EXISTS src_paths;
DROP TABLE IF EXISTS mid_paths;
DROP TABLE IF EXISTS tgt_paths;
DROP TABLE IF EXISTS src_set;
DROP TABLE IF EXISTS tgt_set;

-- TinyLog
CREATE TABLE src_tinylog (k Int32) ENGINE = Null;
CREATE TABLE src2_tinylog (k Int32) ENGINE = Null;
CREATE TABLE tgt_tinylog (k Int32) ENGINE = TinyLog;
CREATE MATERIALIZED VIEW mv1_tinylog TO tgt_tinylog AS SELECT k FROM src_tinylog;
CREATE MATERIALIZED VIEW mv2_tinylog TO tgt_tinylog AS SELECT k FROM src_tinylog;
INSERT INTO src_tinylog VALUES (1); -- { serverError NOT_IMPLEMENTED }
SELECT 'tinylog', count() FROM tgt_tinylog;
INSERT INTO tgt_tinylog VALUES (2);
SELECT 'tinylog', count() FROM tgt_tinylog;
CREATE MATERIALIZED VIEW mv3_tinylog TO tgt_tinylog AS SELECT k FROM src2_tinylog;
INSERT INTO src2_tinylog VALUES (3);
SELECT 'tinylog', count() FROM tgt_tinylog;

-- A refreshable view runs its own INSERT with one sink. `all_replicas = 1` keeps the refresh on this replica in a Replicated database.
CREATE MATERIALIZED VIEW rmv_tinylog REFRESH EVERY 1 YEAR SETTINGS all_replicas = 1 APPEND TO tgt_tinylog AS SELECT 4 AS k;
SYSTEM WAIT VIEW rmv_tinylog;
SELECT 'tinylog', count() FROM tgt_tinylog;

-- Log
CREATE TABLE src_log (k Int32) ENGINE = Null;
CREATE TABLE src2_log (k Int32) ENGINE = Null;
CREATE TABLE tgt_log (k Int32) ENGINE = Log;
CREATE MATERIALIZED VIEW mv1_log TO tgt_log AS SELECT k FROM src_log;
CREATE MATERIALIZED VIEW mv2_log TO tgt_log AS SELECT k FROM src_log;
INSERT INTO src_log VALUES (1); -- { serverError NOT_IMPLEMENTED }
SELECT 'log', count() FROM tgt_log;
INSERT INTO tgt_log VALUES (2);
SELECT 'log', count() FROM tgt_log;
CREATE MATERIALIZED VIEW mv3_log TO tgt_log AS SELECT k FROM src2_log;
INSERT INTO src2_log VALUES (3);
SELECT 'log', count() FROM tgt_log;

-- StripeLog
CREATE TABLE src_stripelog (k Int32) ENGINE = Null;
CREATE TABLE src2_stripelog (k Int32) ENGINE = Null;
CREATE TABLE tgt_stripelog (k Int32) ENGINE = StripeLog;
CREATE MATERIALIZED VIEW mv1_stripelog TO tgt_stripelog AS SELECT k FROM src_stripelog;
CREATE MATERIALIZED VIEW mv2_stripelog TO tgt_stripelog AS SELECT k FROM src_stripelog;
INSERT INTO src_stripelog VALUES (1); -- { serverError NOT_IMPLEMENTED }
SELECT 'stripelog', count() FROM tgt_stripelog;
INSERT INTO tgt_stripelog VALUES (2);
SELECT 'stripelog', count() FROM tgt_stripelog;
CREATE MATERIALIZED VIEW mv3_stripelog TO tgt_stripelog AS SELECT k FROM src2_stripelog;
INSERT INTO src2_stripelog VALUES (3);
SELECT 'stripelog', count() FROM tgt_stripelog;

-- File
CREATE TABLE src_file (k Int32) ENGINE = Null;
CREATE TABLE src2_file (k Int32) ENGINE = Null;
CREATE TABLE tgt_file (k Int32) ENGINE = File(TSV);
INSERT INTO tgt_file VALUES (2);
CREATE MATERIALIZED VIEW mv1_file TO tgt_file AS SELECT k FROM src_file;
CREATE MATERIALIZED VIEW mv2_file TO tgt_file AS SELECT k FROM src_file;
INSERT INTO src_file VALUES (1); -- { serverError NOT_IMPLEMENTED }
SELECT 'file', arraySort(groupArray(k)) FROM tgt_file;
CREATE MATERIALIZED VIEW mv3_file TO tgt_file AS SELECT k FROM src2_file;
INSERT INTO src2_file VALUES (3);
SELECT 'file', arraySort(groupArray(k)) FROM tgt_file;

-- One view into the TinyLog table, reached by two paths.
CREATE TABLE src_paths (k Int32) ENGINE = Null;
CREATE TABLE mid_paths (k Int32) ENGINE = Null;
CREATE TABLE tgt_paths (k Int32) ENGINE = TinyLog;
CREATE MATERIALIZED VIEW mva_paths TO mid_paths AS SELECT k FROM src_paths;
CREATE MATERIALIZED VIEW mvb_paths TO mid_paths AS SELECT k FROM src_paths;
CREATE MATERIALIZED VIEW mvt_paths TO tgt_paths AS SELECT k FROM mid_paths;
INSERT INTO src_paths VALUES (1); -- { serverError NOT_IMPLEMENTED }
SELECT 'paths', count() FROM tgt_paths;

-- Two views into one Set table are allowed: its sink keeps no lock.
CREATE TABLE src_set (k Int32) ENGINE = Null;
CREATE TABLE tgt_set (k Int32) ENGINE = Set;
CREATE MATERIALIZED VIEW mv1_set TO tgt_set AS SELECT k FROM src_set;
CREATE MATERIALIZED VIEW mv2_set TO tgt_set AS SELECT k + 1 AS k FROM src_set;
INSERT INTO src_set VALUES (1);
SELECT 'set', 1 IN tgt_set, 2 IN tgt_set;

DROP TABLE rmv_tinylog;
DROP TABLE mv1_tinylog;
DROP TABLE mv2_tinylog;
DROP TABLE mv3_tinylog;
DROP TABLE mv1_log;
DROP TABLE mv2_log;
DROP TABLE mv3_log;
DROP TABLE mv1_stripelog;
DROP TABLE mv2_stripelog;
DROP TABLE mv3_stripelog;
DROP TABLE mv1_file;
DROP TABLE mv2_file;
DROP TABLE mv3_file;
DROP TABLE mva_paths;
DROP TABLE mvb_paths;
DROP TABLE mvt_paths;
DROP TABLE mv1_set;
DROP TABLE mv2_set;
DROP TABLE src_tinylog;
DROP TABLE src2_tinylog;
DROP TABLE tgt_tinylog;
DROP TABLE src_log;
DROP TABLE src2_log;
DROP TABLE tgt_log;
DROP TABLE src_stripelog;
DROP TABLE src2_stripelog;
DROP TABLE tgt_stripelog;
DROP TABLE src_file;
DROP TABLE src2_file;
DROP TABLE tgt_file;
DROP TABLE src_paths;
DROP TABLE mid_paths;
DROP TABLE tgt_paths;
DROP TABLE src_set;
DROP TABLE tgt_set;
