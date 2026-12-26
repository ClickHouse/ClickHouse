CREATE TEMPORARY TABLE tmp_drop_if_empty (x UInt64) ENGINE = Memory;
INSERT INTO tmp_drop_if_empty VALUES (42);

DROP TEMPORARY TABLE IF EMPTY tmp_drop_if_empty; -- { serverError TABLE_NOT_EMPTY }
SELECT x FROM tmp_drop_if_empty;

-- Without TEMPORARY the name also resolves to the session table.
DROP TABLE IF EMPTY tmp_drop_if_empty; -- { serverError TABLE_NOT_EMPTY }
SELECT x FROM tmp_drop_if_empty;

TRUNCATE TABLE tmp_drop_if_empty;
DROP TEMPORARY TABLE IF EMPTY tmp_drop_if_empty;
EXISTS TEMPORARY TABLE tmp_drop_if_empty;

-- Engines that do not report the number of rows of a nonempty table must not be dropped either.
CREATE TEMPORARY TABLE tmp_drop_if_empty_log (x UInt64) ENGINE = TinyLog;
INSERT INTO tmp_drop_if_empty_log VALUES (43);
DROP TEMPORARY TABLE IF EMPTY tmp_drop_if_empty_log; -- { serverError TABLE_NOT_EMPTY }
DROP TABLE IF EMPTY tmp_drop_if_empty_log; -- { serverError TABLE_NOT_EMPTY }
SELECT x FROM tmp_drop_if_empty_log;
DROP TEMPORARY TABLE tmp_drop_if_empty_log;

CREATE TEMPORARY TABLE tmp_drop_if_empty_file (x UInt64) ENGINE = File(TSV);
INSERT INTO tmp_drop_if_empty_file VALUES (44);
DROP TEMPORARY TABLE IF EMPTY tmp_drop_if_empty_file; -- { serverError TABLE_NOT_EMPTY }
SELECT x FROM tmp_drop_if_empty_file;
DROP TEMPORARY TABLE tmp_drop_if_empty_file;

CREATE TABLE drop_if_empty_log (x UInt64) ENGINE = TinyLog;
INSERT INTO drop_if_empty_log VALUES (45);
DROP TABLE IF EMPTY drop_if_empty_log; -- { serverError TABLE_NOT_EMPTY }
SELECT x FROM drop_if_empty_log;
DROP TABLE drop_if_empty_log;

-- An empty `TinyLog` table reports zero rows and can be dropped.
CREATE TABLE drop_if_empty_log (x UInt64) ENGINE = TinyLog;
DROP TABLE IF EMPTY drop_if_empty_log;
EXISTS TABLE drop_if_empty_log;
