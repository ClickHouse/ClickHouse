-- DROP and TRUNCATE of a temporary table check IF EMPTY and the kind of the object, as for a table in a database.

CREATE TEMPORARY TABLE t_06197 (id UInt32) ENGINE = Memory;
INSERT INTO t_06197 VALUES (1), (2), (3);

DROP TEMPORARY TABLE IF EMPTY t_06197; -- { serverError TABLE_NOT_EMPTY }
DROP TABLE IF EMPTY t_06197; -- { serverError TABLE_NOT_EMPTY }
TRUNCATE TEMPORARY TABLE IF EMPTY t_06197; -- { serverError TABLE_NOT_EMPTY }
DROP TEMPORARY VIEW t_06197; -- { serverError INCORRECT_QUERY }
DROP DICTIONARY t_06197; -- { serverError INCORRECT_QUERY }
SELECT count() FROM t_06197;

TRUNCATE TEMPORARY TABLE t_06197;
DROP TEMPORARY TABLE IF EMPTY t_06197;
SELECT count() FROM system.tables WHERE database = '' AND is_temporary AND name = 't_06197';

CREATE TEMPORARY VIEW v_06197 AS SELECT 1;
DROP TEMPORARY VIEW v_06197;
SELECT count() FROM system.tables WHERE database = '' AND is_temporary AND name = 'v_06197';

-- An engine that does not report the number of rows of a nonempty table is not truncated either.
CREATE TEMPORARY TABLE l_06197 (id UInt32) ENGINE = TinyLog;
INSERT INTO l_06197 VALUES (1);
TRUNCATE TEMPORARY TABLE IF EMPTY l_06197; -- { serverError TABLE_NOT_EMPTY }
TRUNCATE TABLE IF EMPTY l_06197; -- { serverError TABLE_NOT_EMPTY }
SELECT count() FROM l_06197;
DROP TEMPORARY TABLE l_06197;

-- Nor is a File table with an explicit path, which TRUNCATE empties although the table does not own the file.
CREATE TEMPORARY TABLE f_06197 (id UInt32) ENGINE = File(TSV, {CLICKHOUSE_DATABASE:String});
INSERT INTO f_06197 SETTINGS engine_file_truncate_on_insert = 1 VALUES (1);
TRUNCATE TEMPORARY TABLE IF EMPTY f_06197; -- { serverError TABLE_NOT_EMPTY }
SELECT count() FROM f_06197;
TRUNCATE TEMPORARY TABLE f_06197;
DROP TEMPORARY TABLE f_06197;
