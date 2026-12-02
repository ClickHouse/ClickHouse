-- a column has another type in the table that Buffer or a materialized view reads: a subcolumn comes from the converted column

-- Buffer writes a warning about the type of the column
SET send_logs_level = 'error';

DROP TABLE IF EXISTS t_conv_mv;
DROP TABLE IF EXISTS t_conv_buf;
DROP TABLE IF EXISTS t_conv_src;
DROP TABLE IF EXISTS t_conv_dest;

CREATE TABLE t_conv_dest (id UInt64, arr String, n UInt64, t String, arr2 Array(UInt64)) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_conv_dest VALUES (1, '[1,2,3]', 5, '(7,\'q\')', [1]), (2, '[]', 6, '(8,\'w\')', [1, 2]);

CREATE TABLE t_conv_buf (id UInt64, arr Array(UInt64), n Nullable(UInt64), t Tuple(a UInt64, b String), arr2 Array(UInt64))
ENGINE = Buffer(currentDatabase(), t_conv_dest, 1, 100000, 100000, 100000, 100000, 100000, 100000);

CREATE TABLE t_conv_src AS t_conv_dest ENGINE = Null;
CREATE MATERIALIZED VIEW t_conv_mv TO t_conv_dest (id UInt64, arr Array(UInt64), n Nullable(UInt64), t Tuple(a UInt64, b String), arr2 Array(UInt64))
AS SELECT * FROM t_conv_src;

SELECT '-- Buffer';
SELECT sum(length(arr)), count() FROM t_conv_buf;
SELECT sum(length(arr)), sum(id) FROM t_conv_buf;
SELECT id, arr.size0, arr, t.a, t.b FROM t_conv_buf ORDER BY id;
SELECT count() FROM t_conv_buf WHERE notEmpty(arr);
SELECT count() FROM t_conv_buf WHERE n IS NOT NULL;
SELECT count() FROM t_conv_buf PREWHERE arr.size0 > 2;
SELECT count() FROM t_conv_buf ARRAY JOIN arr;

SELECT '-- materialized view';
SELECT sum(length(arr)), count() FROM t_conv_mv;
SELECT sum(length(arr)), sum(id) FROM t_conv_mv;
SELECT id, arr.size0, arr, t.a, t.b FROM t_conv_mv ORDER BY id;
SELECT count() FROM t_conv_mv WHERE notEmpty(arr);
SELECT count() FROM t_conv_mv WHERE n IS NOT NULL;
SELECT count() FROM t_conv_mv ARRAY JOIN arr;

SELECT '-- a column of the same type: the table reads only the subcolumn';
SELECT count() > 0 FROM (EXPLAIN header = 1 SELECT sum(length(arr2)) FROM t_conv_buf SETTINGS optimize_functions_to_subcolumns = 1) WHERE explain LIKE '%arr2.size0%';
SELECT count() > 0 FROM (EXPLAIN header = 1 SELECT sum(length(arr2)) FROM t_conv_mv SETTINGS optimize_functions_to_subcolumns = 1) WHERE explain LIKE '%arr2.size0%';

SELECT '-- Buffer with rows in memory';
INSERT INTO t_conv_buf VALUES (3, [4, 5], 7, (9, 'e'), [3]);
SELECT sum(arr.size0), sum(length(arr2)), count() FROM t_conv_buf;

DROP TABLE t_conv_mv;
DROP TABLE t_conv_buf;
DROP TABLE t_conv_src;
DROP TABLE t_conv_dest;
