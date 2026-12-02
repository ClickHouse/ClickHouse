-- a column has another type in the table that Buffer or a materialized view reads: a subcolumn comes from the converted column

-- Buffer writes a warning about the type of the column
SET send_logs_level = 'error';

DROP TABLE IF EXISTS t_conv_mv;
DROP TABLE IF EXISTS t_conv_buf;
DROP TABLE IF EXISTS t_conv_src;
DROP TABLE IF EXISTS t_conv_dest;

CREATE TABLE t_conv_dest (id UInt64, arr String, n UInt64) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_conv_dest VALUES (1, '[1,2,3]', 5), (2, '[]', 6);

CREATE TABLE t_conv_buf (id UInt64, arr Array(UInt64), n Nullable(UInt64))
ENGINE = Buffer(currentDatabase(), t_conv_dest, 1, 100000, 100000, 100000, 100000, 100000, 100000);

CREATE TABLE t_conv_src (id UInt64, arr String, n UInt64) ENGINE = Null;
CREATE MATERIALIZED VIEW t_conv_mv TO t_conv_dest (id UInt64, arr Array(UInt64), n Nullable(UInt64)) AS SELECT * FROM t_conv_src;

SELECT '-- Buffer';
SELECT sum(length(arr)), count() FROM t_conv_buf;
SELECT sum(length(arr)), sum(id) FROM t_conv_buf;
SELECT sum(arr.size0), sum(id) FROM t_conv_buf;
SELECT count() FROM t_conv_buf WHERE notEmpty(arr);
SELECT count() FROM t_conv_buf WHERE n IS NOT NULL;
SELECT count() FROM t_conv_buf ARRAY JOIN arr;

SELECT '-- materialized view';
SELECT sum(length(arr)), count() FROM t_conv_mv;
SELECT sum(length(arr)), sum(id) FROM t_conv_mv;
SELECT sum(arr.size0), sum(id) FROM t_conv_mv;
SELECT count() FROM t_conv_mv WHERE notEmpty(arr);
SELECT count() FROM t_conv_mv WHERE n IS NOT NULL;
SELECT count() FROM t_conv_mv ARRAY JOIN arr;

DROP TABLE t_conv_mv;
DROP TABLE t_conv_buf;
DROP TABLE t_conv_src;
DROP TABLE t_conv_dest;

SELECT '-- the same types: the subcolumn is read from the table';
DROP TABLE IF EXISTS t_same_mv;
DROP TABLE IF EXISTS t_same_buf;
DROP TABLE IF EXISTS t_same_src;
DROP TABLE IF EXISTS t_same_dest;

CREATE TABLE t_same_dest (id UInt64, arr Array(UInt64)) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_same_dest VALUES (1, [1, 2, 3]), (2, []);
CREATE TABLE t_same_buf (id UInt64, arr Array(UInt64)) ENGINE = Buffer(currentDatabase(), t_same_dest, 1, 100000, 100000, 100000, 100000, 100000, 100000);
CREATE TABLE t_same_src (id UInt64, arr Array(UInt64)) ENGINE = Null;
CREATE MATERIALIZED VIEW t_same_mv TO t_same_dest (id UInt64, arr Array(UInt64)) AS SELECT * FROM t_same_src;

SET optimize_functions_to_subcolumns = 1;
SELECT sum(length(arr)), count() FROM t_same_buf;
SELECT sum(length(arr)), count() FROM t_same_mv;
SELECT count() > 0 FROM (EXPLAIN header = 1 SELECT sum(length(arr)) FROM t_same_buf) WHERE explain LIKE '%arr.size0%';
SELECT count() > 0 FROM (EXPLAIN header = 1 SELECT sum(length(arr)) FROM t_same_mv) WHERE explain LIKE '%arr.size0%';

DROP TABLE t_same_mv;
DROP TABLE t_same_buf;
DROP TABLE t_same_src;
DROP TABLE t_same_dest;
