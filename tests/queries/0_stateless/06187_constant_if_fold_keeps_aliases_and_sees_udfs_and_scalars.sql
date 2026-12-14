-- An `if` with a constant condition is replaced by its branch before the analysis of a sharding key or of a template of `VALUES`.

-- The condition defines an alias that is used outside of `if`, so the `if` is kept and `c` means `1`, not the column.
DROP TABLE IF EXISTS dst_06187;
CREATE TABLE dst_06187 (a UInt64, b UInt64, c UInt64)
ENGINE = Remote('127.0.0.{1,2}:19999', currentDatabase(), 'unused_06187', 'default', '', if(1 AS c, a, b) + c);
SYSTEM STOP DISTRIBUTED SENDS dst_06187;
INSERT INTO dst_06187 SETTINGS distributed_foreground_insert = 0 VALUES (0, 0, 0);
SELECT extract(data_path, 'shard[0-9]+_replica[0-9]+'), data_files FROM system.distribution_queue WHERE database = currentDatabase() AND table = 'dst_06187';
DROP TABLE dst_06187;

-- The branch with an alias becomes an argument of a tuple: it does not give a name to the tuple element.
DROP TABLE IF EXISTS t_tuple_06187;
CREATE TABLE t_tuple_06187 (x Array(Tuple(a UInt8, b UInt8))) ENGINE = Memory;
SET enable_named_columns_in_function_tuple = 1;
INSERT INTO t_tuple_06187 VALUES (arrayMap(x -> tuple(if(1, toUInt8(x) AS b, toUInt8(x + 2)), if(1, toUInt8(x + 1) AS a, toUInt8(x + 3))), [1]));
SET enable_named_columns_in_function_tuple = 0;
SELECT * FROM t_tuple_06187;
DROP TABLE t_tuple_06187;

-- The condition of type `Int8` comes from a scalar subquery or from a SQL UDF.
DROP TABLE IF EXISTS t_array_06187;
DROP FUNCTION IF EXISTS f_06187;
CREATE TABLE t_array_06187 (x Array(UInt64)) ENGINE = Memory;
CREATE FUNCTION f_06187 AS x -> if(toInt8(1), x, x + 1);
INSERT INTO t_array_06187 VALUES (arrayMap(x -> if(toInt8((SELECT 1)), x, x + 1), [1]));
INSERT INTO t_array_06187 VALUES (arrayMap(x -> f_06187(x), [2]));
SELECT * FROM t_array_06187 ORDER BY x;
DROP FUNCTION f_06187;
DROP TABLE t_array_06187;
