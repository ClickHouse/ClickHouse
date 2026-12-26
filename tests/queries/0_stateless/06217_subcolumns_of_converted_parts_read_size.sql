-- Tags: no-random-merge-tree-settings, no-parallel-replicas
-- no-random-merge-tree-settings: the sizes are compared for Wide parts with the default serializations.
-- no-parallel-replicas: the test reads the profile events of its queries from system.query_log.

-- A subcolumn of a part with another type of its column reads only its prefix: an element of a `Tuple` whose type changed,
-- a lazy type hint on a dynamic path of `JSON` (the path cast from `Dynamic`) with its subcolumns, and a typed path of `JSON`
-- whose new type keeps its NULLs.

SET enable_analyzer = 1, optimize_functions_to_subcolumns = 1, mutations_sync = 0, alter_sync = 0;
SET use_uncompressed_cache = 0, use_columns_cache = 0, use_query_cache = 0, max_threads = 1;

DROP TABLE IF EXISTS t_tuple;
DROP TABLE IF EXISTS t_json;
DROP TABLE IF EXISTS t_json_null;

CREATE TABLE t_tuple (id UInt32, t Tuple(a UInt32, b String)) ENGINE = MergeTree ORDER BY id SETTINGS min_bytes_for_wide_part = 0;
SYSTEM STOP MERGES t_tuple;
INSERT INTO t_tuple SELECT number, (number, randomPrintableASCII(100)) FROM numbers(100000);
ALTER TABLE t_tuple MODIFY COLUMN t Tuple(a String, b String);

SELECT sum(length(t.a)) FROM t_tuple SETTINGS log_comment = '06217_tuple_a';
SELECT sum(length(toString(t))) > 0 FROM t_tuple SETTINGS log_comment = '06217_tuple';

CREATE TABLE t_json (id UInt32, j JSON) ENGINE = MergeTree ORDER BY id SETTINGS min_bytes_for_wide_part = 0;
SYSTEM STOP MERGES t_json;
INSERT INTO t_json SELECT number, toJSONString(map('a', [number, 2, 3]::Array(UInt64), 'big', [randomPrintableASCII(100)])) FROM numbers(20000);
ALTER TABLE t_json MODIFY COLUMN j JSON(a Array(UInt32)) SETTINGS enable_json_lazy_type_hints = 1;

SELECT sum(length(j.a)) FROM t_json SETTINGS log_comment = '06217_json_a';
SELECT sum(j.a.size0) FROM t_json SETTINGS log_comment = '06217_json_a_size0';
SELECT sum(length(toString(j))) > 0 FROM t_json SETTINGS log_comment = '06217_json';

CREATE TABLE t_json_null (id UInt32, j JSON(a Nullable(UInt32), big String)) ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0;
SYSTEM STOP MERGES t_json_null;
INSERT INTO t_json_null SELECT number, concat('{"a": ', if(number % 2, toString(number), 'null'), ', "big": ', toJSONString(randomPrintableASCII(100)), '}')
FROM numbers(20000);
ALTER TABLE t_json_null MODIFY COLUMN j JSON(a Nullable(UInt64), big String);

SELECT sum(j.a), countIf(j.a IS NULL) FROM t_json_null SETTINGS log_comment = '06217_json_null_a';
SELECT sum(length(toString(j))) > 0 FROM t_json_null SETTINGS log_comment = '06217_json_null';

SYSTEM FLUSH LOGS query_log;

SELECT
    sumIf(ProfileEvents['ReadCompressedBytes'], log_comment = '06217_tuple_a') * 10 < sumIf(ProfileEvents['ReadCompressedBytes'], log_comment = '06217_tuple'),
    sumIf(ProfileEvents['ReadCompressedBytes'], log_comment = '06217_json_a') * 10 < sumIf(ProfileEvents['ReadCompressedBytes'], log_comment = '06217_json'),
    sumIf(ProfileEvents['ReadCompressedBytes'], log_comment = '06217_json_a_size0') * 10 < sumIf(ProfileEvents['ReadCompressedBytes'], log_comment = '06217_json'),
    sumIf(ProfileEvents['ReadCompressedBytes'], log_comment = '06217_json_a_size0') <= 2 * sumIf(ProfileEvents['ReadCompressedBytes'], log_comment = '06217_json_a'),
    sumIf(ProfileEvents['ReadCompressedBytes'], log_comment = '06217_json_null_a') * 10 < sumIf(ProfileEvents['ReadCompressedBytes'], log_comment = '06217_json_null')
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment LIKE '06217\\_%';

-- The same values once the parts are rewritten.
SELECT sum(length(t.a)), sum(length(t.b)) FROM t_tuple;
SELECT sum(length(j.a)), sum(j.a.size0), sum(arraySum(j.a)) FROM t_json;
SELECT sum(j.a), countIf(j.a IS NULL) FROM t_json_null;
SYSTEM START MERGES t_tuple;
SYSTEM START MERGES t_json;
SYSTEM START MERGES t_json_null;
OPTIMIZE TABLE t_tuple FINAL;
OPTIMIZE TABLE t_json FINAL;
OPTIMIZE TABLE t_json_null FINAL;
SELECT sum(length(t.a)), sum(length(t.b)) FROM t_tuple;
SELECT sum(length(j.a)), sum(j.a.size0), sum(arraySum(j.a)) FROM t_json;
SELECT sum(j.a), countIf(j.a IS NULL) FROM t_json_null;

DROP TABLE t_tuple;
DROP TABLE t_json;
DROP TABLE t_json_null;
