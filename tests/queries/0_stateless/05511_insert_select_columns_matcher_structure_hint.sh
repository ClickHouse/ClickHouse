#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: depends on Parquet

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `COLUMNS` matchers and lambda bodies in the SELECT of INSERT SELECT refer to columns of the table function,
# so the structure of the insertion table must not be used as a partial structure hint for it.
# https://github.com/ClickHouse/ClickHouse/issues/70795
# https://github.com/ClickHouse/ClickHouse/issues/75145

CSV_FILE="${CLICKHOUSE_TEST_UNIQUE_NAME}.csv"
PARQUET_FILE="${CLICKHOUSE_TEST_UNIQUE_NAME}.parquet"
STRING_FILE="${CLICKHOUSE_TEST_UNIQUE_NAME}_string.csv"
ORDER_FILE="${CLICKHOUSE_TEST_UNIQUE_NAME}_order.csv"
UDF="f_05511_${CLICKHOUSE_DATABASE}"
UDF_ARGUMENTS_ONLY="f_05511_arguments_only_${CLICKHOUSE_DATABASE}"
UDF_CAPTURE="f_05511_capture_${CLICKHOUSE_DATABASE}"

$CLICKHOUSE_CLIENT -q "
INSERT INTO FUNCTION file('$CSV_FILE', CSVWithNames, 'x Int16, y Int16') SELECT 1, 2 SETTINGS engine_file_truncate_on_insert = 1;
INSERT INTO FUNCTION file('$PARQUET_FILE', Parquet, '\`0\` Int64, \`1\` Int64, other String') SELECT 1, 2, 'a' SETTINGS engine_file_truncate_on_insert = 1;
INSERT INTO FUNCTION file('$STRING_FILE', LineAsString) SETTINGS engine_file_truncate_on_insert = 1 VALUES ('s,n'), ('0123,1');
INSERT INTO FUNCTION file('$ORDER_FILE', CSVWithNames, 'x Int16, y Int16') SELECT * FROM values((1, 20), (2, 10)) SETTINGS engine_file_truncate_on_insert = 1;
"

$CLICKHOUSE_CLIENT -q "
SET use_structure_from_insertion_table_in_table_functions = 2;
SET prefer_column_name_to_alias = 0;

DROP TABLE IF EXISTS t_05511;
DROP TABLE IF EXISTS t_05511_parquet;
DROP TABLE IF EXISTS t_05511_string;
CREATE TABLE t_05511 (x Int16, y Int16) ENGINE = Memory;
CREATE TABLE t_05511_parquet (other String, arr Array(Int64)) ENGINE = Memory;
CREATE TABLE t_05511_string (s String, arr Array(UInt8)) ENGINE = Memory;
DROP TABLE IF EXISTS t_05511_x;
DROP TABLE IF EXISTS t_05511_tuple;
DROP TABLE IF EXISTS t_05511_tuple_arg;
DROP TABLE IF EXISTS t_05511_count;
DROP TABLE IF EXISTS t_05511_tag;
DROP TABLE IF EXISTS t_05511_tag3;
DROP TABLE IF EXISTS t_05511_sn;
DROP TABLE IF EXISTS t_05511_count_state;
DROP FUNCTION IF EXISTS $UDF;
DROP FUNCTION IF EXISTS $UDF_ARGUMENTS_ONLY;
DROP FUNCTION IF EXISTS $UDF_CAPTURE;
CREATE TABLE t_05511_x (x Int16) ENGINE = Memory;
CREATE TABLE t_05511_tuple (x Int16, t Tuple(Int16, Int16)) ENGINE = Memory;
CREATE TABLE t_05511_tuple_arg (s String, arr Array(Tuple(UInt8))) ENGINE = Memory;
CREATE TABLE t_05511_count (s String, c UInt64) ENGINE = Memory;
CREATE TABLE t_05511_tag (s String, c String) ENGINE = Memory;
CREATE TABLE t_05511_tag3 (s String, n String, c String) ENGINE = Memory;
CREATE TABLE t_05511_sn (s String, n UInt8) ENGINE = Memory;
CREATE TABLE t_05511_count_state (s String, c AggregateFunction(count)) ENGINE = Memory;
CREATE FUNCTION $UDF AS a -> a + coalesce(COLUMNS('y'), 0);
CREATE FUNCTION $UDF_ARGUMENTS_ONLY AS a -> a * 2;
CREATE FUNCTION $UDF_CAPTURE AS a -> a + k;

SELECT 'COLUMNS regexp inside a function';
INSERT INTO t_05511 SELECT x, coalesce(COLUMNS('y'), 0) FROM file('$CSV_FILE', CSVWithNames);
SELECT * FROM t_05511;
TRUNCATE TABLE t_05511;

SELECT 'COLUMNS list inside a function';
INSERT INTO t_05511 SELECT x, coalesce(COLUMNS(y), 0) FROM file('$CSV_FILE', CSVWithNames);
SELECT * FROM t_05511;
TRUNCATE TABLE t_05511;

SELECT 'COLUMNS regexp';
INSERT INTO t_05511 SELECT x, COLUMNS('y') FROM file('$CSV_FILE', CSVWithNames);
SELECT * FROM t_05511;
TRUNCATE TABLE t_05511;

SELECT 'lambda';
INSERT INTO t_05511 SELECT x, arrayMap(a -> a + y, [0])[1] FROM file('$CSV_FILE', CSVWithNames);
SELECT * FROM t_05511;
TRUNCATE TABLE t_05511;

SELECT 'lambda using only its own argument keeps the structure of the insertion table';
INSERT INTO t_05511_string SELECT s, arrayMap(a -> a * 2, [1]) FROM file('$STRING_FILE', CSVWithNames);
SELECT * FROM t_05511_string;

SELECT 'identifier inside a function';
INSERT INTO t_05511 SELECT x, coalesce(y, 0) FROM file('$CSV_FILE', CSVWithNames);
SELECT * FROM t_05511;
TRUNCATE TABLE t_05511;

SELECT 'count(*)';
INSERT INTO t_05511 SELECT x, toInt16(count(*)) FROM file('$CSV_FILE', CSVWithNames) GROUP BY x;
SELECT * FROM t_05511;
TRUNCATE TABLE t_05511;

SELECT 'asterisk';
INSERT INTO t_05511 SELECT * FROM file('$CSV_FILE', CSVWithNames);
SELECT * FROM t_05511;
TRUNCATE TABLE t_05511;

SELECT 'asterisk with EXCEPT keeps the structure of the insertion table';
TRUNCATE TABLE t_05511_string;
INSERT INTO t_05511_string (s) SELECT * EXCEPT n FROM file('$STRING_FILE', CSVWithNames);
SELECT * FROM t_05511_string;

SELECT 'Parquet';
INSERT INTO t_05511_parquet SELECT other, array(COLUMNS('^[0-9]{1,3}\$')) FROM file('$PARQUET_FILE');
SELECT * FROM t_05511_parquet;

SELECT 'expression alias';
INSERT INTO t_05511 WITH coalesce(COLUMNS('y'), 0) AS yy SELECT x, yy FROM file('$CSV_FILE', CSVWithNames);
SELECT * FROM t_05511;
TRUNCATE TABLE t_05511;

SELECT 'lambda alias';
INSERT INTO t_05511 WITH a -> a + y AS f SELECT x, f(0) FROM file('$CSV_FILE', CSVWithNames);
SELECT * FROM t_05511;
TRUNCATE TABLE t_05511;

SELECT 'alias of the identifier itself keeps the structure of the insertion table';
TRUNCATE TABLE t_05511_string;
INSERT INTO t_05511_string SELECT s AS s, [1] FROM file('$STRING_FILE', CSVWithNames);
SELECT * FROM t_05511_string;

SELECT 'asterisk with REPLACE';
INSERT INTO t_05511_x SELECT * EXCEPT y REPLACE (coalesce(COLUMNS('y'), 0) AS x) FROM file('$CSV_FILE', CSVWithNames);
SELECT * FROM t_05511_x;
TRUNCATE TABLE t_05511_x;

SELECT 'asterisk with APPLY';
INSERT INTO t_05511_x SELECT * EXCEPT y APPLY (a -> a + coalesce(COLUMNS('y'), 0)) FROM file('$CSV_FILE', CSVWithNames);
SELECT * FROM t_05511_x;
TRUNCATE TABLE t_05511_x;

SELECT 'asterisk inside a function';
INSERT INTO t_05511_tuple SELECT x, tuple(*) FROM file('$CSV_FILE', CSVWithNames);
SELECT * FROM t_05511_tuple;

SELECT 'matcher over a lambda argument keeps the structure of the insertion table';
INSERT INTO t_05511_tuple_arg SELECT s, arrayMap(a -> tuple(a.COLUMNS('y')), [CAST(tuple(2) AS Tuple(y UInt8))]) FROM file('$STRING_FILE', CSVWithNames);
SELECT * FROM t_05511_tuple_arg;

SELECT 'tuple lambda argument shadows the table alias';
TRUNCATE TABLE t_05511_tuple_arg;
TRUNCATE TABLE t_05511_string;
INSERT INTO t_05511_tuple_arg SELECT s, arrayMap(f -> tuple(f.COLUMNS('y')), [CAST(tuple(2) AS Tuple(y UInt8))])
    FROM file('$STRING_FILE', CSVWithNames) AS f SETTINGS analyzer_compatibility_prefer_alias_over_subcolumn = 0;
INSERT INTO t_05511_string SELECT s, arrayMap(f -> f.y, [CAST(tuple(2) AS Tuple(y UInt8))]) FROM file('$STRING_FILE', CSVWithNames) AS f;
SELECT * FROM t_05511_tuple_arg;
SELECT * FROM t_05511_string;

SELECT 'SQL user defined function';
INSERT INTO t_05511 SELECT x, $UDF(0) FROM file('$CSV_FILE', CSVWithNames);
SELECT * FROM t_05511;
TRUNCATE TABLE t_05511;

SELECT 'window';
INSERT INTO t_05511 SELECT x, row_number() OVER (ORDER BY coalesce(COLUMNS('y'), 0)) FROM file('$ORDER_FILE', CSVWithNames);
SELECT * FROM t_05511 ORDER BY x;
TRUNCATE TABLE t_05511;

SELECT 'named window';
INSERT INTO t_05511 SELECT x, row_number() OVER w FROM file('$ORDER_FILE', CSVWithNames) WINDOW w AS (ORDER BY coalesce(COLUMNS('y'), 0));
SELECT * FROM t_05511 ORDER BY x;
TRUNCATE TABLE t_05511;

SELECT 'count(*) and a window without columns keep the structure of the insertion table';
INSERT INTO t_05511_count SELECT s, count(*) FROM file('$STRING_FILE', CSVWithNames) GROUP BY s;
INSERT INTO t_05511_count SELECT s, row_number() OVER () FROM file('$STRING_FILE', CSVWithNames);
SELECT * FROM t_05511_count;

SELECT 'alias of a constant keeps the structure of the insertion table';
INSERT INTO t_05511_tag WITH 'tag' AS k SELECT s, k FROM file('$STRING_FILE', CSVWithNames);
INSERT INTO t_05511_tag3 SELECT s, 'tag' AS k, k FROM file('$STRING_FILE', CSVWithNames);
SELECT * FROM t_05511_tag;
SELECT * FROM t_05511_tag3;
TRUNCATE TABLE t_05511_tag;
TRUNCATE TABLE t_05511_tag3;

SELECT 'alias chains and constant aliases inside expressions keep the structure of the insertion table';
INSERT INTO t_05511_tag WITH 'tag' AS k, k AS kk SELECT s, kk FROM file('$STRING_FILE', CSVWithNames);
INSERT INTO t_05511_tag WITH s AS ss SELECT s, ss FROM file('$STRING_FILE', CSVWithNames);
INSERT INTO t_05511_tag WITH s AS ss SELECT ss, s FROM file('$STRING_FILE', CSVWithNames);
INSERT INTO t_05511_tag WITH 'subquery' AS k SELECT s, (SELECT k) FROM file('$STRING_FILE', CSVWithNames);
SELECT * FROM t_05511_tag ORDER BY c;
TRUNCATE TABLE t_05511_tag;
TRUNCATE TABLE t_05511_count;
INSERT INTO t_05511_count WITH 1 AS k SELECT s, row_number() OVER (ORDER BY k) FROM file('$STRING_FILE', CSVWithNames);
INSERT INTO t_05511_count WITH a -> a * 2 AS f, a -> f(a) AS g SELECT s, g(1) FROM file('$STRING_FILE', CSVWithNames);
SELECT * FROM t_05511_count ORDER BY c;

SELECT 'local aliases in scalar subqueries and lambdas keep the structure of the insertion table';
TRUNCATE TABLE t_05511_count;
INSERT INTO t_05511_count SELECT s, (WITH 1 AS k SELECT k) FROM file('$STRING_FILE', CSVWithNames);
INSERT INTO t_05511_count SELECT s, (SELECT 1 AS k WHERE k = 1) FROM file('$STRING_FILE', CSVWithNames);
INSERT INTO t_05511_count SELECT s, arrayMap(a -> (a AS b) + b, [1])[1] FROM file('$STRING_FILE', CSVWithNames);
INSERT INTO t_05511_count WITH n AS k SELECT s, (WITH 3 AS k SELECT k) FROM file('$STRING_FILE', CSVWithNames);
INSERT INTO t_05511_count SELECT s, (WITH CAST(tuple(4) AS Tuple(k UInt8)) AS q SELECT q.k) FROM file('$STRING_FILE', CSVWithNames);
INSERT INTO t_05511_count WITH 4 AS k SELECT s, (WITH k + 1 AS k SELECT k) FROM file('$STRING_FILE', CSVWithNames);
INSERT INTO t_05511_count SELECT s, (WITH a -> a * 2 AS f, f AS g SELECT g(3)) FROM file('$STRING_FILE', CSVWithNames);
INSERT INTO t_05511_count WITH n AS k, k AS z SELECT s, (WITH 7 AS k SELECT z) FROM file('$STRING_FILE', CSVWithNames);
INSERT INTO t_05511_count WITH a -> a + n AS f, f AS z SELECT s, (WITH a -> a + 7 AS f SELECT z(1)) FROM file('$STRING_FILE', CSVWithNames);
SELECT * FROM t_05511_count ORDER BY c;

SELECT 'local aliases that read a source column';
INSERT INTO t_05511 WITH 9 AS k SELECT x, (WITH y AS k SELECT k) FROM file('$CSV_FILE', CSVWithNames);
INSERT INTO t_05511 WITH 9 AS k, k AS z SELECT x, (WITH y AS k SELECT z) FROM file('$CSV_FILE', CSVWithNames);
INSERT INTO t_05511 WITH 9 AS k, k + 1 AS z SELECT x, (WITH y AS k SELECT z) FROM file('$CSV_FILE', CSVWithNames);
INSERT INTO t_05511 WITH 9 AS k, a -> a + k AS f, f AS z SELECT x, (WITH y AS k SELECT z(1)) FROM file('$CSV_FILE', CSVWithNames);
INSERT INTO t_05511 WITH y AS k SELECT x, arrayMap(y -> y + k, [4])[1] FROM file('$CSV_FILE', CSVWithNames);
INSERT INTO t_05511 WITH n AS k, k AS y SELECT x, (WITH 7 AS k SELECT y)
    FROM file('$CSV_FILE', CSVWithNames) SETTINGS enable_global_with_statement = 0;
INSERT INTO t_05511 SELECT x, (WITH 7 AS f SELECT f.y) FROM file('$CSV_FILE', CSVWithNames) AS f;
INSERT INTO t_05511 SELECT x, arrayMap(a -> (coalesce(COLUMNS('y'), 0) AS b) + b, [1])[1] FROM file('$CSV_FILE', CSVWithNames);
INSERT INTO t_05511 SELECT x, arrayMap(a -> ((a + y) AS y) + y, [1])[1] FROM file('$CSV_FILE', CSVWithNames);
INSERT INTO t_05511 WITH 1 AS f SELECT x, (WITH a -> a * y AS f, f AS g SELECT g(3)) FROM file('$CSV_FILE', CSVWithNames);
INSERT INTO t_05511
SELECT x, arrayMap(q -> q.v + (WITH CAST(tuple(y) AS Tuple(v UInt8)) AS q SELECT tuple(q.COLUMNS('v')).1),
                   [CAST(tuple(3) AS Tuple(v UInt8))])[1]
FROM file('$CSV_FILE', CSVWithNames);
SELECT * FROM t_05511 ORDER BY y;
TRUNCATE TABLE t_05511;

SELECT 'alias chain that reads another column';
INSERT INTO t_05511 WITH coalesce(COLUMNS('y'), 0) AS k, k AS kk SELECT x, kk FROM file('$CSV_FILE', CSVWithNames);
INSERT INTO t_05511 WITH y AS yy SELECT x, yy FROM file('$CSV_FILE', CSVWithNames);
SELECT * FROM t_05511;
TRUNCATE TABLE t_05511;

SELECT 'prefer_column_name_to_alias with a present and a missing source column';
INSERT INTO t_05511 WITH x AS y SELECT x, y FROM file('$CSV_FILE', CSVWithNames) SETTINGS prefer_column_name_to_alias = 1;
INSERT INTO t_05511 WITH x AS z SELECT x, z FROM file('$CSV_FILE', CSVWithNames) SETTINGS prefer_column_name_to_alias = 1;
SELECT * FROM t_05511 ORDER BY y;
TRUNCATE TABLE t_05511;

SELECT 'scalar subquery keeps the structure of the insertion table';
INSERT INTO t_05511_tag SELECT s, (SELECT 'tag') FROM file('$STRING_FILE', CSVWithNames);
INSERT INTO t_05511_tag SELECT s, (SELECT toString(max(number)) FROM numbers(3)) FROM file('$STRING_FILE', CSVWithNames);
INSERT INTO t_05511_tag3 SELECT *, (SELECT 'tag') FROM file('$STRING_FILE', CSVWithNames);
SELECT * FROM t_05511_tag ORDER BY c;
SELECT * FROM t_05511_tag3;

SELECT 'correlated scalar subquery';
INSERT INTO t_05511 SELECT x, (SELECT y) FROM file('$CSV_FILE', CSVWithNames);
SELECT * FROM t_05511;
TRUNCATE TABLE t_05511;

SELECT 'asterisk with REPLACE of a covered column keeps the structure of the insertion table';
INSERT INTO t_05511_sn SELECT * REPLACE (concat(s, '!') AS s) FROM file('$STRING_FILE', CSVWithNames);
SELECT * FROM t_05511_sn;

SELECT 'asterisk with REPLACE of a removed column';
INSERT INTO t_05511_x SELECT * EXCEPT y REPLACE (x + y AS x) FROM file('$CSV_FILE', CSVWithNames);
SELECT * FROM t_05511_x;

SELECT 'matcher qualified by a lambda argument that also names the table function';
INSERT INTO t_05511 SELECT x, arrayMap(f -> coalesce(f.COLUMNS('y'), 0), [1])[1] FROM file('$CSV_FILE', CSVWithNames) AS f;
INSERT INTO t_05511 SELECT x, arrayMap(f -> coalesce(f.COLUMNS('y'), 0), [CAST(tuple(9) AS Tuple(y UInt8))])[1]
    FROM file('$CSV_FILE', CSVWithNames) AS f SETTINGS analyzer_compatibility_prefer_alias_over_subcolumn = 1;
SELECT * FROM t_05511;
TRUNCATE TABLE t_05511;

SELECT 'lambda alias, SQL user defined function and named window without columns keep the structure of the insertion table';
TRUNCATE TABLE t_05511_count;
INSERT INTO t_05511_count WITH a -> a * 2 AS f SELECT s, f(1) FROM file('$STRING_FILE', CSVWithNames);
INSERT INTO t_05511_count SELECT s, $UDF_ARGUMENTS_ONLY(1) FROM file('$STRING_FILE', CSVWithNames);
INSERT INTO t_05511_count SELECT s, row_number() OVER w FROM file('$STRING_FILE', CSVWithNames) WINDOW w AS ();
SELECT * FROM t_05511_count ORDER BY c;

SELECT 'count variants keep the structure of the insertion table';
TRUNCATE TABLE t_05511_count;
INSERT INTO t_05511_count_state SELECT s, countState(*) FROM file('$STRING_FILE', CSVWithNames) GROUP BY s;
INSERT INTO t_05511_count SELECT s, countIf(*, 1) FROM file('$STRING_FILE', CSVWithNames) GROUP BY s;
INSERT INTO t_05511_count SELECT s, count(COLUMNS('n')) FROM file('$STRING_FILE', CSVWithNames) GROUP BY s;
SELECT s, finalizeAggregation(c) FROM t_05511_count_state;
SELECT * FROM t_05511_count;

SELECT 'asterisk with REPLACE of a qualified or self-aliased covered column keeps the structure of the insertion table';
TRUNCATE TABLE t_05511_sn;
INSERT INTO t_05511_sn SELECT * REPLACE (concat(f.s, '!') AS s) FROM file('$STRING_FILE', CSVWithNames) AS f;
INSERT INTO t_05511_sn WITH s AS s SELECT * REPLACE (concat(s, '?') AS s) FROM file('$STRING_FILE', CSVWithNames);
SELECT * FROM t_05511_sn ORDER BY s;

SELECT 'an expression needs the source type even when its input is also projected as a string';
TRUNCATE TABLE t_05511_count;
INSERT INTO t_05511_count SELECT n, n + 1 FROM file('$STRING_FILE', CSVWithNames);
INSERT INTO t_05511_count WITH n AS v, v + 2 AS increment SELECT n, increment FROM file('$STRING_FILE', CSVWithNames);
INSERT INTO t_05511_count SELECT n, arrayMap(a -> n + a, [3])[1] FROM file('$STRING_FILE', CSVWithNames);
SELECT * FROM t_05511_count ORDER BY c;

SELECT 'SQL user defined functions and named windows in scalar subqueries';
TRUNCATE TABLE t_05511_count;
INSERT INTO t_05511 WITH 9 AS k SELECT x, (WITH y AS k SELECT $UDF_CAPTURE(0)) FROM file('$CSV_FILE', CSVWithNames);
INSERT INTO t_05511_count WITH n AS k SELECT s, (WITH n AS a, 3 AS k SELECT $UDF_CAPTURE(1)) FROM file('$STRING_FILE', CSVWithNames);
INSERT INTO t_05511_count SELECT s, (SELECT row_number() OVER w WINDOW w AS ()) FROM file('$STRING_FILE', CSVWithNames);
INSERT INTO t_05511_count WITH n AS k
SELECT s, (WITH 5 AS k SELECT first_value(k) OVER w WINDOW p AS (ORDER BY k), w AS (p)) FROM file('$STRING_FILE', CSVWithNames);
INSERT INTO t_05511 SELECT x, (SELECT row_number() OVER w WINDOW w AS ()) FROM file('$CSV_FILE', CSVWithNames) WINDOW w AS (ORDER BY y);
INSERT INTO t_05511_count WITH 9 AS k
SELECT s, (WITH $UDF_ARGUMENTS_ONLY(1) AS k SELECT $UDF_CAPTURE(1)) FROM file('$STRING_FILE', CSVWithNames);
SELECT * FROM t_05511 ORDER BY y;
SELECT * FROM t_05511_count ORDER BY c;

DROP FUNCTION $UDF;
DROP FUNCTION $UDF_ARGUMENTS_ONLY;
DROP FUNCTION $UDF_CAPTURE;
DROP TABLE t_05511;
DROP TABLE t_05511_parquet;
DROP TABLE t_05511_string;
DROP TABLE t_05511_x;
DROP TABLE t_05511_tuple;
DROP TABLE t_05511_tuple_arg;
DROP TABLE t_05511_count;
DROP TABLE t_05511_tag;
DROP TABLE t_05511_tag3;
DROP TABLE t_05511_sn;
DROP TABLE t_05511_count_state;
"

rm -f "${USER_FILES_PATH:?}/$CSV_FILE" "${USER_FILES_PATH:?}/$PARQUET_FILE" "${USER_FILES_PATH:?}/$STRING_FILE" "${USER_FILES_PATH:?}/$ORDER_FILE"
