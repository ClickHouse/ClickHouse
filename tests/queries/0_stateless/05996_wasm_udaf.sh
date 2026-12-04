#!/usr/bin/env bash
# Tags: no-fasttest, no-msan
# no-fasttest: the fast test build has no WebAssembly runtime.
# no-msan: the same limit as for the other WebAssembly tests.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Functions and modules are global objects, so their names have the database name as a prefix.
P="${CLICKHOUSE_DATABASE}_"
MODULE="${P}aggregate_abi"

${CLICKHOUSE_CLIENT} --query "INSERT INTO system.webassembly_modules (name, code) SELECT '${MODULE}', code FROM input('code String') FORMAT RawBlob" < "${CUR_DIR}/wasm/aggregate_abi.wasm"

${CLICKHOUSE_CLIENT} << EOF
-- The state cannot be written to disk or sent to another server.
SET max_bytes_before_external_group_by = 0, max_bytes_ratio_before_external_group_by = 0;
SET max_bytes_before_external_sort = 0, max_bytes_ratio_before_external_sort = 0;
SET enable_parallel_replicas = 0;

CREATE AGGREGATE FUNCTION ${P}wsum LANGUAGE WASM FROM '${MODULE}' :: 'wsum'
    ARGUMENTS (x Int64, w Int64) STATE Int64 SETTINGS serialization_format = 'RowBinary';

CREATE AGGREGATE FUNCTION ${P}avg LANGUAGE WASM FROM '${MODULE}' :: 'avg'
    ARGUMENTS (x Float64) STATE Tuple(Float64, UInt64) RETURNS Float64 DETERMINISTIC SETTINGS serialization_format = 'RowBinary';

CREATE AGGREGATE FUNCTION ${P}maxstr LANGUAGE WASM FROM '${MODULE}' :: 'maxstr'
    ARGUMENTS (s String) STATE String SETTINGS serialization_format = 'RowBinary';

-- The state type is String by default.
CREATE AGGREGATE FUNCTION ${P}maxlen LANGUAGE WASM FROM '${MODULE}' :: 'maxstr'
    ARGUMENTS (s String) RETURNS UInt64 SETTINGS serialization_format = 'RowBinary';

SELECT '-- system.functions';
SELECT replaceAll(name, '${P}', ''), is_aggregate, origin, replaceAll(syntax, '${P}', ''), returned_value
FROM system.functions WHERE name IN ('${P}wsum', '${P}avg', '${P}maxstr', '${P}maxlen') ORDER BY name;
SELECT replaceRegexpOne(replaceAll(create_query, '${P}', ''), 'SHA256_HASH \'[0-9a-f]+\' ', '') FROM system.functions WHERE name = '${P}avg' FORMAT TSVRaw;

SELECT '-- no key';
SELECT ${P}wsum(number, 2), ${P}avg(number), ${P}maxstr(toString(number)), ${P}maxlen(toString(number)) FROM numbers(1000);
SELECT toTypeName(${P}wsum(number, 2)), toTypeName(${P}avg(number)), toTypeName(${P}maxstr(toString(number))), toTypeName(${P}maxlen(toString(number))) FROM numbers(1);

SELECT '-- empty input';
SELECT ${P}wsum(number, 2), ${P}avg(number), ${P}maxstr(toString(number)), ${P}maxlen(toString(number)) FROM numbers(0);
SELECT ${P}wsum(number, 2) FROM numbers(0) GROUP BY number;

SELECT '-- keys';
SELECT number % 5 AS k, ${P}wsum(number, 1), ${P}avg(number), ${P}maxstr(toString(number)), ${P}maxlen(toString(number))
FROM numbers(1000) GROUP BY k ORDER BY k;

SELECT '-- many keys, two-level aggregation';
SELECT count(), countIf(a != b), countIf(c != d), countIf(e != f)
FROM
(
    SELECT
        number % 50000 AS k,
        ${P}wsum(number, 3) AS a, sum(number * 3) AS b,
        ${P}avg(number) AS c, avg(number) AS d,
        ${P}maxstr(toString(number)) AS e, max(toString(number)) AS f
    FROM numbers_mt(500000) GROUP BY k
)
SETTINGS max_threads = 4, group_by_two_level_threshold = 1000, group_by_two_level_threshold_bytes = 0;

SELECT '-- small blocks and small guest calls';
SELECT number % 3 AS k, ${P}wsum(number, 1), ${P}avg(number), ${P}maxstr(toString(number)) FROM numbers(100) GROUP BY k ORDER BY k
SETTINGS max_block_size = 7;
SELECT number % 3 AS k, ${P}wsum(number, 1), ${P}avg(number), ${P}maxstr(toString(number)) FROM numbers(100) GROUP BY k ORDER BY k
SETTINGS webassembly_udf_max_input_block_size = 2;

SELECT '-- argument types';
SELECT ${P}wsum(toInt8(number), toUInt16(2)), ${P}avg(toFloat32(number)), ${P}avg(toInt32(number)) FROM numbers(10);
SELECT ${P}wsum(1, 1), ${P}avg(materialize(2)), ${P}maxstr('a') FROM numbers(10);
SELECT ${P}maxstr(toLowCardinality(toString(number))) FROM numbers(10);
SELECT ${P}maxstr(s) FROM (SELECT toString(number) AS s FROM numbers(10)) SETTINGS optimize_functions_to_subcolumns = 0;

SELECT '-- NULL arguments';
SELECT ${P}wsum(x, 1), ${P}avg(x) FROM (SELECT if(number % 2 = 0, NULL, toInt64(number)) AS x FROM numbers(10));
SELECT ${P}wsum(x, 1), ${P}avg(x), ${P}maxstr(s) FROM (SELECT CAST(NULL AS Nullable(Int64)) AS x, CAST(NULL AS Nullable(String)) AS s FROM numbers(3));
SELECT ${P}wsum(NULL, 1), ${P}avg(NULL);

SELECT '-- combinators';
SELECT ${P}wsumIf(number, 1, number % 2 = 0), ${P}avgIf(number, number < 3), ${P}maxstrIf(toString(number), number < 5) FROM numbers(10);
SELECT ${P}wsumArray([1, 2, 3], [10, 10, 10]), ${P}avgArray([1., 2., 6.]);
SELECT ${P}avgOrNull(number), ${P}avgOrDefault(number) FROM numbers(0);
SELECT ${P}avgDistinct(number % 4) FROM numbers(100);
SELECT ${P}wsumForEach([number, number * 2], [1, 1]) FROM numbers(4);
SELECT ${P}avgMerge(s), ${P}wsumMerge(w) FROM (SELECT ${P}avgState(number) AS s, ${P}wsumState(number, 1) AS w FROM numbers(100) GROUP BY number % 7);
SELECT replaceAll(toTypeName(${P}avgState(number)), '${P}', '') FROM numbers(1);
SELECT ${P}avgMergeState(s) IS NOT NULL FROM (SELECT ${P}avgState(number) AS s FROM numbers(100) GROUP BY number % 7);

SELECT '-- functions that use states';
SELECT k, finalizeAggregation(s) FROM (SELECT number % 3 AS k, ${P}avgState(number) AS s FROM numbers(10) GROUP BY k) ORDER BY k;
SELECT arrayReduce('${P}avg', [1., 2., 6.]), arrayReduce('${P}wsum', [1, 2, 3], [10, 10, 10]);
SELECT arrayReduceInRanges('${P}wsum', [(1, 2), (2, 2)], [1, 2, 3], [10, 10, 10]);
SELECT finalizeAggregation(initializeAggregation('${P}avgState', 5.));
SELECT runningAccumulate(s) FROM (SELECT number AS k, ${P}wsumState(number, 1) AS s FROM numbers(5) GROUP BY k ORDER BY k)
SETTINGS allow_deprecated_error_prone_window_functions = 1, max_threads = 1;

SELECT '-- window';
SELECT
    number,
    ${P}wsum(number, 1) OVER (ORDER BY number ROWS BETWEEN 1 PRECEDING AND CURRENT ROW),
    ${P}avg(number) OVER (PARTITION BY number % 2 ORDER BY number),
    ${P}maxstr(toString(number)) OVER ()
FROM numbers(6) ORDER BY number;

SELECT '-- totals, rollup, cube, grouping sets';
SELECT number % 2 AS k, ${P}wsum(number, 1), ${P}avg(number) FROM numbers(10) GROUP BY k WITH TOTALS ORDER BY k;
SELECT number % 2 AS a, number % 3 AS b, ${P}wsum(number, 1), ${P}avg(number) FROM numbers(12) GROUP BY ROLLUP(a, b) ORDER BY a, b;
SELECT number % 2 AS a, number % 3 AS b, ${P}wsum(number, 1) FROM numbers(12) GROUP BY CUBE(a, b) ORDER BY a, b;
SELECT number % 2 AS a, number % 3 AS b, ${P}wsum(number, 1) FROM numbers(12) GROUP BY GROUPING SETS ((a), (b)) ORDER BY a, b;
SELECT number % 4 AS k, ${P}wsum(number, 1) AS s FROM numbers(100) GROUP BY k HAVING s > 1200 ORDER BY k;

SELECT '-- aggregation in order';
CREATE TABLE t (k UInt64, x Int64) ENGINE = MergeTree ORDER BY k;
INSERT INTO t SELECT number % 10, number FROM numbers(1000);
INSERT INTO t SELECT number % 10, number FROM numbers(1000);
SELECT k, ${P}wsum(x, 1), ${P}avg(x) FROM t GROUP BY k ORDER BY k SETTINGS optimize_aggregation_in_order = 1;
DROP TABLE t;

DROP FUNCTION ${P}wsum;
DROP FUNCTION ${P}avg;
DROP FUNCTION ${P}maxstr;
DROP FUNCTION ${P}maxlen;
DELETE FROM system.webassembly_modules WHERE name = '${MODULE}';
EOF
