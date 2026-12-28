-- Tags: no-fasttest, no-msan
-- Tag no-fasttest, no-msan: the Vortex format is not included in the fast test and MSan builds
-- Random settings limits: optimize_arithmetic_operations_in_aggregate_functions=(1, None)

-- `min` / `max` answered from the statistics of a Vortex file (`VortexReadMinMaxFromStatistics` = 1) must return the
-- same values as reading the data; every other case must read the data (0).

SET engine_file_truncate_on_insert = 1;

INSERT INTO FUNCTION file(currentDatabase() || '_06069_1.vortex')
SELECT
    number AS i,
    toInt32(toInt64(number) - 5000) AS s,
    number + 9223372036854775808 AS big,
    toInt64(number) - 5000 AS neg,
    toDate('2020-01-01') + number % 3000 AS d,
    toDate32('1960-01-01') + number AS d32,
    toDateTime('2020-01-01 00:00:00', 'UTC') + number * 3600 AS dt,
    addMilliseconds(toDateTime64('2020-01-01 00:00:00', 3, 'UTC'), number * 13) AS t64,
    toDecimal64(number, 3) / 7 AS dec,
    toDecimal128(number, 10) - 5000 AS dec128,
    if(number % 3 = 0, NULL, toInt64(number) * 2 - 7000) AS n,
    if(number < 3000, NULL, number) AS nn,
    CAST(NULL AS Nullable(Int64)) AS an,
    toString(number) AS str,
    if(number = 5000, nan, toFloat64(number)) AS f,
    toBool(number % 2) AS b,
    toUInt8(2 + number % 2) AS u8
FROM numbers(10000);

INSERT INTO FUNCTION file(currentDatabase() || '_06069_2.vortex') SELECT number + 20000 AS i FROM numbers(100);

DROP TABLE IF EXISTS t_06069;
CREATE TABLE t_06069 (i UInt64, d Date, x Int64 DEFAULT 42) ENGINE = File(Vortex);
INSERT INTO t_06069 (i, d) SELECT number, toDate('2021-01-01') + number FROM numbers(1000);

SET optimize_min_max_from_files = 1;

-- Answered from the statistics. `Date` and `DateTime` are written as `vortex.date` and `vortex.timestamp`, which are
-- read as `Date32` and `DateTime64(0)` and converted.
SELECT min(i), max(i), min(s), max(s), min(big), max(big) FROM file(currentDatabase() || '_06069_1.vortex') SETTINGS log_comment = '06069-ints';
SELECT min(d), max(d), min(d32), max(d32), min(dt), max(dt) FROM file(currentDatabase() || '_06069_1.vortex', Vortex, 'd Date, d32 Date32, dt DateTime(''UTC'')') SETTINGS log_comment = '06069-dates';
SELECT min(t64), max(t64), min(dec), max(dec), min(dec128), max(dec128) FROM file(currentDatabase() || '_06069_1.vortex') SETTINGS log_comment = '06069-datetime64_decimal';
SELECT min(n), max(n), min(i), max(i) FROM file(currentDatabase() || '_06069_1.vortex') SETTINGS log_comment = '06069-nullable';
SELECT min(nn), max(nn) FROM file(currentDatabase() || '_06069_1.vortex', Vortex, 'nn UInt64') SETTINGS log_comment = '06069-null_as_default';
SELECT min(i), max(s) FROM file(currentDatabase() || '_06069_1.vortex') SETTINGS log_comment = '06069-two_columns';
SELECT min(i), max(i) FROM file(currentDatabase() || '_06069_{1,2}.vortex') SETTINGS log_comment = '06069-glob';
SELECT min(s), max(s) FROM file(currentDatabase() || '_06069_{1,2}.vortex', Vortex, 's Int32') SETTINGS log_comment = '06069-missing_column';
-- `i + 1` can overflow `UInt64` and stays inside `min`. `min(s + 1)` (`Int32`) needs `count()` for a file without rows, `min(s + 0)` and `min(s * 3)` do not.
SELECT min(i + 1) FROM file(currentDatabase() || '_06069_1.vortex') SETTINGS log_comment = '06069-expression';
SELECT min(s + 1) FROM file(currentDatabase() || '_06069_1.vortex') SETTINGS log_comment = '06069-expression_narrow';
SELECT min(s + 0), max(s - 0), min(0 - s) FROM file(currentDatabase() || '_06069_1.vortex') SETTINGS log_comment = '06069-expression_zero';
SELECT min(s * 3) FROM file(currentDatabase() || '_06069_1.vortex') SETTINGS log_comment = '06069-expression_multiply';
SELECT min(i), max(i), min(d), max(d) FROM t_06069 SETTINGS log_comment = '06069-file_engine';
SELECT min(i), max(i) FROM file(currentDatabase() || '_06069_1.vortex', Vortex, 'i UInt16') SETTINGS log_comment = '06069-narrow_fits';

-- Read: the statistics are not the extrema in the output type, or not of the rows that `min` / `max` see.
SELECT min(an), max(an) FROM file(currentDatabase() || '_06069_1.vortex') SETTINGS log_comment = '06069-all_null';
SELECT min(t64), max(t64) FROM file(currentDatabase() || '_06069_1.vortex', Vortex, 't64 DateTime64(1, ''UTC'')') SETTINGS log_comment = '06069-rescale';
SELECT min(str), max(str) FROM file(currentDatabase() || '_06069_1.vortex') SETTINGS log_comment = '06069-string';
SELECT min(f), max(f) FROM file(currentDatabase() || '_06069_1.vortex') SETTINGS log_comment = '06069-float_nan';
SELECT min(b), max(b) FROM file(currentDatabase() || '_06069_1.vortex') SETTINGS log_comment = '06069-bool';
SELECT min(u8), max(u8) FROM file(currentDatabase() || '_06069_1.vortex', Vortex, 'u8 Bool') SETTINGS log_comment = '06069-uint8_as_bool';
SELECT min(b), max(b) FROM file(currentDatabase() || '_06069_1.vortex', Vortex, 'b UInt8') SETTINGS log_comment = '06069-bool_as_uint8';
SELECT min(neg), max(neg) FROM file(currentDatabase() || '_06069_1.vortex', Vortex, 'neg UInt64') SETTINGS log_comment = '06069-int64_as_uint64';
SELECT min(big), max(big) FROM file(currentDatabase() || '_06069_1.vortex', Vortex, 'big Int64') SETTINGS log_comment = '06069-uint64_as_int64';
SELECT min(i), max(i) FROM file(currentDatabase() || '_06069_1.vortex', Vortex, 'i UInt8') SETTINGS log_comment = '06069-narrow';
SELECT min(str), max(str) FROM file(currentDatabase() || '_06069_1.vortex', Vortex, 'str Int64') SETTINGS log_comment = '06069-string_as_int';
SELECT min(x), max(x) FROM t_06069 SETTINGS log_comment = '06069-default_column';
SELECT min(i), max(_file) = currentDatabase() || '_06069_1.vortex' FROM file(currentDatabase() || '_06069_1.vortex') SETTINGS log_comment = '06069-virtual_column';

-- Read: not only `min` / `max` of the rows of the file.
SELECT min(i), max(i) FROM file(currentDatabase() || '_06069_1.vortex') WHERE s > 0 SETTINGS log_comment = '06069-where';
SELECT b, min(i), max(i) FROM file(currentDatabase() || '_06069_1.vortex') GROUP BY b ORDER BY b SETTINGS log_comment = '06069-group_by';
SELECT min(i), count() FROM file(currentDatabase() || '_06069_1.vortex') SETTINGS log_comment = '06069-count';
SELECT min(i), max(i) FROM file(currentDatabase() || '_06069_1.vortex') SETTINGS optimize_min_max_from_files = 0, log_comment = '06069-disabled';

SYSTEM FLUSH LOGS query_log;
SELECT log_comment, ProfileEvents['VortexReadMinMaxFromStatistics']
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND is_initial_query AND log_comment LIKE '06069-%'
ORDER BY event_time_microseconds;

DROP TABLE t_06069;
