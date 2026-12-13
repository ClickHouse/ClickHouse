-- The choices that the aggregation makes by the properties of the blocks (narrow ranges of the keys, runs of equal keys),
-- found in the blocks themselves or taken from the statistics of the data parts, must not change the results.
-- Every query prints one line: the number of groups and the sums over the groups.

-- Several blocks in several threads: the choice is made by the first block and is revised by the next ones,
-- and the states of the threads are merged.
SET max_block_size = 8192;
SET max_threads = 2;

-- One key with a narrow range in a wide type; at the bounds of the types; negative.
SELECT 1, count(), sum(k), sum(c), sum(s) FROM (SELECT toInt64(2000 + number % 27) AS k, count() AS c, sum(number) AS s FROM numbers(100000) GROUP BY k);
SELECT 2, count(), sum(c), sum(s), min(k), max(k) FROM (SELECT toUInt64(18446744073709551000 + number % 600) AS k, count() AS c, sum(number) AS s FROM numbers(100000) GROUP BY k);
SELECT 3, count(), sum(c), sum(s), min(k), max(k) FROM (SELECT toInt64(-9223372036854775808 + number % 300) AS k, count() AS c, sum(number) AS s FROM numbers(100000) GROUP BY k);
SELECT 4, count(), sum(k), sum(c), sum(s), sum(m) FROM (SELECT toInt32(number % 200 - 100) AS k, count() AS c, sum(number) AS s, max(number) AS m FROM numbers(100000) GROUP BY k);
SELECT 5, count(), sum(toUInt32(k)), sum(c), sum(s) FROM (SELECT toDate('2020-01-01') + number % 400 AS k, count() AS c, sum(number) AS s FROM numbers(100000) GROUP BY k);

-- Several keys.
SELECT 6, count(), sum(a), sum(b), sum(c), sum(n), sum(s) FROM (SELECT toInt64(number % 10) AS a, toInt64(100 + number % 20) AS b, toInt64(-5 + number % 10) AS c, count() AS n, sum(number) AS s FROM numbers(100000) GROUP BY a, b, c);
SELECT 7, count(), sum(a), sum(toUInt32(d)), sum(n), sum(u) FROM (SELECT toUInt16(number % 300) AS a, toDate('2020-01-01') + number % 7 AS d, count() AS n, uniqExact(number % 1000) AS u FROM numbers(100000) GROUP BY a, d);
SELECT 8, count(), sum(n), sum(s) FROM (SELECT toInt64(-9223372036854775808 + number % 3) AS a, toUInt64(18446744073709551615 - number % 4) AS b, count() AS n, sum(number) AS s FROM numbers(100000) GROUP BY a, b);
SELECT 9, count(), sum(a), sum(n) FROM (SELECT toInt64(number % 5) AS a, toInt64(7) AS b, count() AS n FROM numbers(100000) GROUP BY a, b);

-- The range grows from block to block: the packed keys get more bits, and then do not fit.
SELECT 10, count(), sum(k), sum(c), sum(s) FROM (SELECT toInt64(intDiv(number, 100)) AS k, count() AS c, sum(number) AS s FROM numbers(300000) GROUP BY k);
SELECT 11, count(), sum(k), sum(c), sum(s) FROM (SELECT toInt64(intDiv(number, 3)) AS k, count() AS c, sum(number) AS s FROM numbers(300000) GROUP BY k);
SELECT 12, count(), sum(k), sum(m), sum(s) FROM (SELECT toInt64(if(number < 250000, number % 100, number)) AS k, toInt64(number % 3) AS m, sum(number) AS s FROM numbers(300000) GROUP BY k, m);

-- Runs of equal keys: numbers, strings, several keys, a lone count, short runs, runs only in a part of the data.
SELECT 13, count(), sum(k), sum(s), sum(m) FROM (SELECT intDiv(number, 1000) AS k, sum(number) AS s, max(number) AS m FROM numbers(300000) GROUP BY k);
SELECT 14, count(), sum(c), sum(s) FROM (SELECT toString(intDiv(number, 500)) AS k, count() AS c, sum(number) AS s FROM numbers(300000) GROUP BY k);
SELECT 15, count(), sum(c), sum(s), sum(u) FROM (SELECT toString(intDiv(number, 500)) AS k, toInt64(intDiv(number, 1000)) AS m, count() AS c, sum(number) AS s, uniqExact(number % 100) AS u FROM numbers(300000) GROUP BY k, m);
SELECT 16, count(), sum(k), sum(c) FROM (SELECT intDiv(number, 1000) AS k, count() AS c FROM numbers(300000) GROUP BY k);
SELECT 17, count(), sum(k), sum(s) FROM (SELECT intDiv(number, 3) AS k, sum(number) AS s FROM numbers(300000) GROUP BY k);
SELECT 18, count(), sum(k), sum(s) FROM (SELECT if(number % 20000 < 10000, intDiv(number, 1000), number) AS k, sum(number) AS s FROM numbers(300000) GROUP BY k);
SELECT 19, count(), sum(c), sum(length(a)) FROM (SELECT toInt64(intDiv(number, 1000) % 50) AS k, count() AS c, arraySort(groupArray(number % 3)) AS a FROM numbers(300000) GROUP BY k);

-- The table of the packed keys gives way when the aggregation writes to disk or converts to the two-level tables.
SELECT 20, count(), sum(k), sum(m), sum(c), sum(s) FROM (SELECT toInt64(number % 50) AS k, toInt64(intDiv(number, 2000)) AS m, count() AS c, sum(number) AS s FROM numbers(16000) GROUP BY k, m SETTINGS max_bytes_before_external_group_by = 1, max_bytes_ratio_before_external_group_by = 0, max_threads = 1);
SELECT 21, count(), sum(k), sum(m), sum(c), sum(s) FROM (SELECT toInt64(number % 50) AS k, toInt64(intDiv(number, 30000)) AS m, count() AS c, sum(number) AS s FROM numbers(300000) GROUP BY k, m SETTINGS group_by_two_level_threshold = 1, group_by_two_level_threshold_bytes = 1);
SELECT 22, count(), sum(k), sum(c), sum(s) FROM (SELECT toInt64(number % 50) AS k, count() AS c, sum(number) AS s FROM numbers(300000) GROUP BY k WITH TOTALS);
SELECT 23, count(), sum(k), sum(c) FROM (SELECT toInt64(number % 50) AS k, count() AS c FROM numbers(0) GROUP BY k);

-- Only one kind of the choices.
SET use_block_hints_for_aggregation_key_runs = 0;
SELECT 24, count(), sum(a), sum(b), sum(c), sum(n), sum(s) FROM (SELECT toInt64(number % 10) AS a, toInt64(100 + number % 20) AS b, toInt64(-5 + number % 10) AS c, count() AS n, sum(number) AS s FROM numbers(100000) GROUP BY a, b, c);
SET use_block_hints_for_aggregation_key_runs = 1;
SET use_block_hints_for_aggregation_key_ranges = 0;
SELECT 25, count(), sum(k), sum(s), sum(m) FROM (SELECT intDiv(number, 1000) AS k, sum(number) AS s, max(number) AS m FROM numbers(300000) GROUP BY k);
SET use_block_hints_for_aggregation_key_ranges = 1;

-- The bounds of the keys come from the statistics of the data parts, which differ between the parts.
-- One thread reads the parts one after another.
SET use_statistics_for_block_hints = 1;
SET max_threads = 1;

DROP TABLE IF EXISTS t_block_hints;
CREATE TABLE t_block_hints
(
    id UInt64, year Int64, month UInt8, code Int32, d Date, s String, v Int64,
    e Enum8('a' = -100, 'b' = 5, 'c' = 100), d32 Date32, dt DateTime('UTC'), i8 Int8, high UInt64, low Int64
)
ENGINE = MergeTree ORDER BY id;

INSERT INTO t_block_hints SELECT
    number, 2000 + number % 10, number % 12, number % 7 - 3, toDate('2020-01-01') + number % 30, toString(intDiv(number, 500)), number,
    CAST(['a', 'b', 'c'][number % 3 + 1], 'Enum8(\'a\' = -100, \'b\' = 5, \'c\' = 100)'), toDate32('1960-01-01') + number % 50,
    toDateTime('2020-01-01 00:00:00', 'UTC') + number % 100, number % 20 - 10, 18446744073709551000 + number % 600, -9223372036854775808 + number % 300
FROM numbers(50000);

INSERT INTO t_block_hints SELECT
    50000 + number, 2010 + number % 10, number % 12, number % 7 - 3, toDate('2021-01-01') + number % 30, toString(intDiv(number, 500)), number,
    CAST(['a', 'b'][number % 2 + 1], 'Enum8(\'a\' = -100, \'b\' = 5, \'c\' = 100)'), toDate32('1980-01-01') + number % 50,
    toDateTime('2021-01-01 00:00:00', 'UTC') + number % 100, number % 20 + 100, number % 600, 9223372036854775000 + number % 300
FROM numbers(50000);

INSERT INTO t_block_hints SELECT
    100000 + number, 1900 + number % 131, number % 12, number % 1000 - 500, toDate('2000-01-01') + number % 3000, toString(intDiv(number, 500)), number,
    CAST(['b', 'c'][number % 2 + 1], 'Enum8(\'a\' = -100, \'b\' = 5, \'c\' = 100)'), toDate32('1900-01-01') + number % 5000,
    toDateTime('2000-01-01 00:00:00', 'UTC') + number % 100000, number % 256 - 128, number % 3, number % 3 - 1
FROM numbers(50000);

SELECT 26, count(), sum(year), sum(c), sum(s) FROM (SELECT year, count() AS c, sum(v) AS s FROM t_block_hints GROUP BY year);
SELECT 27, count(), sum(year), sum(month), sum(code), sum(c), sum(s) FROM (SELECT year, month, code, count() AS c, sum(v) AS s FROM t_block_hints GROUP BY year, month, code);
SELECT 28, count(), sum(toUInt32(d)), sum(code), sum(c) FROM (SELECT d, code, count() AS c FROM t_block_hints GROUP BY d, code);
SELECT 29, count(), sum(c), sum(sv) FROM (SELECT s, year, count() AS c, sum(v) AS sv FROM t_block_hints GROUP BY s, year);
SELECT 30, count(), sum(year), sum(c) FROM (SELECT year, count() AS c FROM t_block_hints PREWHERE code > 0 WHERE v % 2 = 0 GROUP BY year);
SELECT 31, count(), sum(y), sum(c) FROM (SELECT year + 1 AS y, month AS m, count() AS c FROM t_block_hints GROUP BY y, m);
SELECT 32, count(), sum(year), sum(c) FROM (SELECT year, count() AS c FROM (SELECT month AS year, v FROM t_block_hints) GROUP BY year);
SELECT 33, count(), sum(year), sum(c), sum(s) FROM (SELECT year, count() AS c, sum(v) AS s FROM t_block_hints WHERE id % 3 = 1 AND code > -2 GROUP BY year SETTINGS optimize_move_to_prewhere = 0);

-- The keys of the other types, at the bounds of the types.
SELECT 34, count(), sum(toInt64(e)), sum(i8), sum(c), sum(sv) FROM (SELECT e, i8, count() AS c, sum(v) AS sv FROM t_block_hints GROUP BY e, i8);
SELECT 35, count(), sum(toInt64(d32)), sum(toUInt64(dt)), sum(c) FROM (SELECT d32, dt, count() AS c FROM t_block_hints GROUP BY d32, dt);
SELECT 36, count(), sum(high % 1000), sum(c), sum(sv) FROM (SELECT high, count() AS c, sum(v) AS sv FROM t_block_hints GROUP BY high);
SELECT 37, count(), sum(low % 1000), sum(toInt64(e)), sum(c) FROM (SELECT low, e, count() AS c FROM t_block_hints GROUP BY low, e);

-- Something between the table and the aggregation adds rows or changes the values of a column under its name:
-- what the statistics tell about the column of the table does not hold for such a column.
SELECT 38, count(), sum(year), sum(c) FROM (SELECT year, count() AS c FROM (SELECT id * 2 AS id2, year FROM t_block_hints WHERE id < 3000 ORDER BY id2 WITH FILL STEP 1) GROUP BY year);
SELECT 39, count(), sum(year), sum(c) FROM (SELECT year, count() AS c FROM (SELECT arrayJoin([year, year + 500000]) AS year FROM t_block_hints) GROUP BY year);
SELECT 40, count(), sum(year), sum(c) FROM (SELECT year, count() AS c FROM (SELECT year FROM t_block_hints UNION ALL SELECT toInt64(number * 1000000) AS year FROM numbers(1000)) GROUP BY year);
SELECT 41, count(), sum(year), sum(c) FROM (SELECT year, count() AS c FROM t_block_hints AS l RIGHT JOIN (SELECT number AS id FROM numbers(149000, 2000)) AS r USING (id) GROUP BY year SETTINGS join_use_nulls = 0);
SELECT 42, count(), sum(year), sum(c) FROM (SELECT year, count() AS c FROM (SELECT number AS id FROM numbers(149000, 2000)) AS l LEFT JOIN t_block_hints AS r USING (id) GROUP BY year SETTINGS join_use_nulls = 0);
SELECT 43, count(), sum(year), sum(c) FROM (SELECT year, count() AS c FROM (SELECT if(id % 2 = 0, year, year + 300000) AS year FROM t_block_hints) GROUP BY year);
SELECT 44, count(), sum(year), sum(c) FROM (SELECT year, count() AS c FROM t_block_hints WHERE year = 2005 GROUP BY year);
SELECT 45, count(), sum(year), sum(c) FROM (SELECT year, count() AS c FROM (SELECT year FROM t_block_hints ORDER BY id LIMIT 70000) GROUP BY year);
SELECT 46, count(), sum(year), sum(month), sum(c) FROM (SELECT year, month, count() AS c FROM t_block_hints GROUP BY GROUPING SETS ((year), (month), (year, month)));

-- The values and the types of the columns change.
ALTER TABLE t_block_hints UPDATE year = year + 100000 WHERE id % 3 = 0 SETTINGS mutations_sync = 2;
ALTER TABLE t_block_hints MODIFY COLUMN code Int64 SETTINGS mutations_sync = 2;
ALTER TABLE t_block_hints RENAME COLUMN month TO m SETTINGS mutations_sync = 2;

SELECT 47, count(), sum(year), sum(c), sum(s) FROM (SELECT year, count() AS c, sum(v) AS s FROM t_block_hints GROUP BY year);
SELECT 48, count(), sum(year), sum(m), sum(code), sum(c), sum(s) FROM (SELECT year, m, code, count() AS c, sum(v) AS s FROM t_block_hints GROUP BY year, m, code);
SELECT 49, count(), sum(m), sum(code), sum(c), sum(s) FROM (SELECT m, code, count() AS c, sum(v) AS s FROM t_block_hints WHERE id < 100000 GROUP BY m, code);

DROP TABLE t_block_hints;
