-- The bounds of the `GROUP BY` keys taken from the statistics of the data parts (see `use_statistics_for_block_hints`)
-- must not change the results of the aggregation. Every query prints one line: the number of groups and the sums over
-- the groups. The reference is made without the hints.
-- The granularity is set because the test has many queries, and tiny granules make each of them slow in the debug build.

SET max_block_size = 8192;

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
ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 8192;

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
