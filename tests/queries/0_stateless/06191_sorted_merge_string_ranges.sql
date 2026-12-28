-- Sorted merges and `FINAL` insert `String` columns in ranges of rows: empty strings, strings longer than 16 bytes,
-- single rows and long runs from the same part.

DROP TABLE IF EXISTS t_sorted_merge_string_ranges;
CREATE TABLE t_sorted_merge_string_ranges (k UInt64, s String, t String)
ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 64;
SYSTEM STOP MERGES t_sorted_merge_string_ranges;

INSERT INTO t_sorted_merge_string_ranges SELECT number * 3, '', repeat('a', number % 40) FROM numbers(2000);
INSERT INTO t_sorted_merge_string_ranges SELECT number * 3 + 1, toString(number), if(number % 5 = 0, '', repeat('b', 17 + number % 3)) FROM numbers(2000);
INSERT INTO t_sorted_merge_string_ranges SELECT intDiv(number, 100) * 300 + 2 + number % 100, repeat('c', number % 33), '' FROM numbers(2000);

SELECT count(), sum(cityHash64(k, s, t)), sum(length(s)), sum(length(t))
FROM (SELECT k, s, t FROM t_sorted_merge_string_ranges ORDER BY k LIMIT 100000 SETTINGS optimize_read_in_order = 1, max_block_size = 37, max_threads = 4);
SELECT count(), sum(cityHash64(k, s, t)), sum(length(s)), sum(length(t))
FROM (SELECT k, s, t FROM t_sorted_merge_string_ranges ORDER BY k LIMIT 100000 SETTINGS optimize_read_in_order = 0, max_block_size = 65505, max_threads = 1);

DROP TABLE t_sorted_merge_string_ranges;

DROP TABLE IF EXISTS t_replacing_string_ranges;
CREATE TABLE t_replacing_string_ranges (a String, b String, v UInt64, s String)
ENGINE = ReplacingMergeTree(v) ORDER BY (a, b) SETTINGS index_granularity = 64;
SYSTEM STOP MERGES t_replacing_string_ranges;

INSERT INTO t_replacing_string_ranges SELECT toString(number % 50), toString(intDiv(number, 50)), 1, '' FROM numbers(3000);
INSERT INTO t_replacing_string_ranges SELECT toString(number % 50), toString(intDiv(number, 50)), 2, repeat('x', number % 25) FROM numbers(3000) WHERE number % 3 = 0;
INSERT INTO t_replacing_string_ranges SELECT toString(number % 50), toString(intDiv(number, 50)), 3, concat(repeat('y', 20), toString(number)) FROM numbers(3000) WHERE number % 7 = 0;

SELECT count(), sum(cityHash64(a, b, v, s)) FROM t_replacing_string_ranges FINAL SETTINGS enable_vertical_final = 0, max_block_size = 41, max_threads = 1;
SELECT count(), sum(cityHash64(a, b, max_v, last_s)) FROM (SELECT a, b, max(v) AS max_v, argMax(s, v) AS last_s FROM t_replacing_string_ranges GROUP BY a, b);

DROP TABLE t_replacing_string_ranges;

-- A column of more than 192 bytes per row (`w`) is inserted as each row is merged, the other columns are deferred.
DROP TABLE IF EXISTS t_sorted_merge_long_values;
CREATE TABLE t_sorted_merge_long_values (k UInt64, s String, w String, f FixedString(4), n Nullable(UInt32))
ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 64;
SYSTEM STOP MERGES t_sorted_merge_long_values;

INSERT INTO t_sorted_merge_long_values SELECT number * 3 AS k, toString(k), concat(repeat('w', 200 + number % 60), toString(k)), toFixedString(toString(k % 1000), 4), if(k % 5 = 0, NULL, k) FROM numbers(2000);
INSERT INTO t_sorted_merge_long_values SELECT number * 3 + 1 AS k, toString(k), concat(repeat('w', 200 + number % 60), toString(k)), toFixedString(toString(k % 1000), 4), if(k % 5 = 0, NULL, k) FROM numbers(2000);
INSERT INTO t_sorted_merge_long_values SELECT number * 3 + 2 AS k, toString(k), concat(repeat('w', 200 + number % 60), toString(k)), toFixedString(toString(k % 1000), 4), if(k % 5 = 0, NULL, k) FROM numbers(2000);

SELECT count(), sum(cityHash64(tuple(k, s, w, f, n)))
FROM (SELECT k, s, w, f, n FROM t_sorted_merge_long_values ORDER BY k LIMIT 100000 SETTINGS optimize_read_in_order = 1, read_in_order_use_virtual_row = 0, max_threads = 4, max_block_size = 37);
SELECT count(), countIf(s != toString(k) OR w != concat(repeat('w', 200 + intDiv(k, 3) % 60), toString(k)))
FROM (SELECT k, s, w, f, n FROM t_sorted_merge_long_values ORDER BY k LIMIT 100000 SETTINGS optimize_read_in_order = 1, read_in_order_use_virtual_row = 0, max_threads = 4, max_block_size = 37);
-- Only long columns: nothing is deferred.
SELECT count(), sum(cityHash64(w))
FROM (SELECT w FROM t_sorted_merge_long_values ORDER BY w LIMIT 100000 SETTINGS optimize_read_in_order = 0, max_threads = 4, max_block_size = 37);

DROP TABLE t_sorted_merge_long_values;

DROP TABLE IF EXISTS t_replacing_long_values;
CREATE TABLE t_replacing_long_values (a String, b String, v UInt64, w String)
ENGINE = ReplacingMergeTree(v) ORDER BY (a, b) SETTINGS index_granularity = 64;
SYSTEM STOP MERGES t_replacing_long_values;

INSERT INTO t_replacing_long_values SELECT toString(number % 50), toString(intDiv(number, 50)), 1, concat(repeat('p', 200 + number % 30), toString(number)) FROM numbers(3000);
INSERT INTO t_replacing_long_values SELECT toString(number % 50), toString(intDiv(number, 50)), 2, concat(repeat('q', 220 + number % 25), toString(number)) FROM numbers(3000) WHERE number % 3 = 0;
INSERT INTO t_replacing_long_values SELECT toString(number % 50), toString(intDiv(number, 50)), 3, concat(repeat('r', 250 + number % 40), toString(number)) FROM numbers(3000) WHERE number % 7 = 0;

SELECT count(), sum(cityHash64(a, b, v, w)) FROM t_replacing_long_values FINAL SETTINGS enable_vertical_final = 0, max_block_size = 41, max_threads = 1;
SELECT count(), sum(cityHash64(a, b, max_v, last_w)) FROM (SELECT a, b, max(v) AS max_v, argMax(w, v) AS last_w FROM t_replacing_long_values GROUP BY a, b);

DROP TABLE t_replacing_long_values;
