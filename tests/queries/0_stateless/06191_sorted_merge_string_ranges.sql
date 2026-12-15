-- Sorted merges and `FINAL` insert `String` columns in ranges of rows: empty strings, strings longer than 16 bytes,
-- single rows and long runs from the same part.

DROP TABLE IF EXISTS t_sorted_merge_string_ranges;
CREATE TABLE t_sorted_merge_string_ranges (k UInt64, s String, t String)
ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 64;
SYSTEM STOP MERGES t_sorted_merge_string_ranges;

INSERT INTO t_sorted_merge_string_ranges SELECT number * 3, '', repeat('a', number % 40) FROM numbers(2000);
INSERT INTO t_sorted_merge_string_ranges SELECT number * 3 + 1, toString(number), if(number % 5 = 0, '', repeat('b', 17 + number % 3)) FROM numbers(2000);
INSERT INTO t_sorted_merge_string_ranges SELECT intDiv(number, 100) * 300 + 2 + number % 100, repeat('c', number % 33), '' FROM numbers(2000);

SELECT count(), sum(cityHash64(k, s, t)), groupArray(10)(length(s)), groupArray(10)(length(t))
FROM (SELECT k, s, t FROM t_sorted_merge_string_ranges ORDER BY k SETTINGS optimize_read_in_order = 1, max_block_size = 37, max_threads = 4);
SELECT count(), sum(cityHash64(k, s, t)), groupArray(10)(length(s)), groupArray(10)(length(t))
FROM (SELECT k, s, t FROM t_sorted_merge_string_ranges ORDER BY k SETTINGS optimize_read_in_order = 0, max_block_size = 65505, max_threads = 1);
SELECT cityHash64(groupArray((k, s, t))) = (SELECT cityHash64(groupArray((k, s, t))) FROM (SELECT k, s, t FROM t_sorted_merge_string_ranges ORDER BY k SETTINGS optimize_read_in_order = 0))
FROM (SELECT k, s, t FROM t_sorted_merge_string_ranges ORDER BY k SETTINGS optimize_read_in_order = 1, max_block_size = 37, max_threads = 4);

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
