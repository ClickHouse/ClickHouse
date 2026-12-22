DROP TABLE IF EXISTS t_replacing_string_keys;
CREATE TABLE t_replacing_string_keys (a String, b String, v UInt64) ENGINE = ReplacingMergeTree(v) ORDER BY (a, b);
SYSTEM STOP MERGES t_replacing_string_keys;
INSERT INTO t_replacing_string_keys SELECT ['', 'a', 'ab', 'abc', repeat('x', 15), repeat('x', 16), repeat('x', 17), repeat('x', 40), concat(repeat('x', 39), 'y')][number % 9 + 1], toString(number % 3), number FROM numbers(90);
INSERT INTO t_replacing_string_keys SELECT ['', 'a', 'ab', 'abc', repeat('x', 15), repeat('x', 16), repeat('x', 17), repeat('x', 40), concat(repeat('x', 39), 'y')][number % 9 + 1], toString(number % 3), number + 1000 FROM numbers(45);
SELECT a, b, v FROM t_replacing_string_keys FINAL ORDER BY a, b SETTINGS enable_vertical_final = 0, max_threads = 1;
SELECT count() FROM t_replacing_string_keys FINAL SETTINGS enable_vertical_final = 0;
DROP TABLE t_replacing_string_keys;

DROP TABLE IF EXISTS t_replacing_nullable_string_keys;
CREATE TABLE t_replacing_nullable_string_keys (a Nullable(String), v UInt64) ENGINE = ReplacingMergeTree(v) ORDER BY a SETTINGS allow_nullable_key = 1;
SYSTEM STOP MERGES t_replacing_nullable_string_keys;
INSERT INTO t_replacing_nullable_string_keys SELECT [NULL, '', 'a', repeat('z', 20)][number % 4 + 1], number FROM numbers(20);
INSERT INTO t_replacing_nullable_string_keys SELECT [NULL, '', 'a', repeat('z', 20)][number % 4 + 1], number + 100 FROM numbers(6);
SELECT a, v FROM t_replacing_nullable_string_keys FINAL ORDER BY a NULLS FIRST SETTINGS enable_vertical_final = 0;
DROP TABLE t_replacing_nullable_string_keys;

DROP TABLE IF EXISTS t_collapsing_string_keys;
CREATE TABLE t_collapsing_string_keys (a String, n UInt64, s Int8) ENGINE = CollapsingMergeTree(s) ORDER BY (a, n);
SYSTEM STOP MERGES t_collapsing_string_keys;
INSERT INTO t_collapsing_string_keys SELECT repeat('k', number), number % 2, 1 FROM numbers(20);
INSERT INTO t_collapsing_string_keys SELECT repeat('k', number), number % 2, -1 FROM numbers(10);
SELECT a, n, sum(s) FROM t_collapsing_string_keys FINAL GROUP BY a, n ORDER BY a, n;
DROP TABLE t_collapsing_string_keys;
