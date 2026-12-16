-- The Hash output format with output_format_hash_ignore_order = 1 gives a hash that does not depend on the order of rows.

SET output_format_hash_ignore_order = 1;

-- Each group prints its hashes; the reference shows which ones are equal.

SELECT 'same rows: ascending, descending, shuffled, in blocks of 7 (all equal)';
SELECT number, toString(number) AS s, nullIf(number % 3, 0) AS n FROM numbers(1000) ORDER BY number ASC FORMAT Hash;
SELECT number, toString(number) AS s, nullIf(number % 3, 0) AS n FROM numbers(1000) ORDER BY number DESC FORMAT Hash;
SELECT number, toString(number) AS s, nullIf(number % 3, 0) AS n FROM numbers(1000) ORDER BY cityHash64(number) FORMAT Hash;
SELECT number, toString(number) AS s, nullIf(number % 3, 0) AS n FROM numbers(1000) ORDER BY number DESC FORMAT Hash SETTINGS max_block_size = 7;

SELECT 'a row more, or a row twice: different';
SELECT number, toString(number) AS s, nullIf(number % 3, 0) AS n FROM numbers(1001) FORMAT Hash;
SELECT number, toString(number) AS s, nullIf(number % 3, 0) AS n FROM (SELECT number FROM numbers(1000) UNION ALL SELECT 0) FORMAT Hash;

SELECT 'a row twice does not cancel out: different from empty';
SELECT 1 FROM numbers(2) FORMAT Hash;
SELECT 1 WHERE 0 FORMAT Hash;

SELECT 'values split across columns differently: different';
SELECT 'a' AS x, 'bc' AS y FORMAT Hash;
SELECT 'ab' AS x, 'c' AS y FORMAT Hash;

SELECT 'parallel reading in any order: equal across runs';
DROP TABLE IF EXISTS t_hash_ignore_order;
CREATE TABLE t_hash_ignore_order (k UInt64, s String) ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 128;
INSERT INTO t_hash_ignore_order SELECT number, toString(number) FROM numbers(100000);
SELECT k, s FROM t_hash_ignore_order WHERE k % 7 = 3 FORMAT Hash SETTINGS max_threads = 8, max_block_size = 100;
SELECT k, s FROM t_hash_ignore_order WHERE k % 7 = 3 ORDER BY k DESC FORMAT Hash;
DROP TABLE t_hash_ignore_order;

SELECT 'default stays order-dependent';
SELECT number FROM numbers(3) ORDER BY number ASC FORMAT Hash SETTINGS output_format_hash_ignore_order = 0;
SELECT number FROM numbers(3) ORDER BY number DESC FORMAT Hash SETTINGS output_format_hash_ignore_order = 0;
