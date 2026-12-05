-- Tags: shard

-- `formatRow` writes the names of its arguments. Every read below at `serialize_query_plan = 1` is followed by
-- the same read at 0, so each value is an oracle rather than a snapshot: the two must agree.

DROP TABLE IF EXISTS t_06017;
DROP TABLE IF EXISTS d_06017;
DROP TABLE IF EXISTS t2_06017;
DROP TABLE IF EXISTS d2_06017;
DROP TABLE IF EXISTS r_06017;

CREATE TABLE t_06017 (k UInt32, n UInt8) ENGINE = MergeTree ORDER BY k;
INSERT INTO t_06017 VALUES (1, 1);
CREATE TABLE d_06017 (k UInt32, n UInt8) ENGINE = Distributed(test_shard_localhost, currentDatabase(), t_06017);

CREATE TABLE t2_06017 (k UInt32, n UInt8) ENGINE = MergeTree ORDER BY k;
INSERT INTO t2_06017 VALUES (1, 1), (2, 2);
CREATE TABLE d2_06017 (k UInt32, n UInt8) ENGINE = Distributed(test_shard_localhost, currentDatabase(), t2_06017);
CREATE TABLE r_06017 (k UInt32, s String) ENGINE = MergeTree ORDER BY k;
INSERT INTO r_06017 VALUES (1, 'n=1'), (2, 'n=3');

-- { echo }
SELECT k, formatRowNoNewline('TSKV', n) FROM d_06017 SETTINGS serialize_query_plan = 1, prefer_localhost_replica = 0;
SELECT k, formatRowNoNewline('TSKV', n) FROM d_06017 SETTINGS serialize_query_plan = 0, prefer_localhost_replica = 0;

SELECT formatRowNoNewline('JSONEachRow', k, n + 1, 'c') FROM d_06017 SETTINGS serialize_query_plan = 1, prefer_localhost_replica = 0;
SELECT formatRowNoNewline('JSONEachRow', k, n + 1, 'c') FROM d_06017 SETTINGS serialize_query_plan = 0, prefer_localhost_replica = 0;

SELECT formatRow('CSVWithNames', k, n) FROM d_06017 SETTINGS serialize_query_plan = 1, prefer_localhost_replica = 0;
SELECT formatRow('CSVWithNames', k, n) FROM d_06017 SETTINGS serialize_query_plan = 0, prefer_localhost_replica = 0;

SELECT arrayMap(x -> formatRowNoNewline('TSKV', x, n), [2]) FROM d_06017 SETTINGS serialize_query_plan = 1, prefer_localhost_replica = 0;
SELECT arrayMap(x -> formatRowNoNewline('TSKV', x, n), [2]) FROM d_06017 SETTINGS serialize_query_plan = 0, prefer_localhost_replica = 0;

SELECT k FROM d_06017 WHERE formatRowNoNewline('TSKV', n) = 'n=1' SETTINGS serialize_query_plan = 1, prefer_localhost_replica = 0, use_query_condition_cache = 1;
SELECT k FROM d_06017 WHERE formatRowNoNewline('TSKV', n) = 'n=1' SETTINGS serialize_query_plan = 0, prefer_localhost_replica = 0, use_query_condition_cache = 1;

-- The filter of the shipped plan must not be cached under the key of this one.
SELECT k FROM t_06017 WHERE formatRowNoNewline('TSKV', n) = 'n=1' SETTINGS use_query_condition_cache = 1;

-- A JOIN refers to the nodes of its shipped DAG by id.
SELECT a.k, b.s FROM d2_06017 AS a JOIN r_06017 AS b ON a.k = b.k AND formatRowNoNewline('TSKV', a.n) = b.s ORDER BY a.k SETTINGS serialize_query_plan = 1, prefer_localhost_replica = 0;
SELECT a.k, b.s FROM d2_06017 AS a JOIN r_06017 AS b ON a.k = b.k AND formatRowNoNewline('TSKV', a.n) = b.s ORDER BY a.k SETTINGS serialize_query_plan = 0, prefer_localhost_replica = 0;

SELECT a.k, b.s FROM d2_06017 AS a JOIN r_06017 AS b ON a.k = b.k AND formatRowNoNewline('TSKV', a.n, b.s) != '' ORDER BY a.k SETTINGS serialize_query_plan = 1, prefer_localhost_replica = 0;
SELECT a.k, b.s FROM d2_06017 AS a JOIN r_06017 AS b ON a.k = b.k AND formatRowNoNewline('TSKV', a.n, b.s) != '' ORDER BY a.k SETTINGS serialize_query_plan = 0, prefer_localhost_replica = 0;

SELECT a.k, formatRowNoNewline('TSKV', a.n, b.s) FROM d2_06017 AS a JOIN r_06017 AS b ON a.k = b.k ORDER BY a.k SETTINGS serialize_query_plan = 1, prefer_localhost_replica = 0;
SELECT a.k, formatRowNoNewline('TSKV', a.n, b.s) FROM d2_06017 AS a JOIN r_06017 AS b ON a.k = b.k ORDER BY a.k SETTINGS serialize_query_plan = 0, prefer_localhost_replica = 0;

SELECT a.k FROM d2_06017 AS a JOIN r_06017 AS b ON a.k = b.k AND formatRowNoNewline('TSKV', a.n) = b.s AND formatRowNoNewline('TSKV', a.n, b.s) = 'n=1\ts=n=1' ORDER BY a.k SETTINGS serialize_query_plan = 1, prefer_localhost_replica = 0;
SELECT a.k FROM d2_06017 AS a JOIN r_06017 AS b ON a.k = b.k AND formatRowNoNewline('TSKV', a.n) = b.s AND formatRowNoNewline('TSKV', a.n, b.s) = 'n=1\ts=n=1' ORDER BY a.k SETTINGS serialize_query_plan = 0, prefer_localhost_replica = 0;

-- The captured names and format settings of formatRow are part of the key of its condition.
SELECT k FROM t_06017 WHERE formatRowNoNewline('TSKV', n AS a, k AS bc) = 'ab=1\tc=1' SETTINGS use_query_condition_cache = 1;
SELECT k FROM t_06017 WHERE formatRowNoNewline('TSKV', n AS ab, k AS c) = 'ab=1\tc=1' SETTINGS use_query_condition_cache = 1;
SELECT k FROM t_06017 WHERE formatRowNoNewline('CSV', k, n) LIKE '1;1' SETTINGS use_query_condition_cache = 1;
SELECT k FROM t_06017 WHERE formatRowNoNewline('CSV', k, n) LIKE '1;1' SETTINGS use_query_condition_cache = 1, format_csv_delimiter = ';';
-- { echoOff }

DROP TABLE d_06017;
DROP TABLE t_06017;
DROP TABLE d2_06017;
DROP TABLE t2_06017;
DROP TABLE r_06017;
