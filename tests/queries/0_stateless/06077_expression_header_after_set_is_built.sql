-- An expression step must not reuse a header computed before a set it uses was built: evaluating a header turns
-- `IN` with a constant left side into a constant once the set is ready, and index analysis builds the set of
-- `k IN (subquery)` before the pipeline is built.

DROP TABLE IF EXISTS t_header_set;
CREATE TABLE t_header_set (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 8;
INSERT INTO t_header_set SELECT number, number * 10 FROM numbers(1000);

SELECT v, toUInt64(5) IN (SELECT k FROM t_header_set WHERE k < 10) AS c FROM t_header_set WHERE k IN (SELECT k FROM t_header_set WHERE k < 10) ORDER BY v;
SELECT c, count() FROM (SELECT toUInt64(5) IN (SELECT k FROM t_header_set WHERE k < 10) AS c FROM t_header_set WHERE k IN (SELECT k FROM t_header_set WHERE k < 10)) GROUP BY c ORDER BY c;
SELECT x, count() FROM (SELECT v, toUInt64(5) IN (SELECT k FROM t_header_set WHERE k < 10) AS c FROM t_header_set WHERE k IN (SELECT k FROM t_header_set WHERE k < 10)) ARRAY JOIN [c, c + 1] AS x GROUP BY x ORDER BY x;

DROP TABLE t_header_set;
