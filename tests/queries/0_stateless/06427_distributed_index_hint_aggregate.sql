SET enable_parallel_replicas = 0, serialize_query_plan = 0;
DROP TABLE IF EXISTS t_hint_aggregate;
CREATE TABLE t_hint_aggregate (s String, a String, a_alias String ALIAS a, `hint value` String DEFAULT a) ENGINE = MergeTree ORDER BY s;
INSERT INTO t_hint_aggregate (s, a) VALUES ('x', 'a'), ('y', '');

-- The shard need not read a, but the aggregate state must have the same name on both sides.
SELECT countIf(indexHint(a = 'a')) FROM remote('127.0.0.{1,2}', currentDatabase(), t_hint_aggregate)
SETTINGS prefer_localhost_replica = 1;
SELECT countIf(indexHint(a = 'a')) FROM remote('127.0.0.{1,2}', currentDatabase(), t_hint_aggregate)
SETTINGS prefer_localhost_replica = 0;

SELECT count() FROM remote('127.0.0.{1,2}', currentDatabase(), t_hint_aggregate) GROUP BY indexHint(`hint value` = 'a');

SELECT countIf(indexHint(a_alias = 'a')) FROM remote('127.0.0.{1,2}', currentDatabase(), t_hint_aggregate);
SELECT sum(arraySum(z -> indexHint(a = z), ['a', 'b'])) FROM remote('127.0.0.{1,2}', currentDatabase(), t_hint_aggregate);

DROP TABLE t_hint_aggregate;

-- A hint on the left side must not prune the other input, even in a self-join.
-- Keep the cutoff inside a 100-row granule. With a descending key, the mark at 99
-- can also retain the adjacent granule for a < 100. indexHint does not filter individual rows.
CREATE TABLE t_hint_left (k UInt32, a UInt32, v UInt32) ENGINE = MergeTree ORDER BY a SETTINGS index_granularity = 100;
CREATE TABLE t_hint_right AS t_hint_left;
INSERT INTO t_hint_left SELECT number, number, 1 FROM numbers(10000);
INSERT INTO t_hint_right SELECT 9999 - number, number, 1 FROM numbers(10000);

SELECT sum(x.v), sum(y.v) FROM t_hint_left AS x JOIN t_hint_right AS y ON x.k = y.k WHERE indexHint(x.a < 50);
SELECT sum(x.v), sum(y.v) FROM t_hint_left AS x JOIN t_hint_left AS y ON x.k = 9999 - y.k WHERE indexHint(x.a < 50);
SELECT sum(v) FROM t_hint_left WHERE indexHint(a < 50);
SELECT countIf(indexHint(a < 50)), sum(a) FROM t_hint_left;
SELECT countIf(endsWith(explain, 'Output: v')) FROM (EXPLAIN actions = 1 SELECT sum(v) FROM t_hint_left WHERE indexHint(a < 50));

-- An eligible side can contribute only hidden hint inputs to the filter DAG.
SELECT sum(x.v) FROM t_hint_left AS x JOIN t_hint_right AS y ON x.k = y.k WHERE indexHint(y.a < 50);
SELECT sum(y.v) FROM t_hint_left AS x JOIN t_hint_right AS y ON x.k = y.k WHERE indexHint(x.a < 50);
-- A hint must not prune the non-preserved side of an outer join.
SELECT sum(y.v) FROM t_hint_left AS x LEFT JOIN t_hint_right AS y ON x.k = y.k WHERE indexHint(y.a < 50);
SELECT sum(x.v) FROM t_hint_left AS x RIGHT JOIN t_hint_right AS y ON x.k = y.k WHERE indexHint(x.a < 50);

DROP TABLE t_hint_left;
DROP TABLE t_hint_right;

-- Exercise both the implicit min-max projection and a normal projection.
SET optimize_use_projections = 1, optimize_use_implicit_projections = 1;
CREATE TABLE t_hint_partition (p UInt8, a UInt32) ENGINE = MergeTree PARTITION BY p ORDER BY a;
INSERT INTO t_hint_partition SELECT number % 4, number FROM numbers(10000);
SELECT max(a) FROM t_hint_partition WHERE indexHint(p = 1);
DROP TABLE t_hint_partition;

CREATE TABLE t_hint_projection (k UInt32, a UInt32, v UInt32, PROJECTION pa (SELECT k, a, v ORDER BY a))
ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 100;
INSERT INTO t_hint_projection SELECT 9999 - number, number, 1 FROM numbers(10000);
SELECT sum(v) FROM t_hint_projection WHERE indexHint(a < 50);
SELECT sum(v), min(a) FROM t_hint_projection WHERE indexHint(a < 50);
DROP TABLE t_hint_projection;
