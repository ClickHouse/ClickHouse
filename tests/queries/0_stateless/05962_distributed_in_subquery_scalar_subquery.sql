-- Tags: distributed

DROP TABLE IF EXISTS t_in_scalar_dd;
DROP TABLE IF EXISTS t_in_scalar_d;
DROP TABLE IF EXISTS t_in_scalar;
DROP TABLE IF EXISTS t_in_scalar_mdb;
DROP TABLE IF EXISTS t_in_scalar_mb;
DROP TABLE IF EXISTS t_in_scalar_ma;

CREATE TABLE t_in_scalar (id UInt64) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_in_scalar VALUES (1), (2), (5), (20);
CREATE TABLE t_in_scalar_d AS t_in_scalar ENGINE = Distributed(test_cluster_two_shards_localhost, currentDatabase(), t_in_scalar);
CREATE TABLE t_in_scalar_dd AS t_in_scalar ENGINE = Distributed(test_cluster_two_shards_localhost, currentDatabase(), t_in_scalar_d);

-- The IN set is named after its subquery, which holds a scalar subquery of type Array.
SELECT countIf(id IN (SELECT number FROM numbers(30) WHERE has((SELECT [1, 2, 20]), number))) FROM t_in_scalar_d SETTINGS prefer_localhost_replica = 1;
SELECT countIf(id IN (SELECT number FROM numbers(30) WHERE has((SELECT [1, 2, 20]), number))) FROM t_in_scalar_d SETTINGS prefer_localhost_replica = 0;
WITH (SELECT [1, 2, 20]) AS arr SELECT id NOT IN (SELECT number FROM numbers(30) WHERE has(arr, number)) AS k, count() FROM t_in_scalar_d GROUP BY k ORDER BY k;
SELECT countIf(id IN (SELECT number FROM numbers(30) WHERE number IN (SELECT number FROM numbers(30) WHERE has((SELECT [1, 2, 20]), number)))) FROM remote('127.0.0.{1,2}', currentDatabase(), t_in_scalar);

-- AggregateFunction scalar.
SELECT countIf(id IN (SELECT number FROM numbers(30) WHERE bitmapContains((SELECT groupBitmapState(toUInt32(x)) FROM (SELECT arrayJoin([1, 2, 20]) AS x)), toUInt32(number)))) FROM t_in_scalar_d;

-- Distributed over Distributed.
SELECT countIf(id IN (SELECT number FROM numbers(30) WHERE has((SELECT [1, 2, 20]), number))) FROM t_in_scalar_dd;

-- A scalar of 1 MiB or more is not folded into a constant on the shards.
SELECT countIf(id IN (SELECT number FROM numbers(30) WHERE has((SELECT groupArray(number) FROM numbers(150000)), number))) FROM t_in_scalar_d;

-- A scalar in the ON of an ASOF JOIN is not folded on the shards, a scalar elsewhere in the subquery or in a lambda or subquery inside that ON is.
SELECT countIf(id IN (SELECT t1.number FROM numbers(30) AS t1 ASOF JOIN numbers(30) AS t2 ON t1.number = t2.number AND t1.number >= t2.number + arrayElement((SELECT [0, 2]), 1))) FROM t_in_scalar_d;
SELECT countIf(id IN (SELECT t1.number FROM numbers(30) AS t1 ASOF JOIN numbers(30) AS t2 ON t1.number = t2.number AND t1.number >= t2.number WHERE has((SELECT [1, 2, 20]), t1.number))) FROM t_in_scalar_d;
SELECT countIf(id IN (SELECT t1.number FROM numbers(30) AS t1 ASOF JOIN numbers(30) AS t2 ON t1.number = t2.number AND arrayExists(x -> has((SELECT [1, 2, 20]), x), [t1.number]) AND t1.number >= t2.number)) FROM t_in_scalar_d;
SELECT countIf(id IN (SELECT t1.number FROM numbers(30) AS t1 ASOF JOIN numbers(30) AS t2 ON t1.number = t2.number AND t1.number IN (SELECT number FROM numbers(30) WHERE has((SELECT [1, 2, 20]), number)) AND t1.number >= t2.number)) FROM t_in_scalar_d;

-- Two sets that are equal once the scalar is folded.
SELECT countIf(id IN (SELECT number FROM numbers(30) WHERE has((SELECT [1, 2, 20]), number))), countIf(id IN (SELECT number FROM numbers(30) WHERE has([1, 2, 20], number))) FROM t_in_scalar_d;

-- LowCardinality scalar.
SELECT countIf(id IN (SELECT number FROM numbers(30) WHERE toString(number) = (SELECT toLowCardinality('20')))) FROM t_in_scalar_d SETTINGS prefer_localhost_replica = 1;

-- A constant longer than optimize_const_name_size, sent to the shards as a scalar.
SELECT countIf(id IN (SELECT number FROM numbers(30) WHERE notEmpty(concat(toString(number), repeat('x', 300))))) FROM t_in_scalar_d;

-- Parallel replicas.
SELECT countIf(id IN (SELECT number FROM numbers(30) WHERE has((SELECT [1, 2, 20]), number))) FROM t_in_scalar
SETTINGS enable_parallel_replicas = 1, max_parallel_replicas = 3, cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost',
    parallel_replicas_for_non_replicated_merge_tree = 1, parallel_replicas_local_plan = 0;

-- A Merge table with a local and a Distributed child.
CREATE TABLE t_in_scalar_ma (id UInt64) ENGINE = MergeTree ORDER BY id;
CREATE TABLE t_in_scalar_mb (id UInt64) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_in_scalar_ma VALUES (1);
INSERT INTO t_in_scalar_mb VALUES (10), (11);
CREATE TABLE t_in_scalar_mdb AS t_in_scalar_mb ENGINE = Distributed(test_shard_localhost, currentDatabase(), t_in_scalar_mb);
SELECT id, id IN (SELECT number FROM numbers(2) WHERE notEmpty(concat(toString(number), repeat('x', 300)))) FROM merge(currentDatabase(), '^t_in_scalar_m(a|db)$') ORDER BY ALL;
SELECT id, id IN (SELECT number FROM numbers(2)) FROM merge(currentDatabase(), '^t_in_scalar_m(a|db)$') ORDER BY ALL SETTINGS optimize_const_name_size = 0;

DROP TABLE t_in_scalar_dd;
DROP TABLE t_in_scalar_d;
DROP TABLE t_in_scalar;
DROP TABLE t_in_scalar_mdb;
DROP TABLE t_in_scalar_mb;
DROP TABLE t_in_scalar_ma;
