-- Random settings limits: force_primary_key_reverse_order=(0, 0)
DROP TABLE IF EXISTS t_literal_nested_lc;

CREATE TABLE t_literal_nested_lc (k Array(LowCardinality(String)), v UInt64)
ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 64;
INSERT INTO t_literal_nested_lc SELECT ['a'], number FROM numbers(100000);
INSERT INTO t_literal_nested_lc SELECT ['b'], number FROM numbers(100);

SET enable_parallel_replicas = 1, parallel_replicas_plan_based = 1, max_parallel_replicas = 3,
    cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost',
    parallel_replicas_for_non_replicated_merge_tree = 1, parallel_replicas_local_plan = 1,
    parallel_replicas_min_number_of_rows_per_replica = 0, automatic_parallel_replicas_mode = 0,
    optimize_read_in_order = 1, force_primary_key_reverse_order = 0;

-- The local and remote plans must agree on the read direction even though serialization
-- strips LowCardinality from the array elements of the literal set.
SELECT k, v FROM t_literal_nested_lc
WHERE k IN (CAST(['a'], 'Array(LowCardinality(String))'))
ORDER BY k DESC FORMAT Null;

-- A singleton subquery shipped as values must give the same read direction on every replica.
CREATE TABLE f_nested_lc (k Array(LowCardinality(String))) ENGINE = Memory AS SELECT ['a'];
CREATE TABLE f_plain (k Array(String)) ENGINE = Memory AS SELECT ['a'];
SELECT k, v FROM t_literal_nested_lc WHERE k IN (SELECT k FROM f_plain) ORDER BY k DESC FORMAT Null;
SELECT k, v FROM t_literal_nested_lc WHERE k GLOBAL IN (SELECT k FROM f_plain) ORDER BY k DESC FORMAT Null;
SELECT k, v FROM t_literal_nested_lc WHERE k IN (SELECT k FROM f_nested_lc) ORDER BY k DESC FORMAT Null;
SELECT k, v FROM t_literal_nested_lc WHERE k GLOBAL IN (SELECT k FROM f_nested_lc) ORDER BY k DESC FORMAT Null;

-- The nested `LowCardinality` can also be on the set side only.
CREATE TABLE t_plain (k Array(String), v UInt64) ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 64;
INSERT INTO t_plain SELECT k, v FROM t_literal_nested_lc SETTINGS enable_parallel_replicas = 0;
SELECT v, k FROM t_plain WHERE k IN (SELECT k FROM f_nested_lc) ORDER BY k DESC NULLS LAST FORMAT Null;
SELECT v, k FROM t_plain WHERE k GLOBAL IN (SELECT k FROM f_nested_lc) ORDER BY k DESC FORMAT Null;
DROP TABLE t_plain;
DROP TABLE f_nested_lc;
DROP TABLE f_plain;

-- The column is still fixed by the set, so a single server keeps reading in order of the key.
DROP TABLE IF EXISTS t_literal_nested_lc_two;
CREATE TABLE t_literal_nested_lc_two (k Array(LowCardinality(String)), v UInt64)
ENGINE = MergeTree ORDER BY (k, v) SETTINGS index_granularity = 64;
INSERT INTO t_literal_nested_lc_two SELECT [toString(number % 3)], number FROM numbers(30000);

SELECT trimBoth(explain) FROM (EXPLAIN actions = 1
    SELECT v FROM t_literal_nested_lc_two WHERE k IN (CAST(['1'], 'Array(LowCardinality(String))')) ORDER BY v
    SETTINGS enable_parallel_replicas = 0)
WHERE explain LIKE '%Read type%';

DROP TABLE t_literal_nested_lc_two;
DROP TABLE t_literal_nested_lc;

-- Without primary key analysis the tuple set has no explicit elements yet.
CREATE TABLE t_float (k Array(Float64), v UInt64) ENGINE = MergeTree ORDER BY (k, v);
INSERT INTO t_float SELECT [1.5], number FROM numbers(30000);
SELECT trimBoth(explain) FROM (EXPLAIN actions = 1
    SELECT v FROM t_float WHERE k IN ([1.5]) ORDER BY v
    SETTINGS enable_parallel_replicas = 0, use_primary_key = 0)
WHERE explain LIKE '%Read type%';
DROP TABLE t_float;

-- A shipped singleton matches both signs of zero, so it cannot fix the sign-sensitive second sort key.
SET enable_parallel_replicas = 0, make_distributed_plan = 1, distributed_plan_execute_locally = 1,
    distributed_plan_fallback_to_local_execution = 0, distributed_plan_read_in_order = 1,
    distributed_plan_default_reader_bucket_count = 1, rewrite_in_to_join = 0, distributed_plan_max_rows_to_broadcast = 0;

DROP TABLE IF EXISTS zero_nested;
CREATE TABLE zero_nested (k Array(Tuple(Float64, LowCardinality(String))))
ENGINE = MergeTree ORDER BY (k, 1 / k[1].1);
INSERT INTO zero_nested VALUES ([(0., 'a')]), ([(-0., 'a')]);

SELECT 1 / k[1].1 FROM zero_nested
WHERE k IN (SELECT CAST([(0., 'a')], 'Array(Tuple(Float64, LowCardinality(String)))'))
ORDER BY 1 / k[1].1 DESC LIMIT 1 SETTINGS optimize_read_in_order = 1;

SELECT 1 / k[1].1 FROM zero_nested
WHERE k IN (SELECT CAST([(0., 'a')], 'Array(Tuple(Float64, LowCardinality(String)))'))
ORDER BY 1 / k[1].1 DESC LIMIT 1 SETTINGS optimize_read_in_order = 0;

DROP TABLE zero_nested;
