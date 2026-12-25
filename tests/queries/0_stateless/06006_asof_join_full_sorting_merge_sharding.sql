-- An `ASOF` merge join is sharded by primary-key ranges of its equality keys only, never by the trailing `ASOF` key.
-- The closest match of a row is among the rows with the same equality keys, so every result must equal the one of `hash`.

DROP TABLE IF EXISTS asof_shard_l;
DROP TABLE IF EXISTS asof_shard_r;
DROP TABLE IF EXISTS asof_shard_lu;
DROP TABLE IF EXISTS asof_shard_ru;
DROP TABLE IF EXISTS asof_shard_c;
DROP TABLE IF EXISTS asof_shard_l1;
DROP TABLE IF EXISTS asof_shard_r1;

CREATE TABLE asof_shard_l (k UInt64, t UInt64) ENGINE = MergeTree ORDER BY (k, t) SETTINGS index_granularity = 128;
CREATE TABLE asof_shard_r (k UInt64, t UInt64, v UInt64) ENGINE = MergeTree ORDER BY (k, t) SETTINGS index_granularity = 128;
CREATE TABLE asof_shard_lu (k UInt64, t UInt64) ENGINE = MergeTree ORDER BY tuple();
CREATE TABLE asof_shard_ru (k UInt64, t UInt64, v UInt64) ENGINE = MergeTree ORDER BY tuple();
CREATE TABLE asof_shard_c (k UInt64, w UInt64) ENGINE = MergeTree ORDER BY k;

-- 10 keys with 2000 distinct `t` each on the right, so `ASOF` has no ties, and a key spans many granules, so a
-- border of primary-key ranges by `(k, t)` would fall inside a key. The left has one more key without right rows
-- and `t` values below, between, equal to and above the right ones.
INSERT INTO asof_shard_r SELECT intDiv(number, 2000), (number % 2000) * 3, number FROM numbers(0, 10000);
INSERT INTO asof_shard_r SELECT intDiv(number, 2000), (number % 2000) * 3, number FROM numbers(10000, 10000);
INSERT INTO asof_shard_l SELECT number % 11, (number * 7) % 6500 FROM numbers(0, 15000);
INSERT INTO asof_shard_l SELECT number % 11, (number * 7) % 6500 FROM numbers(15000, 15000);
INSERT INTO asof_shard_ru SELECT * FROM asof_shard_r;
INSERT INTO asof_shard_lu SELECT * FROM asof_shard_l;
INSERT INTO asof_shard_c SELECT number, number * 13 FROM numbers(11);

-- Plan checks. Under the parallel replicas CI profile the reads go through the coordinator, and the
-- primary-key-range sharding does not apply.
SELECT 'pk sharding', groupArray(extract(explain, 'Sharding:.*'))
FROM (EXPLAIN actions = 1 SELECT count() FROM asof_shard_l AS l ASOF JOIN asof_shard_r AS r ON l.k = r.k AND l.t >= r.t
    SETTINGS join_algorithm = 'full_sorting_merge', max_threads = 4, query_plan_join_shard_by_pk_ranges = 1, optimize_read_in_order = 1, optimize_sorting_by_input_stream_properties = 1, enable_parallel_replicas = 0)
WHERE explain ILIKE '%Sharding:%';

SELECT 'pk sharding left', groupArray(extract(explain, 'Sharding:.*'))
FROM (EXPLAIN actions = 1 SELECT count() FROM asof_shard_l AS l ASOF LEFT JOIN asof_shard_r AS r ON l.k = r.k AND l.t >= r.t
    SETTINGS join_algorithm = 'full_sorting_merge', max_threads = 4, query_plan_join_shard_by_pk_ranges = 1, optimize_read_in_order = 1, optimize_sorting_by_input_stream_properties = 1, enable_parallel_replicas = 0)
WHERE explain ILIKE '%Sharding:%';

SELECT 'pk shards', countIf(explain ILIKE '%MergeJoinTransform ×%')
FROM (EXPLAIN PIPELINE SELECT count() FROM asof_shard_l AS l ASOF JOIN asof_shard_r AS r ON l.k = r.k AND l.t >= r.t
    SETTINGS join_algorithm = 'full_sorting_merge', max_threads = 4, query_plan_join_shard_by_pk_ranges = 1, optimize_read_in_order = 1, optimize_sorting_by_input_stream_properties = 1, enable_parallel_replicas = 0);

SELECT 'pk chain sharding', groupArray(extract(explain, 'Sharding:.*'))
FROM (EXPLAIN actions = 1 SELECT count() FROM asof_shard_l AS l ASOF LEFT JOIN asof_shard_r AS r ON l.k = r.k AND l.t >= r.t INNER JOIN asof_shard_c AS c ON l.k = c.k
    SETTINGS join_algorithm = 'full_sorting_merge', max_threads = 4, query_plan_join_shard_by_pk_ranges = 1, optimize_read_in_order = 1, optimize_sorting_by_input_stream_properties = 1, enable_parallel_replicas = 0)
WHERE explain ILIKE '%Sharding:%';

-- An `ASOF` join above a join split by more keys is not sharded, so it does not cut that split to `k`.
SELECT 'pk asof above longer split', groupArray(extract(explain, 'Sharding:.*'))
FROM (EXPLAIN actions = 1 SELECT count() FROM asof_shard_l AS l INNER JOIN asof_shard_r AS r2 ON l.k = r2.k AND l.t = r2.t ASOF LEFT JOIN asof_shard_r AS r ON l.k = r.k AND l.t >= r.t
    SETTINGS join_algorithm = 'full_sorting_merge', max_threads = 4, query_plan_join_shard_by_pk_ranges = 1, optimize_read_in_order = 1, optimize_sorting_by_input_stream_properties = 1, enable_parallel_replicas = 0)
WHERE explain ILIKE '%Sharding:%';

-- `parallel_full_sorting_merge` does not shard an `ASOF` join by hash: all rows of one key value would be sorted in one shard.
SELECT 'no hash sharding', countIf(explain ILIKE '%Sharding:%')
FROM (EXPLAIN actions = 1 SELECT count() FROM asof_shard_lu AS l ASOF JOIN asof_shard_ru AS r ON l.k = r.k AND l.t >= r.t
    SETTINGS join_algorithm = 'parallel_full_sorting_merge', max_threads = 4, enable_parallel_replicas = 0);

-- Without an equality key there is nothing to split by.
SELECT 'pk no equality key sharding', countIf(explain ILIKE '%Sharding:%')
FROM (EXPLAIN actions = 1 SELECT count() FROM asof_shard_l AS l ASOF JOIN asof_shard_r AS r ON l.t >= r.t
    SETTINGS join_algorithm = 'full_sorting_merge', max_threads = 4, query_plan_join_shard_by_pk_ranges = 1, optimize_read_in_order = 1, optimize_sorting_by_input_stream_properties = 1, enable_parallel_replicas = 0);

-- Results, primary-key ranges.
SELECT 'pk inner >=',
    (SELECT (count(), sum(cityHash64(l.k, l.t, r.t))) FROM asof_shard_l AS l ASOF JOIN asof_shard_r AS r ON l.k = r.k AND l.t >= r.t
        SETTINGS join_algorithm = 'full_sorting_merge', max_threads = 4, query_plan_join_shard_by_pk_ranges = 1, optimize_read_in_order = 1, optimize_sorting_by_input_stream_properties = 1)
  = (SELECT (count(), sum(cityHash64(l.k, l.t, r.t))) FROM asof_shard_l AS l ASOF JOIN asof_shard_r AS r ON l.k = r.k AND l.t >= r.t SETTINGS join_algorithm = 'hash');
SELECT 'pk inner >',
    (SELECT (count(), sum(cityHash64(l.k, l.t, r.t))) FROM asof_shard_l AS l ASOF JOIN asof_shard_r AS r ON l.k = r.k AND l.t > r.t
        SETTINGS join_algorithm = 'full_sorting_merge', max_threads = 4, query_plan_join_shard_by_pk_ranges = 1, optimize_read_in_order = 1, optimize_sorting_by_input_stream_properties = 1)
  = (SELECT (count(), sum(cityHash64(l.k, l.t, r.t))) FROM asof_shard_l AS l ASOF JOIN asof_shard_r AS r ON l.k = r.k AND l.t > r.t SETTINGS join_algorithm = 'hash');
SELECT 'pk inner <=',
    (SELECT (count(), sum(cityHash64(l.k, l.t, r.t))) FROM asof_shard_l AS l ASOF JOIN asof_shard_r AS r ON l.k = r.k AND l.t <= r.t
        SETTINGS join_algorithm = 'full_sorting_merge', max_threads = 4, query_plan_join_shard_by_pk_ranges = 1, optimize_read_in_order = 1, optimize_sorting_by_input_stream_properties = 1)
  = (SELECT (count(), sum(cityHash64(l.k, l.t, r.t))) FROM asof_shard_l AS l ASOF JOIN asof_shard_r AS r ON l.k = r.k AND l.t <= r.t SETTINGS join_algorithm = 'hash');
SELECT 'pk inner <',
    (SELECT (count(), sum(cityHash64(l.k, l.t, r.t))) FROM asof_shard_l AS l ASOF JOIN asof_shard_r AS r ON l.k = r.k AND l.t < r.t
        SETTINGS join_algorithm = 'full_sorting_merge', max_threads = 4, query_plan_join_shard_by_pk_ranges = 1, optimize_read_in_order = 1, optimize_sorting_by_input_stream_properties = 1)
  = (SELECT (count(), sum(cityHash64(l.k, l.t, r.t))) FROM asof_shard_l AS l ASOF JOIN asof_shard_r AS r ON l.k = r.k AND l.t < r.t SETTINGS join_algorithm = 'hash');
SELECT 'pk left >=',
    (SELECT (count(), sum(cityHash64(l.k, l.t, r.t))) FROM asof_shard_l AS l ASOF LEFT JOIN asof_shard_r AS r ON l.k = r.k AND l.t >= r.t
        SETTINGS join_algorithm = 'full_sorting_merge', max_threads = 4, query_plan_join_shard_by_pk_ranges = 1, optimize_read_in_order = 1, optimize_sorting_by_input_stream_properties = 1)
  = (SELECT (count(), sum(cityHash64(l.k, l.t, r.t))) FROM asof_shard_l AS l ASOF LEFT JOIN asof_shard_r AS r ON l.k = r.k AND l.t >= r.t SETTINGS join_algorithm = 'hash');
SELECT 'pk left >',
    (SELECT (count(), sum(cityHash64(l.k, l.t, r.t))) FROM asof_shard_l AS l ASOF LEFT JOIN asof_shard_r AS r ON l.k = r.k AND l.t > r.t
        SETTINGS join_algorithm = 'full_sorting_merge', max_threads = 4, query_plan_join_shard_by_pk_ranges = 1, optimize_read_in_order = 1, optimize_sorting_by_input_stream_properties = 1)
  = (SELECT (count(), sum(cityHash64(l.k, l.t, r.t))) FROM asof_shard_l AS l ASOF LEFT JOIN asof_shard_r AS r ON l.k = r.k AND l.t > r.t SETTINGS join_algorithm = 'hash');
SELECT 'pk left <=',
    (SELECT (count(), sum(cityHash64(l.k, l.t, r.t))) FROM asof_shard_l AS l ASOF LEFT JOIN asof_shard_r AS r ON l.k = r.k AND l.t <= r.t
        SETTINGS join_algorithm = 'full_sorting_merge', max_threads = 4, query_plan_join_shard_by_pk_ranges = 1, optimize_read_in_order = 1, optimize_sorting_by_input_stream_properties = 1)
  = (SELECT (count(), sum(cityHash64(l.k, l.t, r.t))) FROM asof_shard_l AS l ASOF LEFT JOIN asof_shard_r AS r ON l.k = r.k AND l.t <= r.t SETTINGS join_algorithm = 'hash');
SELECT 'pk left <',
    (SELECT (count(), sum(cityHash64(l.k, l.t, r.t))) FROM asof_shard_l AS l ASOF LEFT JOIN asof_shard_r AS r ON l.k = r.k AND l.t < r.t
        SETTINGS join_algorithm = 'full_sorting_merge', max_threads = 4, query_plan_join_shard_by_pk_ranges = 1, optimize_read_in_order = 1, optimize_sorting_by_input_stream_properties = 1)
  = (SELECT (count(), sum(cityHash64(l.k, l.t, r.t))) FROM asof_shard_l AS l ASOF LEFT JOIN asof_shard_r AS r ON l.k = r.k AND l.t < r.t SETTINGS join_algorithm = 'hash');

SELECT 'pk left join_use_nulls',
    (SELECT (count(), sum(cityHash64(l.k, l.t, ifNull(r.t, 1000000)))) FROM asof_shard_l AS l ASOF LEFT JOIN asof_shard_r AS r ON l.k = r.k AND l.t >= r.t
        SETTINGS join_algorithm = 'full_sorting_merge', max_threads = 4, query_plan_join_shard_by_pk_ranges = 1, optimize_read_in_order = 1, optimize_sorting_by_input_stream_properties = 1, join_use_nulls = 1)
  = (SELECT (count(), sum(cityHash64(l.k, l.t, ifNull(r.t, 1000000)))) FROM asof_shard_l AS l ASOF LEFT JOIN asof_shard_r AS r ON l.k = r.k AND l.t >= r.t SETTINGS join_algorithm = 'hash', join_use_nulls = 1);

WITH (SELECT groupArray((k, t, rt)) FROM (SELECT l.k AS k, l.t AS t, r.t AS rt FROM asof_shard_l AS l ASOF LEFT JOIN asof_shard_r AS r ON l.k = r.k AND l.t >= r.t ORDER BY l.k, l.t
    SETTINGS join_algorithm = 'full_sorting_merge', max_threads = 4, query_plan_join_shard_by_pk_ranges = 1, optimize_read_in_order = 1, optimize_sorting_by_input_stream_properties = 1)) AS rows
SELECT 'pk order by result', length(rows), rows = arraySort(rows);

SELECT 'pk chain',
    (SELECT (count(), sum(cityHash64(l.k, l.t, r.t, c.w))) FROM asof_shard_l AS l ASOF LEFT JOIN asof_shard_r AS r ON l.k = r.k AND l.t >= r.t INNER JOIN asof_shard_c AS c ON l.k = c.k
        SETTINGS join_algorithm = 'full_sorting_merge', max_threads = 4, query_plan_join_shard_by_pk_ranges = 1, optimize_read_in_order = 1, optimize_sorting_by_input_stream_properties = 1)
  = (SELECT (count(), sum(cityHash64(l.k, l.t, r.t, c.w))) FROM asof_shard_l AS l ASOF LEFT JOIN asof_shard_r AS r ON l.k = r.k AND l.t >= r.t INNER JOIN asof_shard_c AS c ON l.k = c.k SETTINGS join_algorithm = 'hash');

SELECT 'pk asof above longer split',
    (SELECT (count(), sum(cityHash64(l.k, l.t, r2.v, r.t))) FROM asof_shard_l AS l INNER JOIN asof_shard_r AS r2 ON l.k = r2.k AND l.t = r2.t ASOF LEFT JOIN asof_shard_r AS r ON l.k = r.k AND l.t >= r.t
        SETTINGS join_algorithm = 'full_sorting_merge', max_threads = 4, query_plan_join_shard_by_pk_ranges = 1, optimize_read_in_order = 1, optimize_sorting_by_input_stream_properties = 1)
  = (SELECT (count(), sum(cityHash64(l.k, l.t, r2.v, r.t))) FROM asof_shard_l AS l INNER JOIN asof_shard_r AS r2 ON l.k = r2.k AND l.t = r2.t ASOF LEFT JOIN asof_shard_r AS r ON l.k = r.k AND l.t >= r.t SETTINGS join_algorithm = 'hash');

-- `hash` needs an equality key for `ASOF`, so a single merge join is the reference here.
SELECT 'pk no equality key',
    (SELECT (count(), sum(cityHash64(l.t, r.t))) FROM asof_shard_l AS l ASOF JOIN asof_shard_r AS r ON l.t >= r.t
        SETTINGS join_algorithm = 'full_sorting_merge', max_threads = 4, query_plan_join_shard_by_pk_ranges = 1, optimize_read_in_order = 1, optimize_sorting_by_input_stream_properties = 1)
  = (SELECT (count(), sum(cityHash64(l.t, r.t))) FROM asof_shard_l AS l ASOF JOIN asof_shard_r AS r ON l.t >= r.t
        SETTINGS join_algorithm = 'full_sorting_merge', max_threads = 1, query_plan_join_shard_by_pk_ranges = 0);

-- With one value of the equality key, the primary-key split has one layer: sharding would read each side by one
-- stream and still run one merge join, so the join is not sharded.
CREATE TABLE asof_shard_l1 (k UInt64, t UInt64) ENGINE = MergeTree ORDER BY (k, t) SETTINGS index_granularity = 128;
CREATE TABLE asof_shard_r1 (k UInt64, t UInt64, v UInt64) ENGINE = MergeTree ORDER BY (k, t) SETTINGS index_granularity = 128;
INSERT INTO asof_shard_r1 SELECT 1, number * 3, number FROM numbers(20000);
INSERT INTO asof_shard_l1 SELECT 1, (number * 7) % 65000 FROM numbers(30000);

SELECT 'pk one key sharding', countIf(explain ILIKE '%Sharding:%')
FROM (EXPLAIN actions = 1 SELECT count() FROM asof_shard_l1 AS l ASOF JOIN asof_shard_r1 AS r ON l.k = r.k AND l.t >= r.t
    SETTINGS join_algorithm = 'full_sorting_merge', max_threads = 4, query_plan_join_shard_by_pk_ranges = 1, optimize_read_in_order = 1, optimize_sorting_by_input_stream_properties = 1, enable_parallel_replicas = 0);

SELECT 'pk one key',
    (SELECT (count(), sum(cityHash64(l.k, l.t, r.t))) FROM asof_shard_l1 AS l ASOF JOIN asof_shard_r1 AS r ON l.k = r.k AND l.t >= r.t
        SETTINGS join_algorithm = 'full_sorting_merge', max_threads = 4, query_plan_join_shard_by_pk_ranges = 1, optimize_read_in_order = 1, optimize_sorting_by_input_stream_properties = 1)
  = (SELECT (count(), sum(cityHash64(l.k, l.t, r.t))) FROM asof_shard_l1 AS l ASOF JOIN asof_shard_r1 AS r ON l.k = r.k AND l.t >= r.t SETTINGS join_algorithm = 'hash');

DROP TABLE asof_shard_l;
DROP TABLE asof_shard_r;
DROP TABLE asof_shard_lu;
DROP TABLE asof_shard_ru;
DROP TABLE asof_shard_c;
DROP TABLE asof_shard_l1;
DROP TABLE asof_shard_r1;
