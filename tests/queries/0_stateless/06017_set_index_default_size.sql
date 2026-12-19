-- Tags: no-random-merge-tree-settings, no-parallel-replicas, no-replicated-database
-- no-random-merge-tree-settings: the test relies on a fixed index_granularity.
-- no-parallel-replicas, no-replicated-database: EXPLAIN output differs there.

-- A `set` skip index without an argument takes its size from the `default_set_size` MergeTree setting.

SET explain_query_plan_default = 'legacy';
SET use_statistics_for_part_pruning = 0;

DROP TABLE IF EXISTS t_set_default_small;
DROP TABLE IF EXISTS t_set_default_big;
DROP TABLE IF EXISTS t_set_explicit;

-- Every granule holds 100 distinct values of `x`.
CREATE TABLE t_set_default_small (x UInt64, INDEX i x TYPE set() GRANULARITY 1)
ENGINE = MergeTree ORDER BY tuple() SETTINGS index_granularity = 100, default_set_size = 10;

CREATE TABLE t_set_default_big (x UInt64, INDEX i x TYPE set() GRANULARITY 1)
ENGINE = MergeTree ORDER BY tuple() SETTINGS index_granularity = 100, default_set_size = 1000;

-- An explicit argument overrides the setting.
CREATE TABLE t_set_explicit (x UInt64, INDEX i x TYPE set(1000) GRANULARITY 1)
ENGINE = MergeTree ORDER BY tuple() SETTINGS index_granularity = 100, default_set_size = 10;

INSERT INTO t_set_default_small SELECT number FROM numbers(1000);
INSERT INTO t_set_default_big SELECT number FROM numbers(1000);
INSERT INTO t_set_explicit SELECT number FROM numbers(1000);

-- The definition keeps `set()` as written.
SELECT type_full FROM system.data_skipping_indices WHERE database = currentDatabase() AND table = 't_set_default_small';

-- 100 distinct values per granule exceed the size 10, so the index can't skip anything.
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT * FROM t_set_default_small WHERE x = 5) WHERE explain LIKE '%Granules%';
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT * FROM t_set_default_big WHERE x = 5) WHERE explain LIKE '%Granules%';
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT * FROM t_set_explicit WHERE x = 5) WHERE explain LIKE '%Granules%';

SELECT count() FROM t_set_default_small WHERE x = 5;
SELECT count() FROM t_set_default_big WHERE x = 5;

CREATE TABLE t_set_two_args (x UInt64, INDEX i x TYPE set(1, 2) GRANULARITY 1) ENGINE = MergeTree ORDER BY tuple(); -- { serverError INCORRECT_QUERY }

DROP TABLE t_set_default_small;
DROP TABLE t_set_default_big;
DROP TABLE t_set_explicit;
