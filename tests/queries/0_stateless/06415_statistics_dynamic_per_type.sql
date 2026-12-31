-- The statistics of the values of each type of a `Dynamic` column: a column with values of one type is estimated as a
-- `Nullable` column of this type, and a subcolumn `d.T` as the values of `T`.
-- Each estimate is the number of rows the join reorder derives for the filtered table.

SET use_statistics = 1;
SET materialize_statistics_on_insert = 1;
SET optimize_functions_to_subcolumns = 0;
SET enable_parallel_replicas = 0;
SET query_plan_optimize_join_order_limit = 10;
SET query_plan_optimize_join_order_randomize = 0;
SET use_hash_table_stats_for_join_reordering = 0;

DROP TABLE IF EXISTS t_dyn_stats;
DROP TABLE IF EXISTS t_dyn_stats_dim;

CREATE TABLE t_dyn_stats_dim (id UInt64) ENGINE = MergeTree ORDER BY id SETTINGS auto_statistics_types = '';
INSERT INTO t_dyn_stats_dim SELECT number FROM numbers(10);

SELECT '-- one type with NULLs, Compact part';
CREATE TABLE t_dyn_stats (id UInt64, d Dynamic STATISTICS(basic, uniq_v2)) ENGINE = MergeTree ORDER BY id
SETTINGS auto_statistics_types = '', min_bytes_for_wide_part = '1G';
-- 800 values of `Int64` from 0 to 799 and 200 NULLs.
INSERT INTO t_dyn_stats SELECT number, if(number < 800, number::Int64, NULL) FROM numbers(1000);

SELECT 'd = 5', extract(explain, 't_dyn_stats\\[[^0-9\\]]*(\\d+)\\]') FROM (EXPLAIN PLAN keep_logical_steps = 1, actions = 1
    SELECT count() FROM t_dyn_stats INNER JOIN t_dyn_stats_dim ON t_dyn_stats_dim.id = t_dyn_stats.id WHERE d = 5)
WHERE explain LIKE '%Join:%' LIMIT 1;
SELECT 'd < 100', extract(explain, 't_dyn_stats\\[[^0-9\\]]*(\\d+)\\]') FROM (EXPLAIN PLAN keep_logical_steps = 1, actions = 1
    SELECT count() FROM t_dyn_stats INNER JOIN t_dyn_stats_dim ON t_dyn_stats_dim.id = t_dyn_stats.id WHERE d < 100)
WHERE explain LIKE '%Join:%' LIMIT 1;
SELECT 'NOT (d < 100)', extract(explain, 't_dyn_stats\\[[^0-9\\]]*(\\d+)\\]') FROM (EXPLAIN PLAN keep_logical_steps = 1, actions = 1
    SELECT count() FROM t_dyn_stats INNER JOIN t_dyn_stats_dim ON t_dyn_stats_dim.id = t_dyn_stats.id WHERE NOT (d < 100))
WHERE explain LIKE '%Join:%' LIMIT 1;
SELECT 'd IS NULL', extract(explain, 't_dyn_stats\\[[^0-9\\]]*(\\d+)\\]') FROM (EXPLAIN PLAN keep_logical_steps = 1, actions = 1
    SELECT count() FROM t_dyn_stats INNER JOIN t_dyn_stats_dim ON t_dyn_stats_dim.id = t_dyn_stats.id WHERE d IS NULL)
WHERE explain LIKE '%Join:%' LIMIT 1;
SELECT 'd.Int64 < 100', extract(explain, 't_dyn_stats\\[[^0-9\\]]*(\\d+)\\]') FROM (EXPLAIN PLAN keep_logical_steps = 1, actions = 1
    SELECT count() FROM t_dyn_stats INNER JOIN t_dyn_stats_dim ON t_dyn_stats_dim.id = t_dyn_stats.id WHERE d.Int64 < 100)
WHERE explain LIKE '%Join:%' LIMIT 1;
SELECT 'd.Int64 IN (1, 2, 3)', extract(explain, 't_dyn_stats\\[[^0-9\\]]*(\\d+)\\]') FROM (EXPLAIN PLAN keep_logical_steps = 1, actions = 1
    SELECT count() FROM t_dyn_stats INNER JOIN t_dyn_stats_dim ON t_dyn_stats_dim.id = t_dyn_stats.id WHERE d.Int64 IN (1, 2, 3))
WHERE explain LIKE '%Join:%' LIMIT 1;
SELECT 'd.Int64 IS NULL', extract(explain, 't_dyn_stats\\[[^0-9\\]]*(\\d+)\\]') FROM (EXPLAIN PLAN keep_logical_steps = 1, actions = 1
    SELECT count() FROM t_dyn_stats INNER JOIN t_dyn_stats_dim ON t_dyn_stats_dim.id = t_dyn_stats.id WHERE d.Int64 IS NULL)
WHERE explain LIKE '%Join:%' LIMIT 1;
SELECT count() FROM t_dyn_stats WHERE d < 100;
DROP TABLE t_dyn_stats;

SELECT '-- one type compared with a String, Wide part';
CREATE TABLE t_dyn_stats (id UInt64, d Dynamic STATISTICS(basic, uniq_v2)) ENGINE = MergeTree ORDER BY id
SETTINGS auto_statistics_types = '', min_bytes_for_wide_part = 0;
INSERT INTO t_dyn_stats SELECT number, toDateTime64('2024-01-01 00:00:00', 3, 'UTC') + number FROM numbers(1000);

SELECT 'd > \'2024-01-01 00:10:00\'', extract(explain, 't_dyn_stats\\[[^0-9\\]]*(\\d+)\\]') FROM (EXPLAIN PLAN keep_logical_steps = 1, actions = 1
    SELECT count() FROM t_dyn_stats INNER JOIN t_dyn_stats_dim ON t_dyn_stats_dim.id = t_dyn_stats.id WHERE d > '2024-01-01 00:10:00')
WHERE explain LIKE '%Join:%' LIMIT 1;
DROP TABLE t_dyn_stats;

SELECT '-- implicit statistics';
CREATE TABLE t_dyn_stats (id UInt64, d Dynamic) ENGINE = MergeTree ORDER BY id SETTINGS auto_statistics_types = 'basic, uniq_v2';
INSERT INTO t_dyn_stats SELECT number, if(number < 800, number::Int64, NULL) FROM numbers(1000);

SELECT 'd < 100', extract(explain, 't_dyn_stats\\[[^0-9\\]]*(\\d+)\\]') FROM (EXPLAIN PLAN keep_logical_steps = 1, actions = 1
    SELECT count() FROM t_dyn_stats INNER JOIN t_dyn_stats_dim ON t_dyn_stats_dim.id = t_dyn_stats.id WHERE d < 100)
WHERE explain LIKE '%Join:%' LIMIT 1;
DROP TABLE t_dyn_stats;

SELECT '-- several types in a part';
CREATE TABLE t_dyn_stats (id UInt64, d Dynamic STATISTICS(basic, uniq_v2)) ENGINE = MergeTree ORDER BY id
SETTINGS auto_statistics_types = '';
-- 500 values of `Int64`, 300 of `String` and 200 NULLs.
INSERT INTO t_dyn_stats SELECT number, multiIf(number < 500, number::Int64::Dynamic, number < 800, toString(number)::Dynamic, NULL) FROM numbers(1000);

SELECT 'd IS NULL', extract(explain, 't_dyn_stats\\[[^0-9\\]]*(\\d+)\\]') FROM (EXPLAIN PLAN keep_logical_steps = 1, actions = 1
    SELECT count() FROM t_dyn_stats INNER JOIN t_dyn_stats_dim ON t_dyn_stats_dim.id = t_dyn_stats.id WHERE d IS NULL)
WHERE explain LIKE '%Join:%' LIMIT 1;
SELECT 'd.Int64 < 100', extract(explain, 't_dyn_stats\\[[^0-9\\]]*(\\d+)\\]') FROM (EXPLAIN PLAN keep_logical_steps = 1, actions = 1
    SELECT count() FROM t_dyn_stats INNER JOIN t_dyn_stats_dim ON t_dyn_stats_dim.id = t_dyn_stats.id WHERE d.Int64 < 100)
WHERE explain LIKE '%Join:%' LIMIT 1;
SELECT 'd.String = \'600\'', extract(explain, 't_dyn_stats\\[[^0-9\\]]*(\\d+)\\]') FROM (EXPLAIN PLAN keep_logical_steps = 1, actions = 1
    SELECT count() FROM t_dyn_stats INNER JOIN t_dyn_stats_dim ON t_dyn_stats_dim.id = t_dyn_stats.id WHERE d.String = '600')
WHERE explain LIKE '%Join:%' LIMIT 1;
SELECT count() FROM t_dyn_stats WHERE d.Int64 < 100;
DROP TABLE t_dyn_stats;

SELECT '-- one type per part, different types';
CREATE TABLE t_dyn_stats (id UInt64, d Dynamic STATISTICS(basic, uniq_v2)) ENGINE = MergeTree ORDER BY id
SETTINGS auto_statistics_types = '';
SYSTEM STOP MERGES t_dyn_stats;
INSERT INTO t_dyn_stats SELECT number, number::Int64 FROM numbers(500);
INSERT INTO t_dyn_stats SELECT number + 500, toString(number) FROM numbers(500);

SELECT 'd.Int64 < 100', extract(explain, 't_dyn_stats\\[[^0-9\\]]*(\\d+)\\]') FROM (EXPLAIN PLAN keep_logical_steps = 1, actions = 1
    SELECT count() FROM t_dyn_stats INNER JOIN t_dyn_stats_dim ON t_dyn_stats_dim.id = t_dyn_stats.id WHERE d.Int64 < 100)
WHERE explain LIKE '%Join:%' LIMIT 1;
SELECT 'd IS NULL', extract(explain, 't_dyn_stats\\[[^0-9\\]]*(\\d+)\\]') FROM (EXPLAIN PLAN keep_logical_steps = 1, actions = 1
    SELECT count() FROM t_dyn_stats INNER JOIN t_dyn_stats_dim ON t_dyn_stats_dim.id = t_dyn_stats.id WHERE d IS NULL)
WHERE explain LIKE '%Join:%' LIMIT 1;
DROP TABLE t_dyn_stats;

SELECT '-- values in the shared variant';
CREATE TABLE t_dyn_stats (id UInt64, d Dynamic(max_types = 1) STATISTICS(basic, uniq_v2)) ENGINE = MergeTree ORDER BY id
SETTINGS auto_statistics_types = '';
INSERT INTO t_dyn_stats SELECT number, if(number < 500, number::Int64::Dynamic, toString(number)::Dynamic) FROM numbers(1000);

-- The values of `String` in the shared variant have statistics of their type too.
SELECT 'd.Int64 < 100', extract(explain, 't_dyn_stats\\[[^0-9\\]]*(\\d+)\\]') FROM (EXPLAIN PLAN keep_logical_steps = 1, actions = 1
    SELECT count() FROM t_dyn_stats INNER JOIN t_dyn_stats_dim ON t_dyn_stats_dim.id = t_dyn_stats.id WHERE d.Int64 < 100)
WHERE explain LIKE '%Join:%' LIMIT 1;
SELECT 'd IS NULL', extract(explain, 't_dyn_stats\\[[^0-9\\]]*(\\d+)\\]') FROM (EXPLAIN PLAN keep_logical_steps = 1, actions = 1
    SELECT count() FROM t_dyn_stats INNER JOIN t_dyn_stats_dim ON t_dyn_stats_dim.id = t_dyn_stats.id WHERE d IS NULL)
WHERE explain LIKE '%Join:%' LIMIT 1;
DROP TABLE t_dyn_stats;

SELECT '-- parts without the statistics of the types';
CREATE TABLE t_dyn_stats (id UInt64, d Dynamic STATISTICS(basic, uniq_v2)) ENGINE = MergeTree ORDER BY id
SETTINGS auto_statistics_types = '';
SYSTEM STOP MERGES t_dyn_stats;
INSERT INTO t_dyn_stats SELECT number, number::Int64 FROM numbers(500);
-- The declared statistics stay with an older format, which does not build the statistics of the types.
ALTER TABLE t_dyn_stats MODIFY SETTING statistics_serialization_version = 'v5';
INSERT INTO t_dyn_stats SELECT number + 500, (number + 500)::Int64 FROM numbers(500);
ALTER TABLE t_dyn_stats MODIFY SETTING statistics_serialization_version = 'v6';

-- The statistics of the types do not count the values of the second part.
SELECT 'd < 100, before merge', extract(explain, 't_dyn_stats\\[[^0-9\\]]*(\\d+)\\]') FROM (EXPLAIN PLAN keep_logical_steps = 1, actions = 1
    SELECT count() FROM t_dyn_stats INNER JOIN t_dyn_stats_dim ON t_dyn_stats_dim.id = t_dyn_stats.id WHERE d < 100)
WHERE explain LIKE '%Join:%' LIMIT 1;
-- The merge builds them for the second part.
SYSTEM START MERGES t_dyn_stats;
OPTIMIZE TABLE t_dyn_stats FINAL;
SELECT 'd < 100, after merge', extract(explain, 't_dyn_stats\\[[^0-9\\]]*(\\d+)\\]') FROM (EXPLAIN PLAN keep_logical_steps = 1, actions = 1
    SELECT count() FROM t_dyn_stats INNER JOIN t_dyn_stats_dim ON t_dyn_stats_dim.id = t_dyn_stats.id WHERE d < 100)
WHERE explain LIKE '%Join:%' LIMIT 1;
DROP TABLE t_dyn_stats;

SELECT '-- merged statistics are the same as built ones';
CREATE TABLE t_dyn_stats (id UInt64, d Dynamic STATISTICS(basic, uniq_v2)) ENGINE = ReplacingMergeTree ORDER BY id
SETTINGS auto_statistics_types = '';
SYSTEM STOP MERGES t_dyn_stats;
INSERT INTO t_dyn_stats SELECT number, if(number < 800, number::Int64, NULL) FROM numbers(1000);
INSERT INTO t_dyn_stats SELECT number, if(number < 800, number::Int64, NULL) FROM numbers(1000);
SYSTEM START MERGES t_dyn_stats;
OPTIMIZE TABLE t_dyn_stats FINAL;
SELECT 'd < 100', extract(explain, 't_dyn_stats\\[[^0-9\\]]*(\\d+)\\]') FROM (EXPLAIN PLAN keep_logical_steps = 1, actions = 1
    SELECT count() FROM t_dyn_stats INNER JOIN t_dyn_stats_dim ON t_dyn_stats_dim.id = t_dyn_stats.id WHERE d < 100)
WHERE explain LIKE '%Join:%' LIMIT 1;
SELECT 'd IS NULL', extract(explain, 't_dyn_stats\\[[^0-9\\]]*(\\d+)\\]') FROM (EXPLAIN PLAN keep_logical_steps = 1, actions = 1
    SELECT count() FROM t_dyn_stats INNER JOIN t_dyn_stats_dim ON t_dyn_stats_dim.id = t_dyn_stats.id WHERE d IS NULL)
WHERE explain LIKE '%Join:%' LIMIT 1;
DROP TABLE t_dyn_stats;

SELECT '-- the format of the table decides the statistics types of a Dynamic column';
CREATE TABLE t_dyn_stats (id UInt64, d Dynamic STATISTICS(uniq_v2)) ENGINE = MergeTree ORDER BY id
SETTINGS auto_statistics_types = '', statistics_serialization_version = 'v5'; -- { serverError ILLEGAL_STATISTICS }
CREATE TABLE t_dyn_stats (id UInt64, d Dynamic STATISTICS(basic)) ENGINE = MergeTree ORDER BY id
SETTINGS auto_statistics_types = '', statistics_serialization_version = 'v5';
ALTER TABLE t_dyn_stats ADD STATISTICS d TYPE uniq_v2; -- { serverError ILLEGAL_STATISTICS }
ALTER TABLE t_dyn_stats MODIFY SETTING statistics_serialization_version = 'v6';
ALTER TABLE t_dyn_stats ADD STATISTICS d TYPE uniq_v2, tdigest, uniq;
SELECT statistics FROM system.columns WHERE database = currentDatabase() AND table = 't_dyn_stats' AND name = 'd';
DROP TABLE t_dyn_stats;

DROP TABLE t_dyn_stats_dim;
