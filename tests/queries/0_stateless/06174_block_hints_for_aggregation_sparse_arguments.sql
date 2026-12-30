-- The rows of a group that go one after another are added to its state at once (see `use_block_hints_for_aggregation_key_runs`;
-- the packed keys of `use_block_hints_for_aggregation_key_ranges` look for such runs too). For a sparse argument this would add
-- the values that are not defaults before the defaults, so a block with a sparse argument is aggregated without the runs
-- and without the packed keys: `groupArray` of a sparse column must stay aligned with `groupArray` of a full column.

-- A block with the rows of a single key is aggregated into one state at once even without the block hints, which is
-- a separate issue: https://github.com/ClickHouse/ClickHouse/issues/123817. The blocks follow the granules here,
-- so that each block has many keys (a randomized `max_block_size` can leave a tail block of a single key).
SET max_block_size = 8192;

DROP TABLE IF EXISTS t_sparse_runs;
CREATE TABLE t_sparse_runs (a UInt64, k UInt32, wide UInt64, v UInt64, w UInt64)
ENGINE = MergeTree ORDER BY a SETTINGS ratio_of_defaults_for_sparse_serialization = 0.0, index_granularity = 8192;

-- 250 keys with 40 rows each. Two of three values of `v` are defaults, and `w` has no defaults.
INSERT INTO t_sparse_runs
SELECT number, intDiv(number, 40), intDiv(number, 40) * 1000000007, if(number % 3 = 0, number + 1, 0), number + 1 FROM numbers(10000);

SELECT column, serialization_kind FROM system.parts_columns
WHERE database = currentDatabase() AND table = 't_sparse_runs' AND active AND column IN ('v', 'w') ORDER BY column;

-- A key with a narrow range: the keys are packed.
SELECT 1, countIf(gv = arrayMap(x -> if(x % 3 = 1, x, 0), gw)), count()
FROM (SELECT k, groupArray(v) AS gv, groupArray(w) AS gw FROM t_sparse_runs GROUP BY k);

-- A key with a wide range: a hash table.
SELECT 2, countIf(gv = arrayMap(x -> if(x % 3 = 1, x, 0), gw)), count()
FROM (SELECT wide, groupArray(v) AS gv, groupArray(w) AS gw FROM t_sparse_runs GROUP BY wide);

-- Two keys.
SELECT 3, countIf(gv = arrayMap(x -> if(x % 3 = 1, x, 0), gw)), count()
FROM (SELECT k, wide, groupArray(v) AS gv, groupArray(w) AS gw FROM t_sparse_runs GROUP BY k, wide);

-- A function that does not depend on the order of the rows.
SELECT 4, count(), sum(s), sum(c) FROM (SELECT k, sum(v) AS s, count() AS c FROM t_sparse_runs GROUP BY k);

-- Blocks without and with a sparse argument in one stream: one thread reads a part where `v` has no defaults and a part
-- where it has them. In the table where the full part goes first, the lookup table of the packed keys gives way
-- to a hash table in the middle of the aggregation.
DROP TABLE IF EXISTS t_sparse_runs_full_first;
DROP TABLE IF EXISTS t_sparse_runs_sparse_first;
CREATE TABLE t_sparse_runs_full_first (a UInt64, k UInt32, v UInt64, w UInt64)
ENGINE = MergeTree ORDER BY a SETTINGS ratio_of_defaults_for_sparse_serialization = 0.0, index_granularity = 8192;
CREATE TABLE t_sparse_runs_sparse_first (a UInt64, k UInt32, v UInt64, w UInt64)
ENGINE = MergeTree ORDER BY a SETTINGS ratio_of_defaults_for_sparse_serialization = 0.0, index_granularity = 8192;
SYSTEM STOP MERGES t_sparse_runs_full_first;
SYSTEM STOP MERGES t_sparse_runs_sparse_first;

INSERT INTO t_sparse_runs_full_first SELECT number, intDiv(number, 40), number + 1, number + 1 FROM numbers(5000);
INSERT INTO t_sparse_runs_full_first SELECT number, intDiv(number, 40), if(number % 3 = 0, number + 1, 0), number + 1 FROM numbers(5000, 5000);
INSERT INTO t_sparse_runs_sparse_first SELECT number, intDiv(number, 40), if(number % 3 = 0, number + 1, 0), number + 1 FROM numbers(5000);
INSERT INTO t_sparse_runs_sparse_first SELECT number, intDiv(number, 40), number + 1, number + 1 FROM numbers(5000, 5000);

SELECT table, serialization_kind FROM system.parts_columns
WHERE database = currentDatabase() AND table IN ('t_sparse_runs_full_first', 't_sparse_runs_sparse_first') AND active AND column = 'v'
ORDER BY table, name;

SELECT 5, countIf(gv = arrayMap(x -> if(x <= 5000 OR x % 3 = 1, x, 0), gw)), count(), sum(s)
FROM (SELECT k, groupArray(v) AS gv, groupArray(w) AS gw, sum(v) AS s FROM t_sparse_runs_full_first GROUP BY k)
SETTINGS max_threads = 1;

SELECT 6, countIf(gv = arrayMap(x -> if(x > 5000 OR x % 3 = 1, x, 0), gw)), count(), sum(s)
FROM (SELECT k, groupArray(v) AS gv, groupArray(w) AS gw, sum(v) AS s FROM t_sparse_runs_sparse_first GROUP BY k)
SETTINGS max_threads = 1;

DROP TABLE t_sparse_runs_full_first;
DROP TABLE t_sparse_runs_sparse_first;
DROP TABLE t_sparse_runs;
