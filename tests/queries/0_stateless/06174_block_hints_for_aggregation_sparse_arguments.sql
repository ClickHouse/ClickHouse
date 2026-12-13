-- The rows of a group that go one after another are added to its state at once (see `use_block_hints_for_aggregation_key_runs`;
-- the packed keys of `use_block_hints_for_aggregation_key_ranges` look for such runs too). For a sparse argument this would add
-- the values that are not defaults before the defaults, so the runs are not used for sparse arguments:
-- `groupArray` of a sparse column must stay aligned with `groupArray` of a full column.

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

DROP TABLE t_sparse_runs;
