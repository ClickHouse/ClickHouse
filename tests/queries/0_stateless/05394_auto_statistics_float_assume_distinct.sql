-- With `auto_statistics_assume_floats_distinct`, implicit `uniq` / `uniq_v2` statistics are not built for
-- Float32 / Float64 columns. Where a cardinality is needed and no sketch exists, the optimizer assumes that
-- all non-NULL values are distinct, capped using `basic` (zeros count as one value unless the column is `Nullable`,
-- `min == max` is one value).

SET allow_statistics = 1;
SET allow_suspicious_low_cardinality_types = 1;
SET materialize_statistics_on_insert = 1;
SET mutations_sync = 2;
-- `auto_statistics_assume_floats_distinct` is a MergeTree setting, which `SET` doesn't accept, so every table sets it.

DROP TABLE IF EXISTS t_floats;
DROP TABLE IF EXISTS t_floats_off;
DROP TABLE IF EXISTS t_floats_explicit;
DROP TABLE IF EXISTS t_floats_prewhere;

-- `auto_statistics_types` is randomized by the test harness, so pin it.
CREATE TABLE t_floats
(
    f32 Float32,
    f64 Float64,
    nf64 Nullable(Float64),
    bf16 BFloat16,        -- excluded: keeps its sketch
    lcf64 LowCardinality(Float64), -- excluded: keeps its sketch
    af32 Array(Float32),  -- an array never gets a uniq sketch, so there is nothing to leave out
    u64 UInt64,
    s String,
    f64_explicit Float64 STATISTICS(uniq_v2) -- explicit: keeps its sketch
)
ENGINE = MergeTree
ORDER BY tuple()
SETTINGS
    auto_statistics_types = 'basic, uniq_v2',
    auto_statistics_assume_floats_distinct = 1;

SELECT '-- system.columns';
SELECT name, statistics FROM system.columns WHERE database = currentDatabase() AND table = 't_floats' ORDER BY position;

INSERT INTO t_floats
SELECT
    number,
    number,
    if(number % 4 = 0, NULL, number),
    number % 10,
    number % 3,
    [number, number + 1],
    number % 7,
    toString(number % 5),
    number % 10
FROM numbers(1000);

SELECT '-- system.parts_columns';
SELECT column, statistics, estimates.cardinality
FROM system.parts_columns
WHERE database = currentDatabase() AND table = 't_floats' AND active AND column IN ('f32', 'f64', 'nf64', 'bf16', 'lcf64', 'af32', 'u64', 's', 'f64_explicit')
ORDER BY column;

-- The setting is off: the implicit uniq is built.
CREATE TABLE t_floats_off
(
    f64 Float64,
    nf64 Nullable(Float64)
)
ENGINE = MergeTree
ORDER BY tuple()
SETTINGS
    auto_statistics_types = 'basic, uniq_v2',
    auto_statistics_assume_floats_distinct = 0;

INSERT INTO t_floats_off SELECT number % 10, if(number % 4 = 0, NULL, number % 10) FROM numbers(1000);

SELECT '-- setting off';
SELECT name, statistics FROM system.columns WHERE database = currentDatabase() AND table = 't_floats_off' ORDER BY position;
SELECT column, statistics, estimates.cardinality
FROM system.parts_columns
WHERE database = currentDatabase() AND table = 't_floats_off' AND active AND column IN ('f64', 'nf64')
ORDER BY column;

-- Turn it on: the implicit uniq disappears from the metadata at once, the part keeps its sketch until it is merged.
ALTER TABLE t_floats_off MODIFY SETTING auto_statistics_assume_floats_distinct = 1;

SELECT '-- setting on';
SELECT name, statistics FROM system.columns WHERE database = currentDatabase() AND table = 't_floats_off' ORDER BY position;
SELECT column, statistics, estimates.cardinality
FROM system.parts_columns
WHERE database = currentDatabase() AND table = 't_floats_off' AND active AND column IN ('f64', 'nf64')
ORDER BY column;

OPTIMIZE TABLE t_floats_off FINAL;

SELECT '-- setting on, after merge';
SELECT column, statistics, estimates.cardinality
FROM system.parts_columns
WHERE database = currentDatabase() AND table = 't_floats_off' AND active AND column IN ('f64', 'nf64')
ORDER BY column;

-- Turn it off again: the implicit uniq is declared again and built on the next merge.
ALTER TABLE t_floats_off MODIFY SETTING auto_statistics_assume_floats_distinct = 0;

SELECT '-- setting off again';
SELECT name, statistics FROM system.columns WHERE database = currentDatabase() AND table = 't_floats_off' ORDER BY position;
SELECT column, statistics, estimates.cardinality
FROM system.parts_columns
WHERE database = currentDatabase() AND table = 't_floats_off' AND active AND column IN ('f64', 'nf64')
ORDER BY column;

OPTIMIZE TABLE t_floats_off FINAL;

SELECT '-- setting off again, after merge';
SELECT column, statistics, estimates.cardinality
FROM system.parts_columns
WHERE database = currentDatabase() AND table = 't_floats_off' AND active AND column IN ('f64', 'nf64')
ORDER BY column;

-- An explicit uniq is built, and dropping it doesn't bring back the implicit one.
CREATE TABLE t_floats_explicit
(
    x Float64
)
ENGINE = MergeTree
ORDER BY tuple()
SETTINGS
    auto_statistics_types = 'basic, uniq_v2',
    auto_statistics_assume_floats_distinct = 1;

INSERT INTO t_floats_explicit SELECT number % 10 FROM numbers(1000);

SELECT '-- explicit uniq';
SELECT column, statistics, estimates.cardinality
FROM system.parts_columns
WHERE database = currentDatabase() AND table = 't_floats_explicit' AND active AND column = 'x';

ALTER TABLE t_floats_explicit ADD STATISTICS x TYPE uniq_v2;

SELECT '-- explicit uniq, added';
SELECT name, statistics FROM system.columns WHERE database = currentDatabase() AND table = 't_floats_explicit';
SELECT column, statistics, estimates.cardinality
FROM system.parts_columns
WHERE database = currentDatabase() AND table = 't_floats_explicit' AND active AND column = 'x';

ALTER TABLE t_floats_explicit MATERIALIZE STATISTICS x;

SELECT '-- explicit uniq, materialized';
SELECT column, statistics, estimates.cardinality
FROM system.parts_columns
WHERE database = currentDatabase() AND table = 't_floats_explicit' AND active AND column = 'x';

ALTER TABLE t_floats_explicit DROP STATISTICS x;
ALTER TABLE t_floats_explicit MATERIALIZE STATISTICS ALL;

SELECT '-- explicit uniq, dropped';
SELECT name, statistics FROM system.columns WHERE database = currentDatabase() AND table = 't_floats_explicit';
SELECT column, statistics, estimates.cardinality
FROM system.parts_columns
WHERE database = currentDatabase() AND table = 't_floats_explicit' AND active AND column = 'x';

-- The optimizer uses the assumed cardinality, e.g. to order PREWHERE conditions.
-- The `EXPLAIN` lines are trimmed: their indentation depends on the plan, e.g. with parallel replicas.
SET explain_query_plan_default = 'legacy';
SET use_statistics = 1;
SET enable_analyzer = 1;
SET optimize_move_to_prewhere = 1;
SET allow_reorder_prewhere_conditions = 1;
-- The read is small, so without this the statistics are not loaded and the conditions are not reordered.
SET min_marks_per_part_to_load_statistics = 0;

CREATE TABLE t_floats_prewhere
(
    f Float64,
    i Int64
)
ENGINE = MergeTree
ORDER BY tuple()
SETTINGS
    auto_statistics_types = 'basic, uniq_v2',
    auto_statistics_assume_floats_distinct = 1,
    -- PREWHERE evaluates first the condition that reads the fewest bytes per rejected row. A compact part has no
    -- per-column sizes, so the order depends only on the estimated selectivity, which the test checks. In a wide part,
    -- the better compressed `i` would be evaluated first. The test harness randomizes `min_bytes_for_wide_part`, so
    -- compact parts are pinned.
    min_bytes_for_wide_part = 1000000000,
    min_rows_for_wide_part = 1000000000;

INSERT INTO t_floats_prewhere SELECT number + 0.5, number % 1000 FROM numbers(10000);

-- The first query caches the statistics of the part. The assumption is applied on top of them for every query,
-- so the setting change below takes effect although the cached statistics stay the same.
-- `f = 100.5` is assumed to match one row, `i = 10` matches about ten: `f` is evaluated first.
SELECT '-- prewhere, assumed';
SELECT trimLeft(replaceRegexpAll(explain, '__table1\.', ''))
FROM (EXPLAIN actions = 1 SELECT count() FROM t_floats_prewhere WHERE i = 10 AND f = 100.5)
WHERE explain LIKE '%Prewhere filter column%';

-- The same for `IN`, whether the set is turned into points or, above the limit, estimated from its size and bounds:
-- `f IN (...)` is assumed to match three rows, so `f` is evaluated first either way.
SELECT '-- prewhere, assumed, IN';
SELECT trimLeft(replaceRegexpAll(replaceRegexpAll(explain, '__table1\.', ''), '__set_[0-9A-Za-z_]+', '__set'))
FROM (EXPLAIN actions = 1 SELECT count() FROM t_floats_prewhere WHERE i = 10 AND f IN (100.5, 200.5, 300.5)
    SETTINGS statistics_max_set_size_for_exact_selectivity_estimation = 0)
WHERE explain LIKE '%Prewhere filter column%';

SELECT '-- prewhere, assumed, IN estimated from the size of the set';
SELECT trimLeft(replaceRegexpAll(replaceRegexpAll(explain, '__table1\.', ''), '__set_[0-9A-Za-z_]+', '__set'))
FROM (EXPLAIN actions = 1 SELECT count() FROM t_floats_prewhere WHERE i = 10 AND f IN (100.5, 200.5, 300.5)
    SETTINGS statistics_max_set_size_for_exact_selectivity_estimation = 1)
WHERE explain LIKE '%Prewhere filter column%';

ALTER TABLE t_floats_prewhere MODIFY SETTING auto_statistics_assume_floats_distinct = 0;

-- No sketch for `f` and nothing assumed: the default selectivity, so `i` is evaluated first.
SELECT '-- prewhere, not assumed';
SELECT trimLeft(replaceRegexpAll(explain, '__table1\.', ''))
FROM (EXPLAIN actions = 1 SELECT count() FROM t_floats_prewhere WHERE i = 10 AND f = 100.5)
WHERE explain LIKE '%Prewhere filter column%';

DROP TABLE t_floats;
DROP TABLE t_floats_off;
DROP TABLE t_floats_explicit;
DROP TABLE t_floats_prewhere;
