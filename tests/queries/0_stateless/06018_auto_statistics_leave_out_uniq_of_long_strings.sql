-- With `auto_statistics_assume_strings_distinct_min_avg_length`, a part leaves out the implicit uniq statistics of a
-- `String` column whose values in the part are on average at least that long. The table still declares them.

SET allow_statistics = 1;
SET allow_suspicious_low_cardinality_types = 1;
SET materialize_statistics_on_insert = 1;
SET mutations_sync = 2;

DROP TABLE IF EXISTS t_long_strings;
DROP TABLE IF EXISTS t_mostly_long_strings;
DROP TABLE IF EXISTS t_long_strings_replacing;

-- `auto_statistics_types` and `materialize_statistics_on_*` are randomized by the test harness, so pin them.
CREATE TABLE t_long_strings
(
    s String,
    ns Nullable(String),
    lc LowCardinality(String),                -- excluded: keeps its sketch
    short String,                             -- too short: keeps its sketch
    explicit_uniq String STATISTICS(uniq_v2)  -- explicit: keeps its sketch
)
ENGINE = MergeTree
ORDER BY tuple()
SETTINGS
    auto_statistics_types = 'basic, uniq_v2',
    auto_statistics_assume_strings_distinct_min_avg_length = 100,
    materialize_statistics_on_merge = 1;

SELECT 'system.columns';
SELECT name, statistics FROM system.columns WHERE database = currentDatabase() AND table = 't_long_strings' ORDER BY position;

SYSTEM STOP MERGES t_long_strings;

-- 10 distinct values of 150 bytes, and in `ns` the 5 of the odd rows.
INSERT INTO t_long_strings
SELECT toString(number % 10) || repeat('x', 149) AS v, if(number % 2 = 0, NULL, v), v, toString(number % 10), v
FROM numbers(1000);

SELECT 'long';
SELECT column, statistics
FROM system.parts_columns
WHERE database = currentDatabase() AND table = 't_long_strings' AND active
ORDER BY name, column;

-- 10 distinct values of 1 byte in a part of the same size.
INSERT INTO t_long_strings SELECT toString(number % 10) AS v, v, v, v, v FROM numbers(1000);

SELECT 'long and short';
SELECT name, column, statistics, estimates.cardinality
FROM system.parts_columns
WHERE database = currentDatabase() AND table = 't_long_strings' AND active AND column IN ('s', 'ns')
ORDER BY name, column;

-- The merged values are 75 bytes long on average: the merged part has the sketch, built from the rows of the long part.
SYSTEM START MERGES t_long_strings;
OPTIMIZE TABLE t_long_strings FINAL;

SELECT 'merged, short on average';
SELECT column, statistics, estimates.cardinality
FROM system.parts_columns
WHERE database = currentDatabase() AND table = 't_long_strings' AND active AND column IN ('s', 'ns')
ORDER BY column;

-- Statistics materialized again with a lower threshold.
ALTER TABLE t_long_strings MODIFY SETTING auto_statistics_assume_strings_distinct_min_avg_length = 50;
ALTER TABLE t_long_strings MATERIALIZE STATISTICS ALL;

SELECT 'materialized with a lower threshold';
SELECT column, statistics, estimates.cardinality
FROM system.parts_columns
WHERE database = currentDatabase() AND table = 't_long_strings' AND active AND column IN ('s', 'ns')
ORDER BY column;

-- Disabled: a merge builds the sketch again.
ALTER TABLE t_long_strings MODIFY SETTING auto_statistics_assume_strings_distinct_min_avg_length = 0;
OPTIMIZE TABLE t_long_strings FINAL;

SELECT 'disabled, after merge';
SELECT column, statistics, estimates.cardinality
FROM system.parts_columns
WHERE database = currentDatabase() AND table = 't_long_strings' AND active AND column IN ('s', 'ns')
ORDER BY column;

CREATE TABLE t_mostly_long_strings
(
    s String
)
ENGINE = MergeTree
ORDER BY tuple()
SETTINGS
    auto_statistics_types = 'basic, uniq_v2',
    auto_statistics_assume_strings_distinct_min_avg_length = 100,
    materialize_statistics_on_merge = 1;

SYSTEM STOP MERGES t_mostly_long_strings;
INSERT INTO t_mostly_long_strings SELECT toString(number % 10) || repeat('x', 149) FROM numbers(1000);
INSERT INTO t_mostly_long_strings SELECT toString(number % 10) FROM numbers(100);
-- Inserted without statistics: the merge builds them from the rows.
SET materialize_statistics_on_insert = 0;
INSERT INTO t_mostly_long_strings SELECT toString(number % 10) || repeat('x', 149) FROM numbers(1000);
SET materialize_statistics_on_insert = 1;

SELECT 'mostly long';
SELECT name, statistics, estimates.cardinality
FROM system.parts_columns
WHERE database = currentDatabase() AND table = 't_mostly_long_strings' AND active
ORDER BY name;

-- The merged values are long on average: the sketch of the short part is not merged.
SYSTEM START MERGES t_mostly_long_strings;
OPTIMIZE TABLE t_mostly_long_strings FINAL;

SELECT 'mostly long, after merge';
SELECT statistics, estimates.cardinality
FROM system.parts_columns
WHERE database = currentDatabase() AND table = 't_mostly_long_strings' AND active;

-- A merge that may drop rows builds the statistics of the merged part from its rows.
CREATE TABLE t_long_strings_replacing
(
    k UInt64,
    s String
)
ENGINE = ReplacingMergeTree
ORDER BY k
SETTINGS
    auto_statistics_types = 'basic, uniq_v2',
    auto_statistics_assume_strings_distinct_min_avg_length = 100,
    materialize_statistics_on_merge = 1;

INSERT INTO t_long_strings_replacing SELECT number, toString(number % 10) || repeat('x', 149) FROM numbers(1000);
INSERT INTO t_long_strings_replacing SELECT number, toString(number % 10) || repeat('x', 149) FROM numbers(500, 1000);
OPTIMIZE TABLE t_long_strings_replacing FINAL;

SELECT 'replacing, after merge';
SELECT statistics, estimates.cardinality, rows
FROM system.parts_columns
WHERE database = currentDatabase() AND table = 't_long_strings_replacing' AND active AND column = 's';

DROP TABLE t_long_strings;
DROP TABLE t_mostly_long_strings;
DROP TABLE t_long_strings_replacing;
