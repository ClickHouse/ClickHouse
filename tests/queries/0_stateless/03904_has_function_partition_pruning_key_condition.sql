-- Tags: no-replicated-database, no-parallel-replicas, no-random-merge-tree-settings
-- EXPLAIN output may differ

SET explain_query_plan_default = 'legacy';
SET optimize_skip_always_true_conditions = 0; -- the condition is true in all selected parts, so it would move to PREWHERE

-- { echo }

SET optimize_rewrite_has_to_in = 0;
DROP TABLE IF EXISTS test;

CREATE TABLE test
(
    dt DateTime
)
ENGINE = MergeTree
PARTITION BY toDate(dt)
ORDER BY tuple()
SETTINGS index_granularity = 1;

INSERT INTO test
SELECT toDateTime('2026-01-01 00:00:00') + number * 3600
FROM numbers(24 * 40);

SELECT count()
FROM test
WHERE has([toDateTime('2026-01-10 00:00:00')], dt);

EXPLAIN indexes=1
SELECT count()
FROM test
WHERE has([toDateTime('2026-01-10 00:00:00')], dt);

SELECT count()
FROM test
WHERE NOT has([toDateTime('2026-01-10 00:00:00')], dt);

EXPLAIN indexes=1
SELECT count()
FROM test
WHERE NOT has([toDateTime('2026-01-10 00:00:00')], dt);

-- rerun tests with rewrite has to in
SET optimize_rewrite_has_to_in = 1;
SELECT count()
FROM test
WHERE has([toDateTime('2026-01-10 00:00:00')], dt);

EXPLAIN indexes=1
SELECT count()
FROM test
WHERE has([toDateTime('2026-01-10 00:00:00')], dt);

SELECT count()
FROM test
WHERE NOT has([toDateTime('2026-01-10 00:00:00')], dt);

EXPLAIN indexes=1
SELECT count()
FROM test
WHERE NOT has([toDateTime('2026-01-10 00:00:00')], dt);
