-- In order version of LIMIT BY works only if analyzer enabled
SET explain_query_plan_default = 'legacy';
SET query_plan_push_limit_by_into_sort = 1;
-- This is the feature under test: it lets `LIMIT BY key` use the in-order
-- LimitBySortedStreamTransform when the input is already sorted by the LIMIT BY
-- key (e.g. the `ORDER BY key` table below queried without an explicit ORDER BY).
-- Settings randomization may inject optimize_limit_by_in_order=0, which drops that
-- case back to a plain LimitByTransform and breaks the "Sorted w/o ORDER BY" assertion.
SET optimize_limit_by_in_order = 1;
-- Pin to default: CI may inject both `LIMIT BY` spill thresholds as `0`, which turns the `ExternalLimitByTransform` of the
-- plans below into a plain `LimitByTransform`.
SET max_bytes_before_external_limit_by = 0, max_bytes_ratio_before_external_limit_by = 0.5;

DROP TABLE IF EXISTS 03701_unsorted, 03701_sorted;

CREATE TABLE 03701_unsorted (key UInt32, val UInt32, dt Date) engine=MergeTree ORDER BY tuple();

INSERT INTO 03701_unsorted SELECT intDiv(number, 2), number, '2025-05-05' FROM numbers(10);
INSERT INTO 03701_unsorted SELECT intDiv(number, 3) + 10, number, '2025-05-06' FROM numbers(9);
INSERT INTO 03701_unsorted SELECT number + 50, number, '2025-05-07' FROM numbers(500);

-- `DISTINCT` removes repeated processor names from the explain output because parallel replicas can create
-- several `LIMIT BY` transforms, both on the replicas and in the global pipeline.

SELECT DISTINCT 'Unsorted ORDER BY key LIMIT BY key: ' || replaceRegexpOne(trim(BOTH ' ' FROM explain), ' × \\d+$', '')
FROM (EXPLAIN PIPELINE SELECT key FROM 03701_unsorted ORDER BY key LIMIT 1 BY key LIMIT 10)
WHERE explain LIKE '%LimitBy%Transform';

SELECT DISTINCT 'Unsorted ORDER BY key DESC LIMIT BY key: ' || replaceRegexpOne(trim(BOTH ' ' FROM explain), ' × \\d+$', '')
FROM (EXPLAIN PIPELINE SELECT key FROM 03701_unsorted ORDER BY key DESC LIMIT 1 BY key LIMIT 10)
WHERE explain LIKE '%LimitBy%Transform';

SELECT DISTINCT 'Unsorted ORDER BY key, val LIMIT BY key: ' || replaceRegexpOne(trim(BOTH ' ' FROM explain), ' × \\d+$', '')
FROM (EXPLAIN PIPELINE SELECT key FROM 03701_unsorted ORDER BY key, val LIMIT 1 BY key LIMIT 10)
WHERE explain LIKE '%LimitBy%Transform';

SELECT DISTINCT 'Unsorted ORDER BY val LIMIT BY key: ' || replaceRegexpOne(trim(BOTH ' ' FROM explain), ' × \\d+$', '')
FROM (EXPLAIN PIPELINE SELECT key FROM 03701_unsorted ORDER BY val LIMIT 1 BY key LIMIT 10)
WHERE explain LIKE '%LimitBy%Transform';

SELECT DISTINCT 'Unsorted ORDER BY val, key LIMIT BY key: ' || replaceRegexpOne(trim(BOTH ' ' FROM explain), ' × \\d+$', '')
FROM (EXPLAIN PIPELINE SELECT key FROM 03701_unsorted ORDER BY val, key LIMIT 1 BY key LIMIT 10)
WHERE explain LIKE '%LimitBy%Transform';

SELECT DISTINCT 'Unsorted ORDER BY key LIMIT BY key, val: ' || replaceRegexpOne(trim(BOTH ' ' FROM explain), ' × \\d+$', '')
FROM (EXPLAIN PIPELINE SELECT key FROM 03701_unsorted ORDER BY key LIMIT 1 BY key, val LIMIT 10)
WHERE explain LIKE '%LimitBy%Transform';

SELECT DISTINCT 'Unsorted ORDER BY key, dt LIMIT BY key, val: ' || replaceRegexpOne(trim(BOTH ' ' FROM explain), ' × \\d+$', '')
FROM (EXPLAIN PIPELINE SELECT key FROM 03701_unsorted ORDER BY key, dt LIMIT 1 BY key, val LIMIT 10)
WHERE explain LIKE '%LimitBy%Transform';

SELECT DISTINCT 'Unsorted w/o ORDER BY: ' || replaceRegexpOne(trim(BOTH ' ' FROM explain), ' × \\d+$', '')
FROM (EXPLAIN PIPELINE SELECT key FROM 03701_unsorted LIMIT 1 BY key LIMIT 10)
WHERE explain LIKE '%LimitBy%Transform';

SELECT '';

SELECT '-- Unsorted with LIMIT 1 BY';
SELECT key FROM 03701_unsorted ORDER BY key LIMIT 1 BY key LIMIT 10;
SELECT '-- Unsorted with LIMIT 2 BY';
SELECT key FROM 03701_unsorted ORDER BY key LIMIT 2 BY key LIMIT 16;

DROP TABLE 03701_unsorted;

CREATE TABLE 03701_sorted (key UInt32, val UInt32, dt Date) engine=MergeTree ORDER BY key;

INSERT INTO 03701_sorted SELECT intDiv(number, 2), number, '2025-05-05' FROM numbers(10);
INSERT INTO 03701_sorted SELECT intDiv(number, 3) + 10, number, '2025-05-06' FROM numbers(9);
INSERT INTO 03701_sorted SELECT number + 50, number, '2025-05-07' FROM numbers(500);

SELECT '';

SELECT DISTINCT 'Sorted ORDER BY key LIMIT BY key: ' || replaceRegexpOne(trim(BOTH ' ' FROM explain), ' × \\d+$', '')
FROM (EXPLAIN PIPELINE SELECT key FROM 03701_sorted ORDER BY key LIMIT 1 BY key LIMIT 10)
WHERE explain LIKE '%LimitBy%Transform';

SELECT DISTINCT 'Sorted ORDER BY key DESC LIMIT BY key: ' || replaceRegexpOne(trim(BOTH ' ' FROM explain), ' × \\d+$', '')
FROM (EXPLAIN PIPELINE SELECT key FROM 03701_sorted ORDER BY key DESC LIMIT 1 BY key LIMIT 10)
WHERE explain LIKE '%LimitBy%Transform';

SELECT DISTINCT 'Sorted ORDER BY key, val LIMIT BY key: ' || replaceRegexpOne(trim(BOTH ' ' FROM explain), ' × \\d+$', '')
FROM (EXPLAIN PIPELINE SELECT key FROM 03701_sorted ORDER BY key, val LIMIT 1 BY key LIMIT 10)
WHERE explain LIKE '%LimitBy%Transform';

SELECT DISTINCT 'Sorted ORDER BY val LIMIT BY key: ' || replaceRegexpOne(trim(BOTH ' ' FROM explain), ' × \\d+$', '')
FROM (EXPLAIN PIPELINE SELECT key FROM 03701_sorted ORDER BY val LIMIT 1 BY key LIMIT 10)
WHERE explain LIKE '%LimitBy%Transform';

SELECT DISTINCT 'Sorted ORDER BY val, key LIMIT BY key: ' || replaceRegexpOne(trim(BOTH ' ' FROM explain), ' × \\d+$', '')
FROM (EXPLAIN PIPELINE SELECT key FROM 03701_sorted ORDER BY val, key LIMIT 1 BY key LIMIT 10)
WHERE explain LIKE '%LimitBy%Transform';

SELECT DISTINCT 'Sorted ORDER BY key LIMIT BY key, val: ' || replaceRegexpOne(trim(BOTH ' ' FROM explain), ' × \\d+$', '')
FROM (EXPLAIN PIPELINE SELECT key FROM 03701_sorted ORDER BY key LIMIT 1 BY key, val LIMIT 10)
WHERE explain LIKE '%LimitBy%Transform';

SELECT DISTINCT 'Sorted ORDER BY key, dt LIMIT BY key, val: ' || replaceRegexpOne(trim(BOTH ' ' FROM explain), ' × \\d+$', '')
FROM (EXPLAIN PIPELINE SELECT key FROM 03701_sorted ORDER BY key, dt LIMIT 1 BY key, val LIMIT 10)
WHERE explain LIKE '%LimitBy%Transform';

OPTIMIZE TABLE 03701_sorted FINAL;

-- For now, we intentionally do not use in order LIMIT BY for parallel replicas.
SELECT DISTINCT 'Sorted w/o ORDER BY: ' || replaceRegexpOne(trim(BOTH ' ' FROM explain), ' × \\d+$', '')
FROM (EXPLAIN PIPELINE SELECT key FROM 03701_sorted LIMIT 1 BY key LIMIT 10 SETTINGS enable_parallel_replicas = 0)
WHERE explain LIKE '%LimitBySortedStreamTransform%';

SELECT '';

SELECT '-- Sorted with LIMIT 1 BY';
SELECT key FROM 03701_sorted ORDER BY key LIMIT 1 BY key LIMIT 10;
SELECT '-- Sorted with LIMIT 2 BY';
SELECT key FROM 03701_sorted ORDER BY key LIMIT 2 BY key LIMIT 16;

DROP TABLE 03701_sorted;
