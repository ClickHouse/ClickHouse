-- Tags: no-parallel, no-release, no-random-detach
-- Tag no-parallel: Messes with internal cache
-- Tag release: Checks fields in system.query_condition_cache which are not available in release builds
-- Tag no-random-detach: with the table reattached, the cache does not hold the single entry the test expects (fails in 32 of 113 reruns)

-- Tests system table 'system.query_condition_cache'

DROP TABLE IF EXISTS tab;

CREATE TABLE tab (a Int64, b Int64) ENGINE = MergeTree ORDER BY a;
INSERT INTO tab SELECT number, number FROM numbers(1_000_000); -- 1 mio rows sounds like a lot but the QCC doesn't cache anything if there is less data

SELECT '--- with move to PREWHERE';
SET optimize_move_to_prewhere = true;

SYSTEM CLEAR QUERY CONDITION CACHE;

SELECT 'Expect one entry in the cache after the first query.';
SELECT count(*) FROM tab WHERE b = 10_000 SETTINGS use_query_condition_cache = true FORMAT Null;
SELECT count(*) FROM system.query_condition_cache;

SELECT 'If the same query runs again, the cache still contains just a single entry.';
SELECT count(*) FROM tab WHERE b = 10_000 SETTINGS use_query_condition_cache = true FORMAT Null;
SELECT count(*) FROM system.query_condition_cache;

SELECT '--- without move to PREWHERE';
SET optimize_move_to_prewhere = false;

SYSTEM CLEAR QUERY CONDITION CACHE;

SELECT 'Expect one entry in the cache after the first query.';
SELECT count(*) FROM tab WHERE b = 10_000 SETTINGS use_query_condition_cache = true FORMAT Null;
SELECT count(*) FROM system.query_condition_cache;

SELECT 'If the same query runs again, the cache still contains just a single entry.';
SELECT count(*) FROM tab WHERE b = 10_000 SETTINGS use_query_condition_cache = true FORMAT Null;
SELECT count(*) FROM system.query_condition_cache;

DROP TABLE tab;
