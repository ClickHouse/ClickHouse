-- Tags: no-parallel, no-release, no-random-detach
-- Tag no-parallel: Messes with internal cache
-- Tag release: Checks fields in system.query_condition_cache which are not available in release builds
-- Tag no-random-detach: with the table reattached, the cache does not hold the single entry the test expects (fails in 42 of 221 reruns)

-- Tests that SYSTEM CLEAR QUERY CONDITION CACHE works

-- (it's silly to use what will be tested below but we have to assume other tests cluttered the query cache)
SYSTEM CLEAR QUERY CONDITION CACHE;

DROP TABLE IF EXISTS tab;
CREATE TABLE tab (a Int64, b Int64) ENGINE = MergeTree ORDER BY a;
INSERT INTO tab SELECT number, number FROM numbers(1_000_000); -- 1 mio rows sounds like a lot but the QCC doesn't cache anything if there is less data

SELECT count(*) FROM tab WHERE b = 10_000 SETTINGS use_query_condition_cache = true FORMAT Null;

SELECT 'Expect a single entry in the cache';
SELECT count(*) FROM system.query_condition_cache;

SYSTEM CLEAR QUERY CONDITION CACHE;

SELECT 'Expect empty cache after DROP CACHE';
SELECT count(*) FROM system.query_condition_cache;

DROP TABLE tab;
