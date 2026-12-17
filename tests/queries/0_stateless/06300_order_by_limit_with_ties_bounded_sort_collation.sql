-- Tags: no-fasttest
-- Reason: COLLATE needs ICU
-- the bounded sort below limit with ties keeps the rows that a collation ties

DROP TABLE IF EXISTS t;
CREATE TABLE t (s String, n UInt32) ENGINE = MergeTree ORDER BY tuple();
SYSTEM STOP MERGES t;
INSERT INTO t SELECT concat(if(number % 2 = 0, 'B', 'a'), toString(number % 5000)), number FROM numbers(20000);
INSERT INTO t SELECT concat(if(number % 2 = 0, 'b', 'A'), toString(number % 5000)), number FROM numbers(20000);

SELECT 'case sensitive', count(), (count(), sum(cityHash64(s))) = (SELECT (count(), sum(cityHash64(s))) FROM (SELECT s, rank() OVER (ORDER BY s COLLATE 'en') AS r FROM t) WHERE r <= 30)
FROM (SELECT s FROM t ORDER BY s COLLATE 'en' LIMIT 30 WITH TIES) SETTINGS max_block_size = 3000;

SELECT 'large limit', count(), (count(), sum(cityHash64(s))) = (SELECT (count(), sum(cityHash64(s))) FROM (SELECT s, rank() OVER (ORDER BY s COLLATE 'en') AS r FROM t) WHERE r <= 1998)
FROM (SELECT s FROM t ORDER BY s COLLATE 'en' LIMIT 1998 WITH TIES) SETTINGS max_block_size = 3000, max_threads = 1;

-- 'a1' and 'A1' tie in the sort but not in the limit, so only the rows before the last group are certain
SELECT 'case insensitive', count() >= 30, countIf(lower(s) IN ('a1', 'a1001', 'a1003')), countIf(lower(s) NOT IN ('a1', 'a1001', 'a1003', 'a1005')) FROM (SELECT s FROM t ORDER BY s COLLATE 'en-u-ks-level2' LIMIT 30 WITH TIES) SETTINGS max_block_size = 3000;

DROP TABLE t;
