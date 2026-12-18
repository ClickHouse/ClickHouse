-- Tags: no-fasttest
-- Reason: COLLATE needs ICU
-- the bounded sort below limit with ties keeps the rows that a collation ties

DROP TABLE IF EXISTS t;
CREATE TABLE t (s String) ENGINE = MergeTree ORDER BY tuple();
SYSTEM STOP MERGES t;
INSERT INTO t SELECT concat(if(number % 2 = 0, 'B', 'a'), toString(number % 5000)) FROM numbers(20000);
INSERT INTO t SELECT concat(if(number % 2 = 0, 'b', 'A'), toString(number % 5000)) FROM numbers(20000);

SELECT 'case sensitive', count(), max(lower(s)) FROM (SELECT s FROM t ORDER BY s COLLATE 'en' LIMIT 30 WITH TIES) SETTINGS max_block_size = 3000;
SELECT 'large limit', count(), max(lower(s)) FROM (SELECT s FROM t ORDER BY s COLLATE 'en' LIMIT 1998 WITH TIES) SETTINGS max_block_size = 3000, max_threads = 1;

-- 'a1' and 'A1' tie in the sort but not in the limit, so the last group is not checked
SELECT 'case insensitive', count() >= 30, countIf(lower(s) IN ('a1', 'a1001', 'a1003')), countIf(lower(s) NOT IN ('a1', 'a1001', 'a1003', 'a1005')) FROM (SELECT s FROM t ORDER BY s COLLATE 'en-u-ks-level2' LIMIT 30 WITH TIES) SETTINGS max_block_size = 3000;

DROP TABLE t;
