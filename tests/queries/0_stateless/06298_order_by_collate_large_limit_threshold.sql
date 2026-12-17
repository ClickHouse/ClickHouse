-- Tags: no-fasttest
-- Reason: COLLATE needs ICU
-- the threshold filter of a partial sort compared bytes and dropped rows that the collation puts first

DROP TABLE IF EXISTS t;
CREATE TABLE t (s String) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t SELECT concat(if(number < 20000, 'B', 'a'), toString(number)) FROM numbers(40000);

SELECT count(), countIf(s LIKE 'a%') FROM (SELECT s FROM t ORDER BY s COLLATE 'en' LIMIT 1500)
SETTINGS max_threads = 1, max_block_size = 2000;

DROP TABLE t;
