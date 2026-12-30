-- Index analysis drops `materialize`, so a function can get constant arguments there and throw,
-- although the query evaluates it only behind another condition, or not at all.

-- The granule counts depend on the direction of the sorting key.
SET force_primary_key_reverse_order = 0;

DROP TABLE IF EXISTS t;
CREATE TABLE t (id UInt64, v UInt64, s String, INDEX idx_v v TYPE set(0) GRANULARITY 1)
ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 1;
INSERT INTO t SELECT number, number, toString(number) FROM numbers(10);

SELECT 'indexHint', count() FROM t WHERE indexHint(assumeNotNull(materialize([NULL])[1]));
SELECT 'indexHint', count() FROM t WHERE indexHint(intDiv(materialize(1), 0));

SELECT 'key', count() FROM t WHERE id >= 3 AND (id < 100 OR toUInt32(materialize('abc')) = 1);
SELECT 'negated', count() FROM t WHERE id >= 3 AND (id < 100 OR NOT (materialize('abc') LIKE '%\\'));
SELECT 'set index', count() FROM t WHERE v = 3 AND (v < 100 OR toUInt32(materialize('abc')) = 1);
SELECT 'virtual column', count() FROM t WHERE _partition_id != 'x' AND id > 100 AND toUInt32(materialize('abc')) = 1;
SELECT 'numbers', count() FROM numbers(10) WHERE number >= 3 AND (number < 100 OR toUInt32(materialize('abc')) = 1);

-- `UNION ALL` adds `materialize` to a constant column.
SELECT 'UNION ALL', count()
FROM (SELECT 'number' AS kind, s FROM t UNION ALL SELECT 'text' AS kind, 'abc' AS s FROM t)
WHERE kind = 'text' OR toUInt32(s) > 5;

-- The rest of the filter is still used.
SELECT 'granules', count() > 0 FROM (EXPLAIN indexes = 1 SELECT * FROM t WHERE id = 3 AND (id < 100 OR toUInt32(materialize('abc')) = 1))
WHERE explain LIKE '%Granules: 2/10%';
SELECT 'granules', count() > 0 FROM (EXPLAIN indexes = 1 SELECT * FROM t WHERE id = materialize(3))
WHERE explain LIKE '%Granules: 2/10%';

-- A function that the query does evaluate still throws.
SELECT count() FROM t WHERE toUInt32(materialize('abc')) = 1; -- { serverError CANNOT_PARSE_TEXT }

DROP TABLE t;
