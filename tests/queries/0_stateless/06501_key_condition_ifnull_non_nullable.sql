-- `ifNull(x, y)` is `x` when `x` cannot be `NULL`, whatever `y` is, so the index analysis uses `x` even if `y` is not a constant.
-- The filter of the parallel replicas with a custom key sent to a remote shard has this form, with `throwIf` as the fallback.

DROP TABLE IF EXISTS t_ifnull_key;
CREATE TABLE t_ifnull_key (x UInt32, n Nullable(UInt32)) ENGINE = MergeTree PARTITION BY positiveModulo(x, 3) ORDER BY x
    SETTINGS index_granularity = 10, add_minmax_index_for_numeric_columns = 0;
INSERT INTO t_ifnull_key SELECT number, number FROM numbers(300);

SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1
    SELECT sum(n) FROM t_ifnull_key WHERE ifNull(positiveModulo(x, 3) = 1, throwIf(isNull(positiveModulo(x, 3) = 1), 'NULL key')))
WHERE explain LIKE '%Partition%' OR explain LIKE '%PrimaryKey%' OR explain LIKE '%Granules:%';
SELECT sum(n) FROM t_ifnull_key WHERE ifNull(positiveModulo(x, 3) = 1, throwIf(isNull(positiveModulo(x, 3) = 1), 'NULL key'));

SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1
    SELECT sum(n) FROM t_ifnull_key WHERE NOT ifNull(positiveModulo(x, 3) = 1, throwIf(isNull(positiveModulo(x, 3) = 1), 'NULL key')))
WHERE explain LIKE '%Partition%' OR explain LIKE '%PrimaryKey%' OR explain LIKE '%Granules:%';
SELECT sum(n) FROM t_ifnull_key WHERE NOT ifNull(positiveModulo(x, 3) = 1, throwIf(isNull(positiveModulo(x, 3) = 1), 'NULL key'));

-- A truthy constant fallback as well: it is never used.
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1
    SELECT sum(n) FROM t_ifnull_key WHERE ifNull(positiveModulo(x, 3) = 1, 1))
WHERE explain LIKE '%Partition%' OR explain LIKE '%PrimaryKey%' OR explain LIKE '%Granules:%';
SELECT sum(n) FROM t_ifnull_key WHERE ifNull(positiveModulo(x, 3) = 1, 1);

-- In a value position, `ifNull` is removed below the leaf (see `extractAtomFromTree`).
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1
    SELECT sum(n) FROM t_ifnull_key WHERE ifNull(x, throwIf(x = 1000, 'unreachable')) < 25)
WHERE explain LIKE '%Partition%' OR explain LIKE '%PrimaryKey%' OR explain LIKE '%Granules:%';
SELECT sum(n) FROM t_ifnull_key WHERE ifNull(x, throwIf(x = 1000, 'unreachable')) < 25;

-- A nullable first argument is not removed: its `NULL` is replaced by the fallback.
SELECT sum(x) FROM t_ifnull_key WHERE ifNull(nullIf(x, 7), 7) = 7;

DROP TABLE t_ifnull_key;
