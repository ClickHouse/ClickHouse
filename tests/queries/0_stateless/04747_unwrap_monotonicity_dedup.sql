-- Tags: no-random-merge-tree-settings
-- no-random-merge-tree-settings: the week and date assertions read exact granule counts, which
-- `index_granularity` randomization moves.

-- `negate`, the week transforms and the date transforms strip `LowCardinality` and `Nullable` from
-- the key type before they decide monotonicity. Without the `Nullable` strip the key is not seen as
-- a number or a date, and the pruning below is lost. The `answers` rows compare with a `Log` oracle.
SET allow_suspicious_low_cardinality_types = 1;

DROP TABLE IF EXISTS t_neg_null_04747;
DROP TABLE IF EXISTS t_mem_null_04747;
CREATE TABLE t_neg_null_04747 (a Nullable(Int64)) ENGINE = MergeTree ORDER BY a SETTINGS index_granularity = 1, allow_nullable_key = 1;
CREATE TABLE t_mem_null_04747 (a Nullable(Int64)) ENGINE = Log;
INSERT INTO t_neg_null_04747 SELECT if(number % 10 = 0, NULL, number * 100) FROM numbers(100);
INSERT INTO t_mem_null_04747 SELECT if(number % 10 = 0, NULL, number * 100) FROM numbers(100);
SELECT 'negate Nullable prunes', count() > 0 FROM (EXPLAIN indexes = 1 SELECT count() FROM t_neg_null_04747 WHERE negate(a) = toInt64(-5500)) WHERE explain ILIKE '%Granules: %/100%' AND explain NOT ILIKE '%Granules: 100/100%';
SELECT 'negate Nullable answers', (SELECT count() FROM t_neg_null_04747 WHERE negate(a) = toInt64(-5500)) AS keyed, (SELECT count() FROM t_mem_null_04747 WHERE negate(a) = toInt64(-5500)) AS oracle;

DROP TABLE IF EXISTS t_week_lcn_04747;
DROP TABLE IF EXISTS t_week_memn_04747;
CREATE TABLE t_week_lcn_04747 (a LowCardinality(Nullable(Date))) ENGINE = MergeTree ORDER BY a SETTINGS index_granularity = 1, allow_nullable_key = 1;
CREATE TABLE t_week_memn_04747 (a LowCardinality(Nullable(Date))) ENGINE = Log;
INSERT INTO t_week_lcn_04747 SELECT toDate('2020-01-01') + number FROM numbers(100);
INSERT INTO t_week_memn_04747 SELECT toDate('2020-01-01') + number FROM numbers(100);

-- Week transforms: `toDayOfWeek` has a non-trivial factor transform.
SELECT 'toDayOfWeek LC(Nullable(Date)) prunes', count() > 0 FROM (EXPLAIN indexes = 1 SELECT count() FROM t_week_lcn_04747 WHERE toDayOfWeek(a) >= 3) WHERE explain ILIKE '%Granules: 86/100%';
SELECT 'toDayOfWeek LC(Nullable(Date)) answers', (SELECT count() FROM t_week_lcn_04747 WHERE toDayOfWeek(a) >= 3) AS keyed, (SELECT count() FROM t_week_memn_04747 WHERE toDayOfWeek(a) >= 3) AS oracle;

-- Date transforms: `toMonth` likewise.
SELECT 'toMonth LC(Nullable(Date)) prunes', count() > 0 FROM (EXPLAIN indexes = 1 SELECT count() FROM t_week_lcn_04747 WHERE toMonth(a) = 2) WHERE explain ILIKE '%Granules: 30/100%';
SELECT 'toMonth LC(Nullable(Date)) answers', (SELECT count() FROM t_week_lcn_04747 WHERE toMonth(a) = 2) AS keyed, (SELECT count() FROM t_week_memn_04747 WHERE toMonth(a) = 2) AS oracle;

DROP TABLE t_neg_null_04747;
DROP TABLE t_mem_null_04747;
DROP TABLE t_week_lcn_04747;
DROP TABLE t_week_memn_04747;
