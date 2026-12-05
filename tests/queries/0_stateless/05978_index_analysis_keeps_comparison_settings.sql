-- A comparison keeps the settings of the query it is written in when a skip index evaluates it for a view or a subquery with other settings.

SET session_timezone = 'UTC';
SET use_query_condition_cache = 0;
SET use_statistics_for_part_pruning = 0;
-- The per-granule path checks a granule with `KeyCondition` first, which reads the literal with the basic parser (#120113).
SET secondary_indices_enable_bulk_filtering = 1;
-- With plan-based parallel replicas a remote replica applies the outer filter with the view's settings.
SET parallel_replicas_plan_based = 0;

DROP VIEW IF EXISTS v_basic;
DROP TABLE IF EXISTS t_set;

CREATE TABLE t_set (id UInt64, d Nullable(DateTime('UTC')), INDEX s d TYPE set(0) GRANULARITY 1)
ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 1;

-- '20260102' is 2026-01-02 00:00:00 for 'best_effort' and the Unix timestamp 20260102 for 'basic'.
INSERT INTO t_set VALUES (1, '1970-08-23 11:48:22'), (2, '2026-01-02 00:00:00');

CREATE VIEW v_basic AS SELECT * FROM t_set SETTINGS cast_string_to_date_time_mode = 'basic';

SET cast_string_to_date_time_mode = 'best_effort';

SELECT 'equals', count() FROM v_basic WHERE d = '20260102';
SELECT 'constant first', count() FROM v_basic WHERE '20260102' = d;
SELECT 'notEquals', count() FROM v_basic WHERE d != '20260102';
SELECT 'less', count() FROM v_basic WHERE d < '20260102';
SELECT 'not equals', count() FROM v_basic WHERE NOT (d = '20260102');
SELECT 'coalesce', count() FROM v_basic WHERE coalesce(d, toDateTime(0, 'UTC')) < '20260102'
    SETTINGS allow_key_condition_coalesce_rewrite = 1, use_skip_indexes_for_disjunctions = 1;
SELECT 'not coalesce', count() FROM v_basic WHERE NOT (coalesce(d, toDateTime(0, 'UTC')) = '20260102');
SELECT 'subquery', count() FROM (SELECT * FROM t_set SETTINGS cast_string_to_date_time_mode = 'best_effort')
    WHERE d = '20260102' SETTINGS cast_string_to_date_time_mode = 'basic';

-- Comparisons of `Variant` and `Dynamic` values go through their own adaptors.
SET allow_suspicious_variant_types = 1;
DROP VIEW IF EXISTS v_variant_basic;
DROP TABLE IF EXISTS t_variant;
CREATE TABLE t_variant (id UInt64, v Variant(DateTime('UTC'), UInt64), x Dynamic, INDEX sv v TYPE set(0) GRANULARITY 1, INDEX sx x TYPE set(0) GRANULARITY 1)
ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 1;
INSERT INTO t_variant SELECT id, d::DateTime('UTC'), d::DateTime('UTC') FROM t_set;
CREATE VIEW v_variant_basic AS SELECT * FROM t_variant SETTINGS cast_string_to_date_time_mode = 'basic';
SELECT 'variant equals', count() FROM v_variant_basic WHERE v = '20260102';
SELECT 'variant not equals', count() FROM v_variant_basic WHERE NOT (v = '20260102');
SELECT 'dynamic equals', count() FROM v_variant_basic WHERE x = '20260102';
SELECT 'dynamic not equals', count() FROM v_variant_basic WHERE NOT (x = '20260102');

-- The query does not check decimal overflow, the view does.
DROP VIEW IF EXISTS v_decimal_checked;
DROP TABLE IF EXISTS t_decimal;
CREATE TABLE t_decimal (id UInt64, d Decimal(38, 30), INDEX s d TYPE set(0) GRANULARITY 1)
ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 1;
INSERT INTO t_decimal VALUES (1, 1);
CREATE VIEW v_decimal_checked AS SELECT * FROM t_decimal SETTINGS decimal_check_overflow = 1;
SET decimal_check_overflow = 0;
SELECT 'isNotDistinctFrom',
    (SELECT count() FROM v_decimal_checked WHERE coalesce(d, toDecimal128(0, 30)) <=> toDecimal128('316912650057057350374175801345', 0)
        SETTINGS allow_key_condition_coalesce_rewrite = 1, use_skip_indexes_for_disjunctions = 1)
  = (SELECT count() FROM v_decimal_checked WHERE coalesce(d, toDecimal128(0, 30)) <=> toDecimal128('316912650057057350374175801345', 0)
        SETTINGS use_skip_indexes = 0);
SET decimal_check_overflow = 1;

-- The index still skips the granule that does not match.
SELECT replaceRegexpOne(explain, '^[│└├─ ]+', '') FROM (EXPLAIN indexes = 1 SELECT count() FROM v_basic WHERE d = '20260102' SETTINGS use_skip_indexes_on_data_read = 0)
WHERE explain ILIKE '%Name: s%' OR explain ILIKE '%Granules: 1/2%';

-- `coalesce(a, b) <=> c` is still split into per-column conditions, so the minmax indexes skip granules.
DROP TABLE IF EXISTS t_null_safe;
CREATE TABLE t_null_safe (id UInt64, a Nullable(Int64), b Int64, INDEX ia a TYPE minmax GRANULARITY 1, INDEX ib b TYPE minmax GRANULARITY 1)
ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 10, index_granularity_bytes = '10Mi';
INSERT INTO t_null_safe SELECT number, if(number % 2, NULL, number), number FROM numbers(1000);
SELECT 'isNotDistinctFrom skips granules', countIf(toUInt64(extract(explain, 'Granules: (\\d+)/')) < toUInt64(extract(explain, 'Granules: \\d+/(\\d+)'))) > 0
FROM (EXPLAIN indexes = 1 SELECT id FROM t_null_safe WHERE coalesce(a, b) <=> 505
    SETTINGS allow_key_condition_coalesce_rewrite = 1, use_skip_indexes_for_disjunctions = 1, use_skip_indexes_on_data_read = 0)
WHERE explain ILIKE '%Granules: %/%';

DROP TABLE t_null_safe;
DROP VIEW v_decimal_checked;
DROP TABLE t_decimal;
DROP VIEW v_variant_basic;
DROP TABLE t_variant;
DROP VIEW v_basic;
DROP TABLE t_set;
