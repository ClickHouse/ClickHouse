-- A `SimpleAggregateFunction` whose argument is another `SimpleAggregateFunction` of `Bool` is stored as a `Bool`,
-- so it can store a byte other than 0 and 1. The implicit min-max index must keep the granules with such a byte.

SET use_skip_indexes_on_data_read = 0, use_query_condition_cache = 0, use_statistics_for_part_pruning = 0;

DROP TABLE IF EXISTS t_nested_saf_bool;

CREATE TABLE t_nested_saf_bool
(
    k UInt8,
    s SimpleAggregateFunction(sumWithOverflow, SimpleAggregateFunction(any, Bool)),
    a SimpleAggregateFunction(any, SimpleAggregateFunction(any, Bool)),
    m SimpleAggregateFunction(max, SimpleAggregateFunction(any, Bool)),
    n SimpleAggregateFunction(max, SimpleAggregateFunction(any, Nullable(Bool)))
)
ENGINE = MergeTree ORDER BY k
SETTINGS add_minmax_index_for_numeric_columns = 1, index_granularity = 1, auto_statistics_types = '';

INSERT INTO t_nested_saf_bool SELECT 1, toUInt8(2), toUInt8(2), toUInt8(2), toUInt8(2);
INSERT INTO t_nested_saf_bool VALUES (2, false, false, false, false);

SELECT toUInt8(s), toUInt8(a), toUInt8(m), toUInt8(n) FROM t_nested_saf_bool ORDER BY k;

SELECT sum(k) FROM t_nested_saf_bool WHERE s = 2;
SELECT sum(k) FROM t_nested_saf_bool WHERE s = 2 SETTINGS use_skip_indexes = 0;
SELECT sum(k) FROM t_nested_saf_bool WHERE a = 2;
SELECT sum(k) FROM t_nested_saf_bool WHERE a = 2 SETTINGS use_skip_indexes = 0;
SELECT sum(k) FROM t_nested_saf_bool WHERE m = 2;
SELECT sum(k) FROM t_nested_saf_bool WHERE m = 2 SETTINGS use_skip_indexes = 0;
SELECT sum(k) FROM t_nested_saf_bool WHERE n IN (true);
SELECT sum(k) FROM t_nested_saf_bool WHERE n IN (true) SETTINGS use_skip_indexes = 0;

SELECT sum(k) FROM t_nested_saf_bool WHERE s IN (true);
SELECT sum(k) FROM t_nested_saf_bool WHERE s IN (true) SETTINGS use_skip_indexes = 0;

-- Top-K reads the stored byte as well.
SELECT k FROM t_nested_saf_bool ORDER BY toUInt8(s) DESC LIMIT 1 SETTINGS use_skip_indexes_for_top_k = 1;

DROP TABLE t_nested_saf_bool;
