-- A `SimpleAggregateFunction` of a `Bool` argument is stored as a `Bool` even when its function returns `UInt8`
-- (`sumWithOverflow`, `groupBitAnd`, `groupBitOr`, `groupBitXor`), so it can store a byte other than 0 and 1.
-- The implicit min-max index must keep the granules with such a byte.

SET use_skip_indexes_on_data_read = 0, use_query_condition_cache = 0, use_statistics_for_part_pruning = 0;

DROP TABLE IF EXISTS t_bool_saf;

CREATE TABLE t_bool_saf
(
    k UInt8,
    s SimpleAggregateFunction(sumWithOverflow, Bool),
    a SimpleAggregateFunction(groupBitAnd, Bool),
    o SimpleAggregateFunction(groupBitOr, Bool),
    x SimpleAggregateFunction(groupBitXor, Bool)
)
ENGINE = MergeTree ORDER BY k
SETTINGS add_minmax_index_for_numeric_columns = 1, index_granularity = 1, auto_statistics_types = '';

INSERT INTO t_bool_saf SELECT 1, toUInt8(2), toUInt8(2), toUInt8(2), toUInt8(2);
INSERT INTO t_bool_saf VALUES (2, false, false, false, false);

SELECT toUInt8(s), toUInt8(a), toUInt8(o), toUInt8(x) FROM t_bool_saf ORDER BY k;

SELECT sum(k) FROM t_bool_saf WHERE s = 2;
SELECT sum(k) FROM t_bool_saf WHERE s = 2 SETTINGS use_skip_indexes = 0;
SELECT sum(k) FROM t_bool_saf WHERE a = 2;
SELECT sum(k) FROM t_bool_saf WHERE a = 2 SETTINGS use_skip_indexes = 0;
SELECT sum(k) FROM t_bool_saf WHERE o = 2;
SELECT sum(k) FROM t_bool_saf WHERE o = 2 SETTINGS use_skip_indexes = 0;
SELECT sum(k) FROM t_bool_saf WHERE x = 2;
SELECT sum(k) FROM t_bool_saf WHERE x = 2 SETTINGS use_skip_indexes = 0;

SELECT sum(k) FROM t_bool_saf WHERE toUInt8(s) = 2;
SELECT sum(k) FROM t_bool_saf WHERE toUInt8(s) = 2 SETTINGS use_skip_indexes = 0;
SELECT sum(k) FROM t_bool_saf WHERE s IN (true);
SELECT sum(k) FROM t_bool_saf WHERE s IN (true) SETTINGS use_skip_indexes = 0;

DROP TABLE t_bool_saf;
