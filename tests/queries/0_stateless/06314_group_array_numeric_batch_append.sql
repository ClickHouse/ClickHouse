-- Numeric groupArray appends a whole range of rows to a state at once and reserves the result for a whole batch.
-- Every check compares with an array built independently of groupArray. The order in which the rows of the table are
-- read depends on randomized settings, so the arrays aggregated from it are compared sorted.

DROP TABLE IF EXISTS t_group_array_batch;
DROP TABLE IF EXISTS t_group_array_batch_sparse;

-- Key k has k + 1 rows, v is a running number, so the values of key k are range(k * (k + 1) / 2, (k + 1) * (k + 2) / 2).
CREATE TABLE t_group_array_batch (k UInt32, v UInt64) ENGINE = MergeTree ORDER BY (k, v);
INSERT INTO t_group_array_batch SELECT k, intDiv(k * (k + 1), 2) + j FROM (SELECT number AS k, range(number + 1) AS r FROM numbers(200)) ARRAY JOIN r AS j;
OPTIMIZE TABLE t_group_array_batch FINAL;

SELECT 'in order, small blocks';
SELECT count(), countIf(arraySort(a8) = arraySort(e8)), countIf(arraySort(a16) = arraySort(e16)), countIf(arraySort(a32) = arraySort(e32)), countIf(arraySort(a64) = arraySort(e64)), countIf(arraySort(a128) = arraySort(e128)), countIf(arraySort(a256) = arraySort(e256)), countIf(arraySort(a512) = arraySort(e512))
FROM
(
    SELECT k, range(intDiv(k * (k + 1), 2), intDiv((k + 1) * (k + 2), 2)) AS e,
        groupArray(toUInt8(v)) AS a8, arrayMap(x -> toUInt8(x), e) AS e8,
        groupArray(toInt16(v)) AS a16, arrayMap(x -> toInt16(x), e) AS e16,
        groupArray(toFloat32(v)) AS a32, arrayMap(x -> toFloat32(x), e) AS e32,
        groupArray(toFloat64(v)) AS a64, arrayMap(x -> toFloat64(x), e) AS e64,
        groupArray(toUInt128(v)) AS a128, arrayMap(x -> toUInt128(x), e) AS e128,
        groupArray(toInt256(v)) AS a256, arrayMap(x -> toInt256(x), e) AS e256,
        groupArray(CAST(v AS UInt512)) AS a512, arrayMap(x -> CAST(x AS UInt512), e) AS e512
    FROM t_group_array_batch GROUP BY k
)
SETTINGS optimize_aggregation_in_order = 1, max_threads = 1, max_block_size = 7;

SELECT 'in order';
SELECT count(), countIf(arraySort(a) = range(intDiv(k * (k + 1), 2), intDiv((k + 1) * (k + 2), 2)))
FROM (SELECT k, groupArray(v) AS a FROM t_group_array_batch GROUP BY k)
SETTINGS optimize_aggregation_in_order = 1, max_threads = 1;

SELECT 'in order, -Array, small blocks';
SELECT count(), countIf(arraySort(aa) = arrayFlatten(arrayMap(x -> [x, x], range(intDiv(k * (k + 1), 2), intDiv((k + 1) * (k + 2), 2)))))
FROM (SELECT k, groupArrayArray([v, v]) AS aa FROM t_group_array_batch GROUP BY k)
SETTINGS optimize_aggregation_in_order = 1, max_threads = 1, max_block_size = 7;

-- Several result batches.
SELECT 'hash';
SELECT count(),
    countIf(arraySort(a) = e),
    countIf(length(a5) = least(5, k + 1) AND hasAll(e, a5)),
    countIf(length(l5) = least(5, k + 1) AND hasAll(e, l5))
FROM
(
    SELECT k, range(intDiv(k * (k + 1), 2), intDiv((k + 1) * (k + 2), 2)) AS e,
        groupArray(v) AS a, groupArray(5)(v) AS a5, groupArrayLast(5)(v) AS l5
    FROM t_group_array_batch GROUP BY k
)
SETTINGS optimize_aggregation_in_order = 0, max_threads = 1, max_block_size = 50;

SELECT 'no key';
SELECT groupArray(number) = range(100000) FROM numbers(100000) SETTINGS max_threads = 1, max_block_size = 1000;
SELECT groupArray(toUInt16(7)) = arrayWithConstant(100000, toUInt16(7)) FROM numbers(100000) SETTINGS max_threads = 1, max_block_size = 1000;

SELECT 'window';
SELECT count(), countIf(w = range(intDiv(k * (k + 1), 2), intDiv((k + 1) * (k + 2), 2)))
FROM
(
    SELECT k, v, groupArray(v) OVER (PARTITION BY k ORDER BY v ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS w
    FROM t_group_array_batch
)
WHERE v = intDiv((k + 1) * (k + 2), 2) - 1
SETTINGS max_threads = 1, max_block_size = 7;

-- A sparse argument: the non-default values and the defaults are added separately.
SELECT 'sparse';
CREATE TABLE t_group_array_batch_sparse (k UInt32, s UInt64) ENGINE = MergeTree ORDER BY k
SETTINGS ratio_of_defaults_for_sparse_serialization = 0.5, compute_exact_num_defaults_for_sparse_columns = 1;
INSERT INTO t_group_array_batch_sparse SELECT number, if(number % 10 = 0, number, 0) FROM numbers(10000);
OPTIMIZE TABLE t_group_array_batch_sparse FINAL;
SELECT DISTINCT serialization_kind FROM system.parts_columns WHERE database = currentDatabase() AND table = 't_group_array_batch_sparse' AND column = 's' AND active;
SELECT arraySort(groupArray(s)) = arraySort(arrayMap(x -> if(x % 10 = 0, x, 0), range(10000))) FROM t_group_array_batch_sparse SETTINGS max_threads = 1, max_block_size = 1000;

DROP TABLE t_group_array_batch;
DROP TABLE t_group_array_batch_sparse;
