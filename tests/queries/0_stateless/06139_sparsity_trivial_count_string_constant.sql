-- A comparison of an integer column with a constant string reads the string as a number, so
-- `n != '0'` is `n != 0` and `count` is answered from the number of the defaults of the column,
-- like it is for the number. Such comparisons come from the LogsQL dialect, where a stream
-- filter `{n!=0}` compares with the text of the value.

SET optimize_trivial_count_query = 1;

DROP TABLE IF EXISTS t_sparsity_string_constant;

CREATE TABLE t_sparsity_string_constant
(
    id UInt64,
    u UInt32,
    i Int16,
    big Int64,
    s String
)
ENGINE = MergeTree ORDER BY id
SETTINGS
    ratio_of_defaults_for_sparse_serialization = 0.9,
    compute_exact_num_defaults_for_sparse_columns = 1;

INSERT INTO t_sparsity_string_constant
SELECT
    number,
    if(number % 20 = 0, number + 1, 0),
    if(number % 4 = 0, -1, 0),
    if(number % 5 = 0, 0, number),
    if(number % 10 = 0, '0', '')
FROM numbers(10000);

-- The count is the same as the scan gives.
SELECT 'u != "0"',           count() FROM t_sparsity_string_constant WHERE u != '0'    SETTINGS optimize_trivial_count_with_sparsity_filter = 1;
SELECT 'u != "0" scan',      count() FROM t_sparsity_string_constant WHERE u != '0'    SETTINGS optimize_trivial_count_with_sparsity_filter = 0;
SELECT 'u = "0"',            count() FROM t_sparsity_string_constant WHERE u = '0'     SETTINGS optimize_trivial_count_with_sparsity_filter = 1;
SELECT 'u = "0" scan',       count() FROM t_sparsity_string_constant WHERE u = '0'     SETTINGS optimize_trivial_count_with_sparsity_filter = 0;
SELECT '"0" != i',           count() FROM t_sparsity_string_constant WHERE '0' != i    SETTINGS optimize_trivial_count_with_sparsity_filter = 1;
SELECT '"0" != i scan',      count() FROM t_sparsity_string_constant WHERE '0' != i    SETTINGS optimize_trivial_count_with_sparsity_filter = 0;
SELECT 'big = "0"',          count() FROM t_sparsity_string_constant WHERE big = '0'   SETTINGS optimize_trivial_count_with_sparsity_filter = 1;
SELECT 'big = "0" scan',     count() FROM t_sparsity_string_constant WHERE big = '0'   SETTINGS optimize_trivial_count_with_sparsity_filter = 0;

-- Other spellings of zero that the type reads.
SELECT 'i != "-0"',          count() FROM t_sparsity_string_constant WHERE i != '-0'   SETTINGS optimize_trivial_count_with_sparsity_filter = 1;
SELECT 'i != "+00"',         count() FROM t_sparsity_string_constant WHERE i != '+00'  SETTINGS optimize_trivial_count_with_sparsity_filter = 1;

-- The count is not read from the table.
SELECT 'plan u != "0"',      countIf(explain LIKE '%Optimized trivial count with sparsity filter%') FROM (EXPLAIN SELECT count() FROM t_sparsity_string_constant WHERE u != '0'   SETTINGS optimize_trivial_count_with_sparsity_filter = 1);
SELECT 'plan u = "0"',       countIf(explain LIKE '%Optimized trivial count with sparsity filter%') FROM (EXPLAIN SELECT count() FROM t_sparsity_string_constant WHERE u = '0'    SETTINGS optimize_trivial_count_with_sparsity_filter = 1);
SELECT 'plan "0" != i',      countIf(explain LIKE '%Optimized trivial count with sparsity filter%') FROM (EXPLAIN SELECT count() FROM t_sparsity_string_constant WHERE '0' != i   SETTINGS optimize_trivial_count_with_sparsity_filter = 1);
SELECT 'plan big = "0"',     countIf(explain LIKE '%Optimized trivial count with sparsity filter%') FROM (EXPLAIN SELECT count() FROM t_sparsity_string_constant WHERE big = '0'  SETTINGS optimize_trivial_count_with_sparsity_filter = 1);
SELECT 'plan i != "-0"',     countIf(explain LIKE '%Optimized trivial count with sparsity filter%') FROM (EXPLAIN SELECT count() FROM t_sparsity_string_constant WHERE i != '-0'  SETTINGS optimize_trivial_count_with_sparsity_filter = 1);

-- A string that is another number is not the default: the table is read.
SELECT 'u != "1"',           count() FROM t_sparsity_string_constant WHERE u != '1'    SETTINGS optimize_trivial_count_with_sparsity_filter = 1;
SELECT 'plan u != "1"',      countIf(explain LIKE '%Optimized trivial count with sparsity filter%') FROM (EXPLAIN SELECT count() FROM t_sparsity_string_constant WHERE u != '1'   SETTINGS optimize_trivial_count_with_sparsity_filter = 1);

-- A number outside of the range of the type is equal to no value of it.
SELECT 'u != "-1"',          count() FROM t_sparsity_string_constant WHERE u != '-1'   SETTINGS optimize_trivial_count_with_sparsity_filter = 1;
SELECT 'i = "99999999"',     count() FROM t_sparsity_string_constant WHERE i = '99999999' SETTINGS optimize_trivial_count_with_sparsity_filter = 1;

-- A string that the type does not read is still an error, not a count.
SELECT count() FROM t_sparsity_string_constant WHERE u != '0.0' SETTINGS optimize_trivial_count_with_sparsity_filter = 1; -- { serverError TYPE_MISMATCH }
SELECT count() FROM t_sparsity_string_constant WHERE u != ''    SETTINGS optimize_trivial_count_with_sparsity_filter = 1; -- { serverError TYPE_MISMATCH }

-- A string column is compared as a string: '0' is not its default.
SELECT 's != "0"',           count() FROM t_sparsity_string_constant WHERE s != '0'    SETTINGS optimize_trivial_count_with_sparsity_filter = 1;
SELECT 'plan s != "0"',      countIf(explain LIKE '%Optimized trivial count with sparsity filter%') FROM (EXPLAIN SELECT count() FROM t_sparsity_string_constant WHERE s != '0'   SETTINGS optimize_trivial_count_with_sparsity_filter = 1);

DROP TABLE t_sparsity_string_constant;
