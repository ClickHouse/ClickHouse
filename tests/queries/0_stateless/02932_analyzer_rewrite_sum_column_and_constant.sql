SET optimize_arithmetic_operations_in_aggregate_functions=1;
SET optimize_syntax_fuse_functions=0;
SET optimize_normalize_count_variants=0;

-- { echoOn }
Select sum(number + 1) from numbers(10);
Select sum(1 + number) from numbers(10);
Select sum(number - 1) from numbers(10);
Select sum(1 - number) from numbers(10);
EXPLAIN QUERY TREE (Select sum(number + 1) from numbers(10));
EXPLAIN QUERY TREE (Select sum(1 + number) from numbers(10));
EXPLAIN QUERY TREE (Select sum(number - 1) from numbers(10));
EXPLAIN QUERY TREE (Select sum(1 - number) from numbers(10));

WITH 1::Nullable(UInt64) as my_literal Select sum(number + my_literal) from numbers(0);
WITH 1::Nullable(UInt64) as my_literal Select sum(number) + my_literal * count() from numbers(0);
EXPLAIN QUERY TREE (WITH 1::Nullable(UInt64) as my_literal Select sum(number + my_literal) from numbers(0));
EXPLAIN QUERY TREE (WITH 1::Nullable(UInt64) as my_literal Select sum(number) + my_literal * count() from numbers(0));
-- { echoOff }

DROP TABLE IF EXISTS test_table;

CREATE TABLE test_table
(
    uint64 UInt64,
    float64 Float64,
    decimal32 Decimal32(5),
) ENGINE=MergeTree ORDER BY uint64;

-- Use Float64 numbers divisible by 1/16 (or some other small power of two), so that their sum doesn't depend on summation order.
INSERT INTO test_table VALUES (1, 1.125, 1.11);
INSERT INTO test_table VALUES (2, 2.250, 2.22);
INSERT INTO test_table VALUES (3, 3.375, 3.33);
INSERT INTO test_table VALUES (4, 4.500, 4.44);
INSERT INTO test_table VALUES (5, 5.625, 5.55);

-- { echoOn }
SELECT sum(uint64 + 1 AS i) from test_table where i > 0;
SELECT sum(uint64 + 1) AS j from test_table having j > 0;
SELECT sum(uint64 + 1 AS i) j from test_table where i > 0 having j > 0;
SELECT sum((uint64 AS m) + (1 AS n)) j from test_table where m > 0 and n > 0 having j > 0;
SELECT sum(((uint64 AS m) + (1 AS n)) AS i) j from test_table where m > 0 and n > 0 and i > 0 having j > 0;
EXPLAIN QUERY TREE (SELECT sum(uint64 + 1 AS i) from test_table where i > 0);
EXPLAIN QUERY TREE (SELECT sum(uint64 + 1) AS j from test_table having j > 0);
EXPLAIN QUERY TREE (SELECT sum(uint64 + 1 AS i) j from test_table where i > 0 having j > 0);
EXPLAIN QUERY TREE (SELECT sum((uint64 AS m) + (1 AS n)) j from test_table where m > 0 and n > 0 having j > 0);
EXPLAIN QUERY TREE (SELECT sum(((uint64 AS m) + (1 AS n)) AS i) j from test_table where m > 0 and n > 0 and i > 0 having j > 0);

SELECT sum(1 + uint64 AS i) from test_table where i > 0;
SELECT sum(1 + uint64) AS j from test_table having j > 0;
SELECT sum(1 + uint64 AS i) j from test_table where i > 0 having j > 0;
SELECT sum((1 AS m) + (uint64 AS n)) j from test_table where m > 0 and n > 0 having j > 0;
SELECT sum(((1 AS m) + (uint64 AS n)) AS i) j from test_table where m > 0 and n > 0 and i > 0 having j > 0;
EXPLAIN QUERY TREE (SELECT sum(1 + uint64 AS i) from test_table where i > 0);
EXPLAIN QUERY TREE (SELECT sum(1 + uint64) AS j from test_table having j > 0);
EXPLAIN QUERY TREE (SELECT sum(1 + uint64 AS i) j from test_table where i > 0 having j > 0);
EXPLAIN QUERY TREE (SELECT sum((1 AS m) + (uint64 AS n)) j from test_table where m > 0 and n > 0 having j > 0);
EXPLAIN QUERY TREE (SELECT sum(((1 AS m) + (uint64 AS n)) AS i) j from test_table where m > 0 and n > 0 and i > 0 having j > 0);

SELECT sum(uint64 - 1 AS i) from test_table where i > 0;
SELECT sum(uint64 - 1) AS j from test_table having j > 0;
SELECT sum(uint64 - 1 AS i) j from test_table where i > 0 having j > 0;
SELECT sum((uint64 AS m) - (1 AS n)) j from test_table where m > 0 and n > 0 having j > 0;
SELECT sum(((uint64 AS m) - (1 AS n)) AS i) j from test_table where m > 0 and n > 0 and i > 0 having j > 0;
EXPLAIN QUERY TREE (SELECT sum(uint64 - 1 AS i) from test_table where i > 0);
EXPLAIN QUERY TREE (SELECT sum(uint64 - 1) AS j from test_table having j > 0);
EXPLAIN QUERY TREE (SELECT sum(uint64 - 1 AS i) j from test_table where i > 0 having j > 0);
EXPLAIN QUERY TREE (SELECT sum((uint64 AS m) - (1 AS n)) j from test_table where m > 0 and n > 0 having j > 0);
EXPLAIN QUERY TREE (SELECT sum(((uint64 AS m) - (1 AS n)) AS i) j from test_table where m > 0 and n > 0 and i > 0 having j > 0);

SELECT sum(1 - uint64 AS i) from test_table;
SELECT sum(1 - uint64) AS j from test_table;
SELECT sum(1 - uint64 AS i) j from test_table;
SELECT sum((1 AS m) - (uint64 AS n)) j from test_table;
SELECT sum(((1 AS m) - (uint64 AS n)) AS i) j from test_table;
EXPLAIN QUERY TREE (SELECT sum(1 - uint64 AS i) from test_table where i > 0);
EXPLAIN QUERY TREE (SELECT sum(1 - uint64) AS j from test_table having j < 0);
EXPLAIN QUERY TREE (SELECT sum(1 - uint64 AS i) j from test_table where i > 0 having j < 0);
EXPLAIN QUERY TREE (SELECT sum((1 AS m) - (uint64 AS n)) j from test_table where m > 0 and n > 0 having j < 0);
EXPLAIN QUERY TREE (SELECT sum(((1 AS m) - (uint64 AS n)) AS i) j from test_table where m > 0 and n > 0 and i < 0 having j < 0);

SELECT sum(uint64 + 2.11) From test_table;
SELECT sum(2.11 + uint64) From test_table;
SELECT sum(uint64 - 2.11) From test_table;
SELECT sum(2.11 - uint64) From test_table;
SELECT sum(uint64) + 2.11 * count(uint64) From test_table;
SELECT 2.11 * count(uint64) + sum(uint64) From test_table;
SELECT sum(uint64) - 2.11 * count(uint64) From test_table;
SELECT 2.11 * count(uint64) - sum(uint64) From test_table;
EXPLAIN QUERY TREE (SELECT sum(uint64 + 2.11) From test_table);
EXPLAIN QUERY TREE (SELECT sum(2.11 + uint64) From test_table);
EXPLAIN QUERY TREE (SELECT sum(uint64 - 2.11) From test_table);
EXPLAIN QUERY TREE (SELECT sum(2.11 - uint64) From test_table);
EXPLAIN QUERY TREE (SELECT sum(uint64) + 2.11 * count(uint64) From test_table);
EXPLAIN QUERY TREE (SELECT 2.11 * count(uint64) + sum(uint64) From test_table);
EXPLAIN QUERY TREE (SELECT sum(uint64) - 2.11 * count(uint64) From test_table);
EXPLAIN QUERY TREE (SELECT 2.11 * count(uint64) - sum(uint64) From test_table);

SELECT sum(uint64 + 2) From test_table;
SELECT sum(2 + uint64) From test_table;
SELECT sum(uint64 - 2) From test_table;
SELECT sum(2 - uint64) From test_table;
SELECT sum(uint64) + 2 * count(uint64) From test_table;
SELECT 2 * count(uint64) + sum(uint64) From test_table;
SELECT sum(uint64) - 2 * count(uint64) From test_table;
SELECT 2 * count(uint64) - sum(uint64) From test_table;
EXPLAIN QUERY TREE (SELECT sum(uint64 + 2) From test_table);
EXPLAIN QUERY TREE (SELECT sum(2 + uint64) From test_table);
EXPLAIN QUERY TREE (SELECT sum(uint64 - 2) From test_table);
EXPLAIN QUERY TREE (SELECT sum(2 - uint64) From test_table);
EXPLAIN QUERY TREE (SELECT sum(uint64) + 2 * count(uint64) From test_table);
EXPLAIN QUERY TREE (SELECT 2 * count(uint64) + sum(uint64) From test_table);
EXPLAIN QUERY TREE (SELECT sum(uint64) - 2 * count(uint64) From test_table);
EXPLAIN QUERY TREE (SELECT 2 * count(uint64) - sum(uint64) From test_table);

SELECT sum(float64 + 2) From test_table;
SELECT sum(2 + float64) From test_table;
SELECT sum(float64 - 2) From test_table;
SELECT sum(2 - float64) From test_table;
SELECT sum(float64) + 2 * count(float64) From test_table;
SELECT 2 * count(float64) + sum(float64) From test_table;
SELECT sum(float64) - 2 * count(float64) From test_table;
SELECT 2 * count(float64) - sum(float64) From test_table;
EXPLAIN QUERY TREE (SELECT sum(float64 + 2) From test_table);
EXPLAIN QUERY TREE (SELECT sum(2 + float64) From test_table);
EXPLAIN QUERY TREE (SELECT sum(float64 - 2) From test_table);
EXPLAIN QUERY TREE (SELECT sum(2 - float64) From test_table);
EXPLAIN QUERY TREE (SELECT sum(float64) + 2 * count(float64) From test_table);
EXPLAIN QUERY TREE (SELECT 2 * count(float64) + sum(float64) From test_table);
EXPLAIN QUERY TREE (SELECT sum(float64) - 2 * count(float64) From test_table);
EXPLAIN QUERY TREE (SELECT 2 * count(float64) - sum(float64) From test_table);

SELECT sum(decimal32 + 2) From test_table;
SELECT sum(2 + decimal32) From test_table;
SELECT sum(decimal32 - 2) From test_table;
SELECT sum(2 - decimal32) From test_table;
SELECT sum(decimal32) + 2 * count(decimal32) From test_table;
SELECT 2 * count(decimal32) + sum(decimal32) From test_table;
SELECT sum(decimal32) - 2 * count(decimal32) From test_table;
SELECT 2 * count(decimal32) - sum(decimal32) From test_table;
EXPLAIN QUERY TREE (SELECT sum(decimal32 + 2) From test_table);
EXPLAIN QUERY TREE (SELECT sum(2 + decimal32) From test_table);
EXPLAIN QUERY TREE (SELECT sum(decimal32 - 2) From test_table);
EXPLAIN QUERY TREE (SELECT sum(2 - decimal32) From test_table);
EXPLAIN QUERY TREE (SELECT sum(decimal32) + 2 * count(decimal32) From test_table);
EXPLAIN QUERY TREE (SELECT 2 * count(decimal32) + sum(decimal32) From test_table);
EXPLAIN QUERY TREE (SELECT sum(decimal32) - 2 * count(decimal32) From test_table);
EXPLAIN QUERY TREE (SELECT 2 * count(decimal32) - sum(decimal32) From test_table);

SELECT sum(uint64 + 2) + sum(uint64 + 3) From test_table;
SELECT sum(uint64 + 2) - sum(uint64 + 3) From test_table;
SELECT sum(uint64 - 2) - sum(uint64 - 3) From test_table;
SELECT sum(2 - uint64) - sum(3 - uint64) From test_table;
SELECT (sum(uint64) + 2 * count(uint64)) + (sum(uint64) + 3 * count(uint64)) From test_table;
SELECT (sum(uint64) + 2 * count(uint64)) - (sum(uint64) + 3 * count(uint64)) From test_table;
SELECT (sum(uint64) - 2 * count(uint64)) + (sum(uint64) - 3 * count(uint64)) From test_table;
SELECT (sum(uint64) - 2 * count(uint64)) - (sum(uint64) - 3 * count(uint64)) From test_table;
SELECT (2 * count(uint64) - sum(uint64)) + (3 * count(uint64) - sum(uint64)) From test_table;
EXPLAIN QUERY TREE (SELECT sum(uint64 + 2) + sum(uint64 + 3) From test_table);
EXPLAIN QUERY TREE (SELECT sum(uint64 + 2) - sum(uint64 + 3) From test_table);
EXPLAIN QUERY TREE (SELECT sum(uint64 - 2) + sum(uint64 - 3) From test_table);
EXPLAIN QUERY TREE (SELECT sum(uint64 - 2) - sum(uint64 - 3) From test_table);
EXPLAIN QUERY TREE (SELECT sum(2 - uint64) - sum(3 - uint64) From test_table);
EXPLAIN QUERY TREE (SELECT (sum(uint64) + 2 * count(uint64)) + (sum(uint64) + 3 * count(uint64)) From test_table);
EXPLAIN QUERY TREE (SELECT (sum(uint64) + 2 * count(uint64)) - (sum(uint64) + 3 * count(uint64)) From test_table);
EXPLAIN QUERY TREE (SELECT (sum(uint64) - 2 * count(uint64)) + (sum(uint64) - 3 * count(uint64)) From test_table);
EXPLAIN QUERY TREE (SELECT (sum(uint64) - 2 * count(uint64)) - (sum(uint64) - 3 * count(uint64)) From test_table);
EXPLAIN QUERY TREE (SELECT (2 * count(uint64) - sum(uint64)) + (3 * count(uint64) - sum(uint64)) From test_table);

SELECT sum(float64 + 2) + sum(float64 + 3) From test_table;
SELECT sum(float64 + 2) - sum(float64 + 3) From test_table;
SELECT sum(float64 - 2) + sum(float64 - 3) From test_table;
SELECT sum(float64 - 2) - sum(float64 - 3) From test_table;
SELECT sum(2 - float64) - sum(3 - float64) From test_table;
SELECT (sum(float64) + 2 * count(float64)) + (sum(float64) + 3 * count(float64)) From test_table;
SELECT (sum(float64) + 2 * count(float64)) - (sum(float64) + 3 * count(float64)) From test_table;
SELECT (sum(float64) - 2 * count(float64)) + (sum(float64) - 3 * count(float64)) From test_table;
SELECT (sum(float64) - 2 * count(float64)) - (sum(float64) - 3 * count(float64)) From test_table;
SELECT (2 * count(float64) - sum(float64)) + (3 * count(float64) - sum(float64)) From test_table;
EXPLAIN QUERY TREE (SELECT sum(float64 + 2) + sum(float64 + 3) From test_table);
EXPLAIN QUERY TREE (SELECT sum(float64 + 2) - sum(float64 + 3) From test_table);
EXPLAIN QUERY TREE (SELECT sum(float64 - 2) + sum(float64 - 3) From test_table);
EXPLAIN QUERY TREE (SELECT sum(float64 - 2) - sum(float64 - 3) From test_table);
EXPLAIN QUERY TREE (SELECT sum(2 - float64) - sum(3 - float64) From test_table);
EXPLAIN QUERY TREE (SELECT (sum(float64) + 2 * count(float64)) + (sum(float64) + 3 * count(float64)) From test_table);
EXPLAIN QUERY TREE (SELECT (sum(float64) + 2 * count(float64)) - (sum(float64) + 3 * count(float64)) From test_table);
EXPLAIN QUERY TREE (SELECT (sum(float64) - 2 * count(float64)) + (sum(float64) - 3 * count(float64)) From test_table);
EXPLAIN QUERY TREE (SELECT (sum(float64) - 2 * count(float64)) - (sum(float64) - 3 * count(float64)) From test_table);
EXPLAIN QUERY TREE (SELECT (2 * count(float64) - sum(float64)) + (3 * count(float64) - sum(float64)) From test_table);

SELECT sum(decimal32 + 2) + sum(decimal32 + 3) From test_table;
SELECT sum(decimal32 + 2) - sum(decimal32 + 3) From test_table;
SELECT sum(decimal32 - 2) + sum(decimal32 - 3) From test_table;
SELECT sum(decimal32 - 2) - sum(decimal32 - 3) From test_table;
SELECT sum(2 - decimal32) - sum(3 - decimal32) From test_table;
SELECT (sum(decimal32) + 2 * count(decimal32)) + (sum(decimal32) + 3 * count(decimal32)) From test_table;
SELECT (sum(decimal32) + 2 * count(decimal32)) - (sum(decimal32) + 3 * count(decimal32)) From test_table;
SELECT (sum(decimal32) - 2 * count(decimal32)) + (sum(decimal32) - 3 * count(decimal32)) From test_table;
SELECT (sum(decimal32) - 2 * count(decimal32)) - (sum(decimal32) - 3 * count(decimal32)) From test_table;
SELECT (2 * count(decimal32) - sum(decimal32)) + (3 * count(decimal32) - sum(decimal32)) From test_table;
EXPLAIN QUERY TREE (SELECT sum(decimal32 + 2) + sum(decimal32 + 3) From test_table);
EXPLAIN QUERY TREE (SELECT sum(decimal32 + 2) - sum(decimal32 + 3) From test_table);
EXPLAIN QUERY TREE (SELECT sum(decimal32 - 2) + sum(decimal32 - 3) From test_table);
EXPLAIN QUERY TREE (SELECT sum(decimal32 - 2) - sum(decimal32 - 3) From test_table);
EXPLAIN QUERY TREE (SELECT sum(2 - decimal32) - sum(3 - decimal32) From test_table);
EXPLAIN QUERY TREE (SELECT (sum(decimal32) + 2 * count(decimal32)) + (sum(decimal32) + 3 * count(decimal32)) From test_table);
EXPLAIN QUERY TREE (SELECT (sum(decimal32) + 2 * count(decimal32)) - (sum(decimal32) + 3 * count(decimal32)) From test_table);
EXPLAIN QUERY TREE (SELECT (sum(decimal32) - 2 * count(decimal32)) + (sum(decimal32) - 3 * count(decimal32)) From test_table);
EXPLAIN QUERY TREE (SELECT (sum(decimal32) - 2 * count(decimal32)) - (sum(decimal32) - 3 * count(decimal32)) From test_table);
EXPLAIN QUERY TREE (SELECT (2 * count(decimal32) - sum(decimal32)) + (3 * count(decimal32) - sum(decimal32)) From test_table);
-- { echoOff }

DROP TABLE IF EXISTS test_table;

-- `sum(x +/- c)` is computed in the type `sum(x +/- c)` adds in (#136411, #136943).
DROP TABLE IF EXISTS sum_accumulation_type;
CREATE TABLE sum_accumulation_type (i64 Int64, ni64 Nullable(Int64), i128 Int128, f64 Float64, bf16 BFloat16) ENGINE = Memory;
INSERT INTO sum_accumulation_type VALUES (9223372036854775807, 9223372036854775807, 0, 0, 1073741824), (9223372036854775807, 9223372036854775807, 0, 0, 1073741824);
-- { echoOn }
SELECT sum(i64 + 1.), sum(1. + i64), sum(i64 - 1.), sum(1. - i64) FROM sum_accumulation_type;
SELECT sum(ni64 + 1.), sum(i64 + toInt128(1)) FROM sum_accumulation_type;
SELECT sum(i128 + 9223372036854775808), sum(9223372036854775808 - i128), sum(f64 + 9223372036854775808), sum(f64 - 9223372036854775808) FROM sum_accumulation_type;
SELECT sum(bf16 + 1), sum(1 - bf16) FROM sum_accumulation_type;
-- { echoOff }
DROP TABLE sum_accumulation_type;
