-- arrayCumSum and arrayCumSumNonNegative over Array(BFloat16).
SELECT arrayCumSum([1, 2, 3]::Array(BFloat16)) AS a, toTypeName(a);
SELECT arrayCumSumNonNegative([1, -3, 2]::Array(BFloat16)) AS a, toTypeName(a);
SELECT arrayCumSum(x -> toBFloat16(1), [1, 2, 3]);
SELECT arrayCumSumNonNegative(x -> toBFloat16(1), [1, 2, 3]);

-- A column of arrays.
DROP TABLE IF EXISTS t_array_cum_sum_bfloat16;
CREATE TABLE t_array_cum_sum_bfloat16 (a Array(BFloat16)) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_array_cum_sum_bfloat16 VALUES ([1.5, 2.5, -5]), ([]), ([0.25]);
SELECT arrayCumSum(a), arrayCumSumNonNegative(a) FROM t_array_cum_sum_bfloat16 ORDER BY length(a), a;
DROP TABLE t_array_cum_sum_bfloat16;
