DROP TABLE IF EXISTS t_summing_large_array;
CREATE TABLE t_summing_large_array (c0 Array(UInt8)) ENGINE = SummingMergeTree ORDER BY tuple();
-- INSERT: the two rows have the same key, so the block is merged on insert
INSERT INTO t_summing_large_array SETTINGS optimize_on_insert = 1 SELECT arrayWithConstant(1000001, toUInt8(1)) FROM numbers(2); -- { serverError TOO_LARGE_ARRAY_SIZE }
-- FINAL: two parts written without the insert-time merge
SYSTEM STOP MERGES t_summing_large_array;
INSERT INTO t_summing_large_array SETTINGS optimize_on_insert = 0 SELECT arrayWithConstant(1000001, toUInt8(1));
INSERT INTO t_summing_large_array SETTINGS optimize_on_insert = 0 SELECT arrayWithConstant(1000001, toUInt8(1));
SELECT length(c0) FROM t_summing_large_array FINAL; -- { serverError TOO_LARGE_ARRAY_SIZE }
-- The data is intact: reading without FINAL does not build a Field
SELECT count(), sum(length(c0)) FROM t_summing_large_array;
DROP TABLE t_summing_large_array;
