-- A curve with a range mask, like `mortonEncode(m, x)` with a `Tuple` column `m`, encodes only the arguments after the
-- mask. Index analysis doesn't use the curve for a condition on `x`, so the primary key, partition key and skip index
-- don't drop rows that match it.

SET parallel_replicas_index_analysis_only_on_coordinator = 0;
SET use_primary_key = 1, analyze_index_with_space_filling_curves = 1;

DROP TABLE IF EXISTS t_curve_mask_column;

CREATE TABLE t_curve_mask_column (m Tuple(UInt8), x UInt32, INDEX idx mortonEncode(m, x) TYPE minmax GRANULARITY 1)
ENGINE = MergeTree ORDER BY mortonEncode(m, x) PARTITION BY hilbertEncode(m, x)
SETTINGS index_granularity = 1;

INSERT INTO t_curve_mask_column SELECT tuple(1), toUInt32(number) FROM numbers(16);

SELECT count() FROM t_curve_mask_column WHERE x = 10;
SELECT count() FROM t_curve_mask_column WHERE x = 10 SETTINGS use_primary_key = 0;
SELECT count() FROM t_curve_mask_column WHERE x = 10 SETTINGS use_primary_key = 0, use_skip_indexes = 0;

DROP TABLE t_curve_mask_column;
