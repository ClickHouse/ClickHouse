-- The read step of a projection gets its index analysis from elsewhere, and pruning by `LowCardinality`
-- dictionaries on data read must not rely on the indexes built by the step itself.

SET allow_suspicious_low_cardinality_types = 1;
SET use_low_cardinality_dictionaries_for_part_pruning = 1;
SET use_skip_indexes_on_data_read = 1;

DROP TABLE IF EXISTS t_lc_projection;
CREATE TABLE t_lc_projection (i LowCardinality(Int32), j Int32, k Int32, PROJECTION p (SELECT * ORDER BY j))
ENGINE = MergeTree ORDER BY i SETTINGS index_granularity = 1, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

INSERT INTO t_lc_projection SELECT number, number, number FROM numbers(100);
INSERT INTO t_lc_projection SELECT number, number, number FROM numbers(200, 100);

SELECT * FROM t_lc_projection PREWHERE materialize(7) AND (i < 2147483647) AND (j IN (2147483646, -2, 1)) ORDER BY ALL;
SELECT * FROM t_lc_projection WHERE i IN (5, 250) AND j IN (5, 250) ORDER BY ALL;
SELECT * FROM t_lc_projection WHERE i = 150 AND j = 150;
SELECT count() FROM t_lc_projection WHERE i = 250 SETTINGS optimize_use_projections = 0;

DROP TABLE t_lc_projection;
