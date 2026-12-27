-- A string bound longer than a `FixedString(N)` key must not throw `TOO_LARGE_STRING_SIZE` in bulk minmax filtering.

-- The parts of this test are small, so evaluate them in batches as well.
SET minmax_index_bulk_filtering_min_granules = 0;

DROP TABLE IF EXISTS t_minmax_fixed_string_long_bound;

CREATE TABLE t_minmax_fixed_string_long_bound
(
    s FixedString(3),
    n Nullable(FixedString(3)),
    INDEX idx_s s TYPE minmax GRANULARITY 1,
    INDEX idx_n n TYPE minmax GRANULARITY 1
)
ENGINE = MergeTree ORDER BY tuple() SETTINGS index_granularity = 1;

INSERT INTO t_minmax_fixed_string_long_bound VALUES ('foo', 'foo'), ('zzz', 'zzz');

SET secondary_indices_enable_bulk_filtering = 1, use_skip_indexes_on_data_read = 0;

SELECT count() FROM t_minmax_fixed_string_long_bound WHERE s < 'long' SETTINGS use_minmax_index_bulk_filtering = 0;
SELECT count() FROM t_minmax_fixed_string_long_bound WHERE s < 'long' SETTINGS use_minmax_index_bulk_filtering = 1;
SELECT count() FROM t_minmax_fixed_string_long_bound WHERE s > 'fool' SETTINGS use_minmax_index_bulk_filtering = 1;
SELECT count() FROM t_minmax_fixed_string_long_bound WHERE s >= 'foo\0' SETTINGS use_minmax_index_bulk_filtering = 1;
SELECT count() FROM t_minmax_fixed_string_long_bound WHERE n < 'long' SETTINGS use_minmax_index_bulk_filtering = 1;
SELECT count() FROM t_minmax_fixed_string_long_bound WHERE s < 'long' SETTINGS use_minmax_index_bulk_filtering = 1, use_skip_indexes_on_data_read = 1;

DROP TABLE t_minmax_fixed_string_long_bound;
