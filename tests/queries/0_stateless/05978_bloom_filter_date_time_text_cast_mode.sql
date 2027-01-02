-- Tags: no-parallel-replicas
-- A `bloom_filter` index reads a text constant compared with a date-time column as the comparison does (`cast_string_to_date_time_mode`).

SET session_timezone = 'UTC';
SET use_skip_indexes = 1;
SET use_skip_indexes_on_data_read = 0;
SET use_query_condition_cache = 0;
SET use_statistics_for_part_pruning = 0;
SET cast_string_to_date_time_mode = 'best_effort';

DROP TABLE IF EXISTS tab;
CREATE TABLE tab
(
    k UInt64,
    d DateTime,
    d64 DateTime64(3),
    dn Nullable(DateTime),
    INDEX idx_d d TYPE bloom_filter GRANULARITY 1,
    INDEX idx_d64 d64 TYPE bloom_filter GRANULARITY 1,
    INDEX idx_dn dn TYPE bloom_filter GRANULARITY 1
)
ENGINE = MergeTree ORDER BY k
SETTINGS index_granularity = 1;

-- 2026-01-01 .. 2026-01-04, and 1970-08-23 11:48:22, which is how `basic` reads '20260102'.
INSERT INTO tab SELECT number, toDateTime('2026-01-01 00:00:00') + number * 86400, toDateTime64('2026-01-01 00:00:00', 3) + number * 86400, toDateTime('2026-01-01 00:00:00') + number * 86400 FROM numbers(4);
INSERT INTO tab VALUES (4, toDateTime(20260102), toDateTime64(20260102, 3), toDateTime(20260102));

SELECT count() FROM tab WHERE d = '20260102' SETTINGS force_data_skipping_indices = 'idx_d';
SELECT count() FROM tab WHERE '20260102' = d SETTINGS force_data_skipping_indices = 'idx_d';
SELECT count() FROM tab WHERE d = '2026-01-02T00:00:00Z' SETTINGS force_data_skipping_indices = 'idx_d';
SELECT count() FROM tab WHERE d = 'Jan 2 2026' SETTINGS force_data_skipping_indices = 'idx_d';
SELECT count() FROM tab WHERE (d, k) = ('20260102', 1) SETTINGS force_data_skipping_indices = 'idx_d';
SELECT count() FROM tab WHERE d64 = '2026-01-02T00:00:00.000Z' SETTINGS force_data_skipping_indices = 'idx_d64';
SELECT count() FROM tab WHERE dn = '20260102' SETTINGS force_data_skipping_indices = 'idx_dn';
SELECT count() FROM tab WHERE d = '01/02/2026' SETTINGS cast_string_to_date_time_mode = 'best_effort_us', force_data_skipping_indices = 'idx_d';
SELECT count() FROM tab WHERE d = '20260102' SETTINGS cast_string_to_date_time_mode = 'basic', force_data_skipping_indices = 'idx_d';
-- A non-text constant is converted without the format settings, as the comparison does.
SELECT count() FROM tab WHERE d = toDateTime64('2200-01-01 00:00:00', 3) SETTINGS date_time_overflow_behavior = 'throw', force_data_skipping_indices = 'idx_d';

SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT count() FROM tab WHERE d = '20260102') WHERE explain ILIKE '%Granules:%';

-- The outer `WHERE` pushed down into a subquery with another mode keeps the mode of the outer query.
SELECT count() FROM (SELECT * FROM tab SETTINGS cast_string_to_date_time_mode = 'best_effort') WHERE d = '20260102' SETTINGS cast_string_to_date_time_mode = 'basic', force_data_skipping_indices = 'idx_d';
SELECT count() FROM (SELECT * FROM tab SETTINGS cast_string_to_date_time_mode = 'basic') WHERE d = '20260102' SETTINGS cast_string_to_date_time_mode = 'best_effort', force_data_skipping_indices = 'idx_d';

-- So do the comparisons index analysis builds from a pushed-down one: the inverse of a negated comparison and the branches of `ifNull` and `coalesce`.
SELECT count() FROM (SELECT * FROM tab SETTINGS cast_string_to_date_time_mode = 'best_effort') WHERE NOT (d != '20260102') SETTINGS cast_string_to_date_time_mode = 'basic', force_data_skipping_indices = 'idx_d';
SELECT count() FROM (SELECT * FROM tab SETTINGS cast_string_to_date_time_mode = 'basic') WHERE NOT (d != '20260102') SETTINGS cast_string_to_date_time_mode = 'best_effort', force_data_skipping_indices = 'idx_d';
SELECT count() FROM (SELECT * FROM tab SETTINGS cast_string_to_date_time_mode = 'best_effort') WHERE ifNull(dn, toDateTime(0)) = '20260102' SETTINGS cast_string_to_date_time_mode = 'basic', force_data_skipping_indices = 'idx_dn';
SELECT count() FROM (SELECT * FROM tab SETTINGS cast_string_to_date_time_mode = 'basic') WHERE ifNull(dn, toDateTime(0)) = '20260102' SETTINGS cast_string_to_date_time_mode = 'best_effort', force_data_skipping_indices = 'idx_dn';
SELECT count() FROM (SELECT * FROM tab SETTINGS cast_string_to_date_time_mode = 'best_effort') WHERE coalesce(dn, toDateTime(0)) = '20260102' SETTINGS cast_string_to_date_time_mode = 'basic', force_data_skipping_indices = 'idx_dn';
SELECT count() FROM (SELECT * FROM tab SETTINGS cast_string_to_date_time_mode = 'basic') WHERE coalesce(dn, toDateTime(0)) = '20260102' SETTINGS cast_string_to_date_time_mode = 'best_effort', force_data_skipping_indices = 'idx_dn';
SELECT count() FROM (SELECT * FROM tab SETTINGS cast_string_to_date_time_mode = 'best_effort') WHERE NOT (d != '20260102') SETTINGS cast_string_to_date_time_mode = 'basic', use_skip_indexes_on_data_read = 1;

DROP TABLE tab;
