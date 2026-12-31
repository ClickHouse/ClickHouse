-- The time series `duration_sum` is a member of two metric families: of the summary `duration` with the suffix `_sum`,
-- and of the summary `duration_sum` itself. A read with the metadata must return it once.

SET allow_experimental_time_series_table = 1;

DROP TABLE IF EXISTS ts_overlapping_families;
CREATE TABLE ts_overlapping_families ENGINE = TimeSeries;

INSERT INTO ts_overlapping_families (metric_name, samples, metric_family, type) VALUES
    ('duration', [('2024-01-01 00:00:00', 0.5)], 'duration', 'summary'),
    ('duration_sum', [('2024-01-01 00:00:00', 5)], 'duration_sum', 'summary');

SELECT metric_name, metric_family, type, arraySum(samples.2)
FROM ts_overlapping_families WHERE notEmpty(metric_name) ORDER BY ALL;

DROP TABLE ts_overlapping_families;
