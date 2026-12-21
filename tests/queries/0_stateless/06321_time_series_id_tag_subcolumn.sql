SET allow_experimental_time_series_table = 1;

DROP TABLE IF EXISTS ts_id_subcolumn;
CREATE TABLE ts_id_subcolumn ENGINE = TimeSeries
SETTINGS tags_to_columns = {'job': 'job'}, recent_samples_ttl_seconds = 0
TAGS INNER COLUMNS
(
    id UInt64 DEFAULT toUInt64(job.null),
    job Nullable(String)
)
TAGS INNER ENGINE = MergeTree ORDER BY (metric_name, id);

INSERT INTO ts_id_subcolumn (metric_name, tags, samples) VALUES
    ('up', {'job': 'api'}, [(1000, 1.)]),
    ('up', {}, [(1000, 1.)]);

-- Each parallel replica would read the same tags from `timeSeriesTags`.
SELECT id, metric_name, job
FROM timeSeriesTags(ts_id_subcolumn)
ORDER BY id
SETTINGS enable_parallel_replicas = 0;

DROP TABLE ts_id_subcolumn;
