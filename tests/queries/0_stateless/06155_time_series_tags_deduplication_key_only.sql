-- Tags: no-parallel-replicas
-- Tag no-parallel-replicas: each replica returns the rows of `timeSeriesTags` again, see https://github.com/ClickHouse/ClickHouse/issues/118130.

-- The rows written to the tags table (MergeTree, so every written row is counted) with the deduplication cache and different
-- id generators: a custom generator can give two different rows the same id, then both of them are written.

SET allow_experimental_time_series_table = 1;
SET deduplicate_insert = 'disable'; -- a replicated inner table would skip a tags row written again

DROP TABLE IF EXISTS ts_uuid, ts_tuple, ts_job_tag, ts_job_column, ts_metric_name, ts_v12_uuid, ts_v12_job_tag, ts_tuple64, ts_tuple64lc, ts_uint128, ts_fixed16, ts_lc_uuid, ts_v15_tuple;

SELECT '--- default UUID id with tags_to_columns, buckets of one hour ---';
CREATE TABLE ts_uuid ENGINE = TimeSeries
SETTINGS version = 14, tags_to_columns = {'job': 'job', 'instance': 'instance'}, tags_bucket_step_seconds = 3600, recent_samples_ttl_seconds = 0
TAGS INNER COLUMNS (id UUID) TAGS INNER ENGINE = MergeTree ORDER BY (metric_name, id);

-- Every series has one bucket. A row without a metric name and tags is skipped, the `__name__` tag is the metric name.
INSERT INTO ts_uuid (metric_name, tags, samples) VALUES
    ('up', {'job': 'api', 'instance': 'a'}, [(toDateTime64(1000, 3), 1.)]),
    ('', {}, []),
    ('up', {'job': 'web'}, [(toDateTime64(1100, 3), 1.)]),
    ('', {'__name__': 'up', 'job': 'api', 'instance': 'b'}, [(toDateTime64(1200, 3), 1.)]);
SELECT count() FROM timeSeriesTags({CLICKHOUSE_DATABASE:Identifier}.ts_uuid);

-- The same series again, with the metric name in the other place, and twice in one insert: nothing is written.
INSERT INTO ts_uuid (metric_name, tags, samples) VALUES ('up', {'job': 'api', 'instance': 'a'}, [(toDateTime64(1001, 3), 2.)]);
INSERT INTO ts_uuid (metric_name, tags, samples) VALUES
    ('', {'__name__': 'up', 'job': 'web'}, [(toDateTime64(1101, 3), 2.)]),
    ('up', {'job': 'api', 'instance': 'b'}, [(toDateTime64(1201, 3), 2.)]),
    ('up', {'instance': 'b', 'job': 'api'}, [(toDateTime64(1202, 3), 3.)]);
SELECT count() FROM timeSeriesTags({CLICKHOUSE_DATABASE:Identifier}.ts_uuid);

-- Only the last series is new: its columns are filled from its own tags, not from the tags of the skipped series.
INSERT INTO ts_uuid (metric_name, tags, samples) VALUES
    ('up', {'job': 'web'}, [(toDateTime64(1102, 3), 3.)]),
    ('up', {'job': 'api', 'instance': 'b'}, [(toDateTime64(1203, 3), 3.)]),
    ('up', {'job': 'cron', 'instance': 'c'}, [(toDateTime64(1300, 3), 1.)]);
SELECT count() FROM timeSeriesTags({CLICKHOUSE_DATABASE:Identifier}.ts_uuid);

-- A series with unsorted samples in three buckets (two of them new), a series without samples (no rows), a known series in a new bucket.
INSERT INTO ts_uuid (metric_name, tags, samples) VALUES
    ('up', {'job': 'api', 'instance': 'a'}, [(toDateTime64(8000, 3), 3.), (toDateTime64(1002, 3), 3.), (toDateTime64(4000, 3), 3.), (toDateTime64(4001, 3), 4.)]),
    ('up', {'job': 'db'}, []),
    ('up', {'job': 'web'}, [(toDateTime64(4100, 3), 3.)]);
SELECT count() FROM timeSeriesTags({CLICKHOUSE_DATABASE:Identifier}.ts_uuid);

-- As many rows after the split by buckets as series, but a series without samples and a series with two buckets.
INSERT INTO ts_uuid (metric_name, tags, samples) VALUES
    ('down', {'job': 'x'}, []),
    ('down', {'job': 'y'}, [(toDateTime64(1000, 3), 1.), (toDateTime64(4000, 3), 1.)]);
INSERT INTO ts_uuid (metric_name, tags, samples) VALUES
    ('down', {'job': 'z'}, [(toDateTime64(1000, 3), 1.), (toDateTime64(4000, 3), 1.)]),
    ('down', {'job': 'w'}, []);
SELECT count() FROM timeSeriesTags({CLICKHOUSE_DATABASE:Identifier}.ts_uuid);

-- The buckets of the histogram samples count too: h0 has both kinds in one bucket, h1 in two buckets, h2 has only a histogram sample.
INSERT INTO ts_uuid (metric_name, tags, samples, histograms)
SELECT 'hist', map('job', 'h' || toString(number)), if(number = 2, [], [(toDateTime64(1000, 3), 1.)]),
    CAST([(toDateTime64([2000, 5000, 9000][number + 1], 3), 1, 1., [(0, 1)])],
         'Array(Tuple(timestamp DateTime64(3), count_int Int64, sum Float64, positive_int Array(Tuple(index Int32, count Int64))))')
FROM numbers(3);
SELECT count() FROM timeSeriesTags({CLICKHOUSE_DATABASE:Identifier}.ts_uuid);

SELECT metric_name, job, instance, tags, toUnixTimestamp(bucket) AS b, count() FROM timeSeriesTags({CLICKHOUSE_DATABASE:Identifier}.ts_uuid) GROUP BY ALL ORDER BY ALL;
SELECT countIf(id != reinterpretAsUUID(sipHash128(tags))), uniqExact(id) FROM timeSeriesTags({CLICKHOUSE_DATABASE:Identifier}.ts_uuid);
-- Every row of the samples table has a row of the tags table with the same identifier and bucket (both tables have buckets of one hour).
SELECT count() FROM timeSeriesSamples({CLICKHOUSE_DATABASE:Identifier}.ts_uuid) WHERE (id, bucket) NOT IN (SELECT id, bucket FROM timeSeriesTags({CLICKHOUSE_DATABASE:Identifier}.ts_uuid));

SELECT '--- the cache is cleared, then disabled ---';
SYSTEM CLEAR TIME SERIES CACHES ts_uuid;
INSERT INTO ts_uuid (metric_name, tags, samples) VALUES
    ('up', {'job': 'api', 'instance': 'a'}, [(toDateTime64(1003, 3), 5.)]),
    ('up', {'job': 'api', 'instance': 'a'}, [(toDateTime64(1004, 3), 5.)]);
SELECT count() FROM timeSeriesTags({CLICKHOUSE_DATABASE:Identifier}.ts_uuid);
ALTER TABLE ts_uuid MODIFY SETTING tags_deduplication_cache_size_bytes = 0;
INSERT INTO ts_uuid (metric_name, tags, samples) VALUES
    ('up', {'job': 'api', 'instance': 'a'}, [(toDateTime64(1005, 3), 6.)]),
    ('', {'__name__': 'up', 'job': 'api', 'instance': 'a'}, [(toDateTime64(1006, 3), 6.)]);
INSERT INTO ts_uuid (metric_name, tags, samples) VALUES ('up', {'job': 'api', 'instance': 'a'}, [(toDateTime64(1007, 3), 7.), (toDateTime64(4002, 3), 7.)]);
SELECT metric_name, job, instance, tags, toUnixTimestamp(bucket) AS b, count() FROM timeSeriesTags({CLICKHOUSE_DATABASE:Identifier}.ts_uuid)
WHERE metric_name = 'up' AND job = 'api' AND instance = 'a' GROUP BY ALL ORDER BY ALL;
SELECT countIf(id != reinterpretAsUUID(sipHash128(tags))), count() FROM timeSeriesTags({CLICKHOUSE_DATABASE:Identifier}.ts_uuid);

SELECT '--- default Tuple id, the generator uses metric_name ---';
CREATE TABLE ts_tuple ENGINE = TimeSeries
SETTINGS version = 14, tags_to_columns = {'job': 'job'}, tags_bucket_step_seconds = 3600, recent_samples_ttl_seconds = 0
TAGS INNER ENGINE = MergeTree ORDER BY (metric_name, id);
INSERT INTO ts_tuple (metric_name, tags, samples) VALUES
    ('up', {'job': 'api'}, [(toDateTime64(1000, 3), 1.)]),
    ('', {'__name__': 'up', 'job': 'web'}, [(toDateTime64(1100, 3), 1.), (toDateTime64(4100, 3), 1.)]);
SELECT count() FROM timeSeriesTags({CLICKHOUSE_DATABASE:Identifier}.ts_tuple);
INSERT INTO ts_tuple (metric_name, tags, samples) VALUES
    ('', {'__name__': 'up', 'job': 'api'}, [(toDateTime64(1001, 3), 2.)]),
    ('up', {'job': 'web'}, [(toDateTime64(4101, 3), 2.), (toDateTime64(7300, 3), 2.)]);
SELECT count() FROM timeSeriesTags({CLICKHOUSE_DATABASE:Identifier}.ts_tuple);
INSERT INTO ts_tuple (metric_name, tags, samples) VALUES ('down', {'job': 'api'}, [(toDateTime64(1002, 3), 3.)]);
SELECT count() FROM timeSeriesTags({CLICKHOUSE_DATABASE:Identifier}.ts_tuple);
SELECT metric_name, job, tags, toUnixTimestamp(bucket) AS b, count() FROM timeSeriesTags({CLICKHOUSE_DATABASE:Identifier}.ts_tuple) GROUP BY ALL ORDER BY ALL;
SELECT countIf(id != tuple(sipHash64(metric_name), toLowCardinality(reinterpretAsUUID(sipHash128(tags))))), uniqExact(id) FROM timeSeriesTags({CLICKHOUSE_DATABASE:Identifier}.ts_tuple);
SELECT count() FROM timeSeriesSamples({CLICKHOUSE_DATABASE:Identifier}.ts_tuple) WHERE (id, bucket) NOT IN (SELECT id, bucket FROM timeSeriesTags({CLICKHOUSE_DATABASE:Identifier}.ts_tuple));

SELECT '--- a custom id generator hashing one tag: the series with the same id are all written ---';
CREATE TABLE ts_job_tag ENGINE = TimeSeries
SETTINGS version = 14, tags_to_columns = {'job': 'job', 'instance': 'instance'}, tags_bucket_step_seconds = 3600, recent_samples_ttl_seconds = 0
TAGS INNER COLUMNS (id UInt64 DEFAULT sipHash64(tags['job'])) TAGS INNER ENGINE = MergeTree ORDER BY (metric_name, id);
INSERT INTO ts_job_tag (metric_name, tags, samples) VALUES ('up', {'job': 'api', 'instance': 'a'}, [(toDateTime64(1000, 3), 1.)]);
INSERT INTO ts_job_tag (metric_name, tags, samples) VALUES ('up', {'job': 'api', 'instance': 'b'}, [(toDateTime64(1001, 3), 1.)]); -- the same id and bucket, other tags
INSERT INTO ts_job_tag (metric_name, tags, samples) VALUES ('up', {'job': 'api', 'instance': 'a'}, [(toDateTime64(1002, 3), 1.)]); -- the cache remembers `b` for the id now
INSERT INTO ts_job_tag (metric_name, tags, samples) VALUES ('up', {'job': 'api', 'instance': 'a'}, [(toDateTime64(1003, 3), 1.)]); -- a hit
SELECT count() FROM timeSeriesTags({CLICKHOUSE_DATABASE:Identifier}.ts_job_tag);
-- In one insert: `b` differs from the remembered `a`, then `a` differs from the pending `b`, then the same `a` is pending.
INSERT INTO ts_job_tag (metric_name, tags, samples) VALUES
    ('up', {'job': 'api', 'instance': 'b'}, [(toDateTime64(1004, 3), 2.)]),
    ('up', {'job': 'api', 'instance': 'a'}, [(toDateTime64(1005, 3), 2.)]),
    ('', {'__name__': 'up', 'job': 'api', 'instance': 'a'}, [(toDateTime64(1006, 3), 2.)]);
SELECT count() FROM timeSeriesTags({CLICKHOUSE_DATABASE:Identifier}.ts_job_tag);
-- Another metric name with the same id: written in the old bucket and in a new one.
INSERT INTO ts_job_tag (metric_name, tags, samples) VALUES ('down', {'job': 'api', 'instance': 'a'}, [(toDateTime64(1007, 3), 3.), (toDateTime64(4000, 3), 3.)]);
SELECT count() FROM timeSeriesTags({CLICKHOUSE_DATABASE:Identifier}.ts_job_tag);
SELECT metric_name, job, instance, tags, toUnixTimestamp(bucket) AS b, count() FROM timeSeriesTags({CLICKHOUSE_DATABASE:Identifier}.ts_job_tag) GROUP BY ALL ORDER BY ALL;
SELECT countIf(id != sipHash64(tags['job'])), uniqExact(id) FROM timeSeriesTags({CLICKHOUSE_DATABASE:Identifier}.ts_job_tag);

SELECT '--- a custom id generator using a column of tags_to_columns ---';
CREATE TABLE ts_job_column ENGINE = TimeSeries
SETTINGS version = 14, tags_to_columns = {'job': 'job'}, tags_bucket_step_seconds = 3600, recent_samples_ttl_seconds = 0
TAGS INNER COLUMNS (id UInt64 DEFAULT sipHash64(job)) TAGS INNER ENGINE = MergeTree ORDER BY (metric_name, id);
INSERT INTO ts_job_column (metric_name, tags, samples) VALUES
    ('up', {'job': 'api', 'instance': 'a'}, [(toDateTime64(1000, 3), 1.)]),
    ('up', {'job': 'web', 'instance': 'a'}, [(toDateTime64(1000, 3), 1.)]);
SELECT count() FROM timeSeriesTags({CLICKHOUSE_DATABASE:Identifier}.ts_job_column);
INSERT INTO ts_job_column (metric_name, tags, samples) VALUES
    ('up', {'job': 'api', 'instance': 'b'}, [(toDateTime64(1001, 3), 2.)]),
    ('up', {'job': 'web', 'instance': 'a'}, [(toDateTime64(1001, 3), 2.)]);
INSERT INTO ts_job_column (metric_name, tags, samples) VALUES ('', {'__name__': 'up', 'job': 'api', 'instance': 'b'}, [(toDateTime64(1002, 3), 3.)]);
INSERT INTO ts_job_column (metric_name, tags, samples) VALUES ('up', {'instance': 'c'}, [(toDateTime64(1003, 3), 4.)]); -- no `job` tag
SELECT count() FROM timeSeriesTags({CLICKHOUSE_DATABASE:Identifier}.ts_job_column);
SELECT metric_name, job, tags, toUnixTimestamp(bucket) AS b, count() FROM timeSeriesTags({CLICKHOUSE_DATABASE:Identifier}.ts_job_column) GROUP BY ALL ORDER BY ALL;
SELECT countIf(id != sipHash64(job)), uniqExact(id) FROM timeSeriesTags({CLICKHOUSE_DATABASE:Identifier}.ts_job_column);

SELECT '--- a custom id generator using metric_name ---';
CREATE TABLE ts_metric_name ENGINE = TimeSeries
SETTINGS version = 14, tags_to_columns = {'job': 'job'}, tags_bucket_step_seconds = 3600, recent_samples_ttl_seconds = 0
TAGS INNER COLUMNS (id UInt64 DEFAULT sipHash64(metric_name)) TAGS INNER ENGINE = MergeTree ORDER BY (metric_name, id);
INSERT INTO ts_metric_name (metric_name, tags, samples) VALUES
    ('', {'__name__': 'up', 'job': 'api'}, [(toDateTime64(1000, 3), 1.)]),
    ('', {'__name__': 'down', 'job': 'api'}, [(toDateTime64(1000, 3), 1.)]);
SELECT count() FROM timeSeriesTags({CLICKHOUSE_DATABASE:Identifier}.ts_metric_name);
INSERT INTO ts_metric_name (metric_name, tags, samples) VALUES ('up', {'job': 'web'}, [(toDateTime64(1001, 3), 2.)]);
INSERT INTO ts_metric_name (metric_name, tags, samples) VALUES ('up', {'job': 'api'}, [(toDateTime64(1002, 3), 3.), (toDateTime64(4000, 3), 3.)]);
SELECT count() FROM timeSeriesTags({CLICKHOUSE_DATABASE:Identifier}.ts_metric_name);
SELECT metric_name, job, tags, toUnixTimestamp(bucket) AS b, count() FROM timeSeriesTags({CLICKHOUSE_DATABASE:Identifier}.ts_metric_name) GROUP BY ALL ORDER BY ALL;
SELECT countIf(id != sipHash64(metric_name)), uniqExact(id) FROM timeSeriesTags({CLICKHOUSE_DATABASE:Identifier}.ts_metric_name);

SELECT '--- version 12, the tags table without buckets: default UUID id ---';
CREATE TABLE ts_v12_uuid ENGINE = TimeSeries
SETTINGS version = 12, tags_to_columns = {'job': 'job'}, recent_samples_ttl_seconds = 0
TAGS INNER COLUMNS (id UUID) TAGS INNER ENGINE = MergeTree ORDER BY (metric_name, id);
INSERT INTO ts_v12_uuid (metric_name, tags, samples) VALUES
    ('up', {'job': 'api'}, [(toDateTime64(1000, 3), 1.), (toDateTime64(90000, 3), 1.)]),
    ('', {'__name__': 'up', 'job': 'web'}, []),
    ('up', {'job': 'api'}, [(toDateTime64(1001, 3), 1.)]);
SELECT count() FROM timeSeriesTags({CLICKHOUSE_DATABASE:Identifier}.ts_v12_uuid);
INSERT INTO ts_v12_uuid (metric_name, tags, samples) VALUES
    ('up', {'job': 'web'}, [(toDateTime64(1002, 3), 2.)]),
    ('up', {'job': 'db'}, [(toDateTime64(1002, 3), 2.)]);
SELECT count() FROM timeSeriesTags({CLICKHOUSE_DATABASE:Identifier}.ts_v12_uuid);
SELECT metric_name, job, tags, count() FROM timeSeriesTags({CLICKHOUSE_DATABASE:Identifier}.ts_v12_uuid) GROUP BY ALL ORDER BY ALL;
SELECT countIf(id != reinterpretAsUUID(sipHash128(tags))), uniqExact(id) FROM timeSeriesTags({CLICKHOUSE_DATABASE:Identifier}.ts_v12_uuid);

SELECT '--- version 12: a custom id generator hashing one tag ---';
CREATE TABLE ts_v12_job_tag ENGINE = TimeSeries
SETTINGS version = 12, tags_to_columns = {'job': 'job'}, recent_samples_ttl_seconds = 0
TAGS INNER COLUMNS (id UInt64 DEFAULT sipHash64(tags['job'])) TAGS INNER ENGINE = MergeTree ORDER BY (metric_name, id);
INSERT INTO ts_v12_job_tag (metric_name, tags, samples) VALUES ('up', {'job': 'api', 'instance': 'a'}, [(toDateTime64(1000, 3), 1.)]);
INSERT INTO ts_v12_job_tag (metric_name, tags, samples) VALUES ('up', {'job': 'api', 'instance': 'b'}, [(toDateTime64(1001, 3), 1.)]);
INSERT INTO ts_v12_job_tag (metric_name, tags, samples) VALUES
    ('up', {'job': 'api', 'instance': 'a'}, [(toDateTime64(1002, 3), 2.)]),
    ('up', {'job': 'api', 'instance': 'b'}, [(toDateTime64(1003, 3), 2.)]),
    ('up', {'job': 'api', 'instance': 'b'}, [(toDateTime64(1004, 3), 2.)]);
SELECT count() FROM timeSeriesTags({CLICKHOUSE_DATABASE:Identifier}.ts_v12_job_tag);
SELECT metric_name, job, tags, count() FROM timeSeriesTags({CLICKHOUSE_DATABASE:Identifier}.ts_v12_job_tag) GROUP BY ALL ORDER BY ALL;
SELECT countIf(id != sipHash64(tags['job'])), uniqExact(id) FROM timeSeriesTags({CLICKHOUSE_DATABASE:Identifier}.ts_v12_job_tag);

SELECT '--- default Tuple(UInt64, UInt64) id: a 64-bit hash of tags, the colliding tags rows are both written ---';
CREATE TABLE ts_tuple64 ENGINE = TimeSeries
SETTINGS version = 14, tags_bucket_step_seconds = 3600, recent_samples_ttl_seconds = 0
TAGS INNER COLUMNS (id Tuple(UInt64, UInt64)) TAGS INNER ENGINE = MergeTree ORDER BY (metric_name, id);

-- The default generator is tuple(sipHash64(metric_name), sipHash64(tags)): only a 64-bit hash of the tags, so
-- distinct tags rows can share the id. 'AI7WE0' and 'vAZWy1' are such a colliding pair (a 6e9-values search).
INSERT INTO ts_tuple64 (metric_name, tags, samples) VALUES
    ('up', {'instance': 'AI7WE0'}, [(toDateTime64(1000, 3), 1.)]),
    ('up', {'instance': 'vAZWy1'}, [(toDateTime64(1001, 3), 1.)]);
SELECT count() FROM timeSeriesTags({CLICKHOUSE_DATABASE:Identifier}.ts_tuple64);
SELECT uniqExact(id) FROM timeSeriesTags({CLICKHOUSE_DATABASE:Identifier}.ts_tuple64);

-- The cache compares the whole row: the tags of the last written row are skipped, the other one is written again.
INSERT INTO ts_tuple64 (metric_name, tags, samples) VALUES ('up', {'instance': 'vAZWy1'}, [(toDateTime64(1002, 3), 1.)]);
INSERT INTO ts_tuple64 (metric_name, tags, samples) VALUES ('up', {'instance': 'AI7WE0'}, [(toDateTime64(1003, 3), 1.)]);
SELECT count() FROM timeSeriesTags({CLICKHOUSE_DATABASE:Identifier}.ts_tuple64);

SELECT '--- Tuple(UInt64, LowCardinality(UInt64)) id: the same 64-bit hash of tags, the colliding rows are both written ---';
SET allow_suspicious_low_cardinality_types = 1;
CREATE TABLE ts_tuple64lc ENGINE = TimeSeries
SETTINGS version = 14, tags_bucket_step_seconds = 3600, recent_samples_ttl_seconds = 0
TAGS INNER COLUMNS (id Tuple(UInt64, LowCardinality(UInt64))) TAGS INNER ENGINE = MergeTree ORDER BY (metric_name, id);
INSERT INTO ts_tuple64lc (metric_name, tags, samples) VALUES
    ('up', {'instance': 'AI7WE0'}, [(toDateTime64(1000, 3), 1.)]),
    ('up', {'instance': 'vAZWy1'}, [(toDateTime64(1001, 3), 1.)]);
SELECT count() FROM timeSeriesTags({CLICKHOUSE_DATABASE:Identifier}.ts_tuple64lc);

-- The cache compares the whole row: the tags of the last written row are skipped, the other one is written again.
INSERT INTO ts_tuple64lc (metric_name, tags, samples) VALUES ('up', {'instance': 'vAZWy1'}, [(toDateTime64(1002, 3), 1.)]);
INSERT INTO ts_tuple64lc (metric_name, tags, samples) VALUES ('up', {'instance': 'AI7WE0'}, [(toDateTime64(1003, 3), 1.)]);
SELECT count() FROM timeSeriesTags({CLICKHOUSE_DATABASE:Identifier}.ts_tuple64lc);

SELECT '--- default UInt128 id: a 128-bit hash of tags ---';
CREATE TABLE ts_uint128 ENGINE = TimeSeries
SETTINGS version = 14, tags_to_columns = {'job': 'job'}, tags_bucket_step_seconds = 3600, recent_samples_ttl_seconds = 0
TAGS INNER COLUMNS (id UInt128) TAGS INNER ENGINE = MergeTree ORDER BY (metric_name, id);
INSERT INTO ts_uint128 (metric_name, tags, samples) VALUES
    ('up', {'job': 'api'}, [(toDateTime64(1000, 3), 1.)]),
    ('up', {'job': 'web'}, [(toDateTime64(1100, 3), 1.)]);
SELECT count() FROM timeSeriesTags({CLICKHOUSE_DATABASE:Identifier}.ts_uint128);
INSERT INTO ts_uint128 (metric_name, tags, samples) VALUES ('up', {'job': 'api'}, [(toDateTime64(1001, 3), 2.)]);
SELECT count() FROM timeSeriesTags({CLICKHOUSE_DATABASE:Identifier}.ts_uint128);
INSERT INTO ts_uint128 (metric_name, tags, samples) VALUES ('up', {'job': 'db'}, [(toDateTime64(1002, 3), 1.)]);
SELECT count() FROM timeSeriesTags({CLICKHOUSE_DATABASE:Identifier}.ts_uint128);
SELECT countIf(id != reinterpretAsUInt128(sipHash128(tags))), uniqExact(id) FROM timeSeriesTags({CLICKHOUSE_DATABASE:Identifier}.ts_uint128);

SELECT '--- default FixedString(16) id: a 128-bit hash of tags ---';
CREATE TABLE ts_fixed16 ENGINE = TimeSeries
SETTINGS version = 14, tags_to_columns = {'job': 'job'}, tags_bucket_step_seconds = 3600, recent_samples_ttl_seconds = 0
TAGS INNER COLUMNS (id FixedString(16)) TAGS INNER ENGINE = MergeTree ORDER BY (metric_name, id);
INSERT INTO ts_fixed16 (metric_name, tags, samples) VALUES
    ('up', {'job': 'api'}, [(toDateTime64(1000, 3), 1.)]),
    ('up', {'job': 'web'}, [(toDateTime64(1100, 3), 1.)]);
SELECT count() FROM timeSeriesTags({CLICKHOUSE_DATABASE:Identifier}.ts_fixed16);
INSERT INTO ts_fixed16 (metric_name, tags, samples) VALUES ('up', {'job': 'api'}, [(toDateTime64(1001, 3), 2.)]);
SELECT count() FROM timeSeriesTags({CLICKHOUSE_DATABASE:Identifier}.ts_fixed16);
INSERT INTO ts_fixed16 (metric_name, tags, samples) VALUES ('up', {'job': 'db'}, [(toDateTime64(1002, 3), 1.)]);
SELECT count() FROM timeSeriesTags({CLICKHOUSE_DATABASE:Identifier}.ts_fixed16);
SELECT countIf(id != sipHash128(tags)), uniqExact(id) FROM timeSeriesTags({CLICKHOUSE_DATABASE:Identifier}.ts_fixed16);

SELECT '--- default LowCardinality(UUID) id: a 128-bit hash of tags ---';
SET allow_suspicious_low_cardinality_types = 1;
CREATE TABLE ts_lc_uuid ENGINE = TimeSeries
SETTINGS version = 14, tags_to_columns = {'job': 'job'}, tags_bucket_step_seconds = 3600, recent_samples_ttl_seconds = 0
TAGS INNER COLUMNS (id LowCardinality(UUID)) TAGS INNER ENGINE = MergeTree ORDER BY (metric_name, id);
INSERT INTO ts_lc_uuid (metric_name, tags, samples) VALUES
    ('up', {'job': 'api'}, [(toDateTime64(1000, 3), 1.)]),
    ('up', {'job': 'web'}, [(toDateTime64(1100, 3), 1.)]);
SELECT count() FROM timeSeriesTags({CLICKHOUSE_DATABASE:Identifier}.ts_lc_uuid);
INSERT INTO ts_lc_uuid (metric_name, tags, samples) VALUES ('up', {'job': 'api'}, [(toDateTime64(1001, 3), 2.)]);
SELECT count() FROM timeSeriesTags({CLICKHOUSE_DATABASE:Identifier}.ts_lc_uuid);
INSERT INTO ts_lc_uuid (metric_name, tags, samples) VALUES ('up', {'job': 'db'}, [(toDateTime64(1002, 3), 1.)]);
SELECT count() FROM timeSeriesTags({CLICKHOUSE_DATABASE:Identifier}.ts_lc_uuid);
SELECT countIf(id != toLowCardinality(reinterpretAsUUID(sipHash128(tags)))), uniqExact(id) FROM timeSeriesTags({CLICKHOUSE_DATABASE:Identifier}.ts_lc_uuid);

SELECT '--- version 15, the default Tuple(UInt64, UUID) id: a 128-bit hash of tags ---';
CREATE TABLE ts_v15_tuple ENGINE = TimeSeries
SETTINGS version = 15, tags_to_columns = {'job': 'job'}, tags_bucket_step_seconds = 3600, recent_samples_ttl_seconds = 0
TAGS INNER ENGINE = MergeTree ORDER BY (metric_name, id);
INSERT INTO ts_v15_tuple (metric_name, tags, samples) VALUES
    ('up', {'job': 'api'}, [(toDateTime64(1000, 3), 1.)]),
    ('', {'__name__': 'up', 'job': 'web'}, [(toDateTime64(1100, 3), 1.), (toDateTime64(4100, 3), 1.)]);
SELECT count() FROM timeSeriesTags({CLICKHOUSE_DATABASE:Identifier}.ts_v15_tuple);
INSERT INTO ts_v15_tuple (metric_name, tags, samples) VALUES ('up', {'job': 'api'}, [(toDateTime64(1001, 3), 2.)]);
SELECT count() FROM timeSeriesTags({CLICKHOUSE_DATABASE:Identifier}.ts_v15_tuple);
SELECT countIf(id != tuple(sipHash64(metric_name), reinterpretAsUUID(sipHash128(tags)))), uniqExact(id) FROM timeSeriesTags({CLICKHOUSE_DATABASE:Identifier}.ts_v15_tuple);

DROP TABLE ts_uuid, ts_tuple, ts_job_tag, ts_job_column, ts_metric_name, ts_v12_uuid, ts_v12_job_tag, ts_tuple64, ts_tuple64lc, ts_uint128, ts_fixed16, ts_lc_uuid, ts_v15_tuple;
