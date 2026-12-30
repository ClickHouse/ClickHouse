-- Tags: no-parallel-replicas
-- Tag no-parallel-replicas: each replica returns the rows of `timeSeriesTags` again, see https://github.com/ClickHouse/ClickHouse/issues/118130.

-- Continues 06155_time_series_tags_deduplication_key_only: version 12 and other types of the id.

SET allow_experimental_time_series_table = 1;
SET deduplicate_insert = 'disable'; -- a replicated inner table would skip a tags row written again

DROP TABLE IF EXISTS ts_v12_uuid, ts_v12_job_tag, ts_tuple64, ts_tuple64lc, ts_uint128, ts_fixed16, ts_lc_uuid, ts_v15_tuple;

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
INSERT INTO ts_uint128 (metric_name, tags, samples) VALUES
    ('up', {'job': 'api'}, [(toDateTime64(1001, 3), 2.)]),
    ('up', {'job': 'db'}, [(toDateTime64(1002, 3), 1.)]);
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
INSERT INTO ts_fixed16 (metric_name, tags, samples) VALUES
    ('up', {'job': 'api'}, [(toDateTime64(1001, 3), 2.)]),
    ('up', {'job': 'db'}, [(toDateTime64(1002, 3), 1.)]);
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
INSERT INTO ts_lc_uuid (metric_name, tags, samples) VALUES
    ('up', {'job': 'api'}, [(toDateTime64(1001, 3), 2.)]),
    ('up', {'job': 'db'}, [(toDateTime64(1002, 3), 1.)]);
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

DROP TABLE ts_v12_uuid, ts_v12_job_tag, ts_tuple64, ts_tuple64lc, ts_uint128, ts_fixed16, ts_lc_uuid, ts_v15_tuple;
