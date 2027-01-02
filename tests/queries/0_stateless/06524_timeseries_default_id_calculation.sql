-- An `INSERT` into a `TimeSeries` table calculates the default `id` directly from the tags, without evaluating the default
-- expression. The identifiers are stored, so they must be the same as the expression gives. `sipHash128Keyed` with zero keys
-- calculates the same hash as `sipHash128`, but one row at a time.

SET allow_experimental_time_series_table = 1;
SET log_queries = 1;

DROP TABLE IF EXISTS series, ts_default, ts_low_cardinality, ts_uuid, ts_uint128, ts_fixed_string, ts_uint64, ts_custom;

CREATE TABLE series (metric_name String, tags Map(String, String)) ENGINE = Memory;

-- 0 to 22 tags in descending order, values of 0 to 40 bytes. A tag with an empty value is dropped.
-- Every third series has tag names that no other series has.
INSERT INTO series
SELECT
    'metric_' || toString(number % 7),
    mapFromArrays(
        arrayMap(i -> if(number % 3 = 0, 'tag_' || toString(number) || '_', 'tag_') || toString(99 - i), range(number % 23)),
        arrayMap(i -> substring(repeat(hex(cityHash64(number, i)), 3), 1, cityHash64(i, number) % 41), range(number % 23)))
FROM numbers(600);

INSERT INTO series VALUES
    ('repeated_tag', {'b': '2', 'a': '1', 'b': '2'}),
    ('', {'z': '1', '__name__': 'name_in_tags', 'A': '2'});
INSERT INTO series SELECT 'long_value', map('a', repeat('x', 100000));

CREATE TABLE ts_default ENGINE = TimeSeries;
CREATE TABLE ts_low_cardinality ENGINE = TimeSeries TAGS INNER COLUMNS (id Tuple(UInt64, LowCardinality(UUID)));
CREATE TABLE ts_uuid ENGINE = TimeSeries TAGS INNER COLUMNS (id UUID);
CREATE TABLE ts_uint128 ENGINE = TimeSeries TAGS INNER COLUMNS (id UInt128);
CREATE TABLE ts_fixed_string ENGINE = TimeSeries TAGS INNER COLUMNS (id FixedString(16));
CREATE TABLE ts_uint64 ENGINE = TimeSeries TAGS INNER COLUMNS (id UInt64);
CREATE TABLE ts_custom ENGINE = TimeSeries
    TAGS INNER COLUMNS (id Tuple(UInt64, UUID) DEFAULT tuple(sipHash64(metric_name), reinterpretAsUUID(sipHash128(tags, 'custom'))));

INSERT INTO ts_default (metric_name, tags, samples) SELECT metric_name, tags, [(toDateTime64(1000, 3), 1.)] FROM series;
INSERT INTO ts_low_cardinality (metric_name, tags, samples) SELECT metric_name, tags, [(toDateTime64(1000, 3), 1.)] FROM series;
INSERT INTO ts_uuid (metric_name, tags, samples) SELECT metric_name, tags, [(toDateTime64(1000, 3), 1.)] FROM series;
INSERT INTO ts_uint128 (metric_name, tags, samples) SELECT metric_name, tags, [(toDateTime64(1000, 3), 1.)] FROM series;
INSERT INTO ts_fixed_string (metric_name, tags, samples) SELECT metric_name, tags, [(toDateTime64(1000, 3), 1.)] FROM series;
INSERT INTO ts_uint64 (metric_name, tags, samples) SELECT metric_name, tags, [(toDateTime64(1000, 3), 1.)] FROM series;
INSERT INTO ts_custom (metric_name, tags, samples) SELECT metric_name, tags, [(toDateTime64(1000, 3), 1.)] FROM series;

-- The number of series, then the numbers of identifiers different from the expression and from its variant with `sipHash128Keyed`.
SELECT 'default', uniqExact(id),
    countIf(id != tuple(sipHash64(metric_name), reinterpretAsUUID(sipHash128(tags)))),
    countIf(id != tuple(sipHash64(metric_name), reinterpretAsUUID(sipHash128Keyed((0::UInt64, 0::UInt64), tags))))
FROM timeSeriesTags({CLICKHOUSE_DATABASE:String}, 'ts_default');

SELECT 'Tuple(UInt64, LowCardinality(UUID))', uniqExact(id),
    countIf(id != tuple(sipHash64(metric_name), toLowCardinality(reinterpretAsUUID(sipHash128(tags))))),
    countIf(id != tuple(sipHash64(metric_name), toLowCardinality(reinterpretAsUUID(sipHash128Keyed((0::UInt64, 0::UInt64), tags)))))
FROM timeSeriesTags({CLICKHOUSE_DATABASE:String}, 'ts_low_cardinality');

SELECT 'UUID', uniqExact(id),
    countIf(id != reinterpretAsUUID(sipHash128(tags))),
    countIf(id != reinterpretAsUUID(sipHash128Keyed((0::UInt64, 0::UInt64), tags)))
FROM timeSeriesTags({CLICKHOUSE_DATABASE:String}, 'ts_uuid');

SELECT 'UInt128', uniqExact(id),
    countIf(id != reinterpretAsUInt128(sipHash128(tags))),
    countIf(id != reinterpretAsUInt128(sipHash128Keyed((0::UInt64, 0::UInt64), tags)))
FROM timeSeriesTags({CLICKHOUSE_DATABASE:String}, 'ts_uint128');

SELECT 'FixedString(16)', uniqExact(id),
    countIf(id != sipHash128(tags)),
    countIf(id != sipHash128Keyed((0::UInt64, 0::UInt64), tags))
FROM timeSeriesTags({CLICKHOUSE_DATABASE:String}, 'ts_fixed_string');

-- These identifiers are calculated by the expression.
SELECT 'UInt64', uniqExact(id), countIf(id != sipHash64(tags))
FROM timeSeriesTags({CLICKHOUSE_DATABASE:String}, 'ts_uint64');

SELECT 'custom expression', uniqExact(id), countIf(id != tuple(sipHash64(metric_name), reinterpretAsUUID(sipHash128(tags, 'custom'))))
FROM timeSeriesTags({CLICKHOUSE_DATABASE:String}, 'ts_custom');

SELECT metric_name, mapKeys(tags) FROM timeSeriesTags({CLICKHOUSE_DATABASE:String}, 'ts_default')
WHERE metric_name IN ('repeated_tag', 'name_in_tags') GROUP BY ALL ORDER BY ALL;

-- Whether the `INSERT` evaluated a hash function of an expression: only the last two tables need one.
SYSTEM FLUSH LOGS query_log;
SELECT extract(query, '^INSERT INTO (ts_[a-z0-9_]+)') AS table, arrayExists(f -> f LIKE 'sipHash%', used_functions)
FROM system.query_log
WHERE current_database = currentDatabase() AND event_date >= yesterday() AND type = 'QueryFinish' AND is_initial_query
    AND query LIKE 'INSERT INTO ts\_%'
ORDER BY ALL;

DROP TABLE series, ts_default, ts_low_cardinality, ts_uuid, ts_uint128, ts_fixed_string, ts_uint64, ts_custom;
