-- Tags: no-fasttest
-- Tag no-fasttest: the `TimeSeries` engine is disabled in the fast-test build.

-- Reading a `TimeSeries` table rebuilds its `tags` column from the columns of the inner tags table.
-- The read builds a reduced map holding only the keys that are looked up, but only while every use
-- of `tags` is a constant lookup `tags['<key>']`; any other use of `tags` makes it build the whole
-- map. The filters applied outside the query tree (a row policy, the `additional_table_filters`
-- setting) are inspected for such lookups too, so that they keep filtering on real tag values.
-- Whichever map the read builds, `tags['<key>']` must return the value of that tag and the filter
-- must select the same rows. Every filter below that reads a tag reads one that the query's own
-- projection does not, so if its use of `tags` were missed while collecting the keys, the reduced map
-- would not hold that tag, the lookup would return '' and the filter would select no rows at all.
-- Behaviour source: the `tags` column of a `TimeSeries` table contains all the tags of a time series
-- (docs/reference/engines/table-engines/integrations/time-series.mdx, "The `tags` column"), and
-- `additional_table_filters` is "an additional filter expression that is applied after reading from
-- the specified table" (its description in src/Core/Settings.cpp).

SET allow_experimental_time_series_table = 1;

DROP TABLE IF EXISTS ts_tags_filter;
CREATE TABLE ts_tags_filter ENGINE = TimeSeries SETTINGS recent_samples_ttl_seconds = 0;

INSERT INTO ts_tags_filter (metric_name, tags, samples) VALUES
    ('m', map('env', 'prod', 'region', 'eu'), [(toDateTime64(100, 3), 1)]),
    ('m', map('env', 'dev', 'region', 'us'), [(toDateTime64(100, 3), 2)]);

SELECT '-- a filter that does not mention tags keeps both series, each with its own env';
SELECT tags['env'] FROM ts_tags_filter ORDER BY 1
SETTINGS additional_table_filters = {'ts_tags_filter': 'metric_name = \'m\''};

SELECT '-- a constant key: the filter is applied to the real value of a tag the query never reads';
SELECT tags['env'] FROM ts_tags_filter ORDER BY 1
SETTINGS additional_table_filters = {'ts_tags_filter': 'tags[\'region\'] = \'eu\''};

SELECT '-- a non-constant key naming a tag the query never reads: filtered on the real value';
SELECT tags['env'] FROM ts_tags_filter ORDER BY 1
SETTINGS additional_table_filters = {'ts_tags_filter': 'tags[concat(\'reg\', \'ion\')] = \'eu\''};

SELECT '-- a table-qualified lookup of a tag the query never reads: filtered on the real value';
SELECT tags['env'] FROM ts_tags_filter ORDER BY 1
SETTINGS additional_table_filters = {'ts_tags_filter': 'ts_tags_filter.tags[\'region\'] = \'us\''};

SELECT '-- an arrayElement that is not a tags lookup leaves the result unchanged';
SELECT tags['env'] FROM ts_tags_filter ORDER BY 1
SETTINGS additional_table_filters = {'ts_tags_filter': 'arrayElement([\'a\', \'b\'], 2) = \'b\''};

SELECT '-- the key of the tags map is a String, a number is rejected';
SELECT count() FROM ts_tags_filter
SETTINGS additional_table_filters = {'ts_tags_filter': 'tags[1] = \'\''}; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }

DROP TABLE ts_tags_filter;
