-- A target clause of a `TimeSeries` table takes one of `INNER UUID '<uuid>'`, `INNER COLUMNS (...)`,
-- `[INNER] ENGINE = ...` or the name of an existing table, see the `CREATE TABLE` grammar in
-- docs/reference/engines/table-engines/integrations/time-series.mdx. `INNER COLUMNS` takes a
-- parenthesized list of columns and indexes only, and a target takes one engine and one table name:
-- `SAMPLES` and `DATA` name the same target, so the last statement of the block leaves `SAMPLES b`
-- unparsed. No comment line may stand between those statements: when the parse of a statement
-- throws, the client looks for its test hint only up to the end of the line it started to parse.
SET allow_experimental_time_series_table = 1;

CREATE TABLE t ENGINE = TimeSeries SAMPLES INNER UUID 42; -- { clientError SYNTAX_ERROR }
CREATE TABLE t ENGINE = TimeSeries SAMPLES INNER COLUMNS x; -- { clientError SYNTAX_ERROR }
CREATE TABLE t ENGINE = TimeSeries SAMPLES INNER COLUMNS (); -- { clientError SYNTAX_ERROR }
CREATE TABLE t ENGINE = TimeSeries SAMPLES INNER COLUMNS (id UInt64 ORDER BY id); -- { clientError SYNTAX_ERROR }
CREATE TABLE t ENGINE = TimeSeries SAMPLES INNER COLUMNS (id UInt64, CONSTRAINT c CHECK id > 0); -- { clientError NOT_IMPLEMENTED }
CREATE TABLE t ENGINE = TimeSeries SAMPLES INNER COLUMNS (id UInt64, PROJECTION p (SELECT id)); -- { clientError NOT_IMPLEMENTED }
CREATE TABLE t ENGINE = TimeSeries SAMPLES INNER COLUMNS (id UInt64, PRIMARY KEY id); -- { clientError NOT_IMPLEMENTED }
CREATE TABLE t ENGINE = TimeSeries SAMPLES INNER COLUMNS (id UInt64 PRIMARY KEY); -- { clientError NOT_IMPLEMENTED }
CREATE TABLE t ENGINE = TimeSeries SAMPLES a DATA ENGINE = MergeTree ORDER BY id SAMPLES b; -- { clientError SYNTAX_ERROR }

-- The accepted alternate forms: an index in `INNER COLUMNS`, `INNER ENGINE`, and `ENGINE` without
-- `INNER`. The samples table carries no index of its own by default, and without the two engine
-- clauses the keys below would be `metric_family` and `bucket, metric_name`.
CREATE TABLE ts ENGINE = TimeSeries
    SAMPLES INNER COLUMNS (INDEX idx id TYPE minmax GRANULARITY 1)
    TAGS INNER ENGINE = ReplacingMergeTree PRIMARY KEY bucket ORDER BY (bucket, metric_name, id)
    METRIC FAMILIES ENGINE = ReplacingMergeTree ORDER BY (metric_family, type);
SELECT name, type_full FROM system.data_skipping_indices
WHERE database = currentDatabase() AND table LIKE '.inner_id.samples.%';
SELECT replaceRegexpOne(name, '^\\.inner_id\\.([a-z]+)\\..*$', '\\1') AS inner_table, primary_key, sorting_key
FROM system.tables
WHERE database = currentDatabase() AND name LIKE '.inner_id.%' AND inner_table IN ('metricfamilies', 'tags')
ORDER BY inner_table;
DROP TABLE ts;
