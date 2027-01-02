-- Tags: no-fasttest
-- Tag no-fasttest: PromQL needs ANTLR4, which is disabled in the fast-test build.

-- `RESTORE ... AS` renames the `TimeSeries` table in the arguments of the table functions over it, as it renames
-- the tables of a view's query: a restored view reads the restored `TimeSeries` table.

SET enable_time_series_table = 1;

CREATE TABLE ts ENGINE = TimeSeries;
INSERT INTO ts (metric_name, tags, samples) SELECT 'up', map('job', 'prometheus'), [(1000, 42)];

-- The table is named in different ways, and a renamed table is written as 'database', 'table'.
CREATE VIEW v_sel AS SELECT count() FROM timeSeriesSelector(currentDatabase(), ts, 'up', min_time = 0, max_time = 9999999999, return_columns = 'id_timestamp_value');
CREATE VIEW v_tags AS SELECT metric_name, tags['job'] FROM timeSeriesTags(currentDatabase(), 'ts');
CREATE VIEW v_pq AS SELECT value FROM prometheusQuery(ts, 'up', time = 1000);
-- The syntax of the versions before 27.1: the arguments after the query or the selector are positional.
CREATE VIEW v_pq_previous_syntax AS SELECT value FROM prometheusQuery(currentDatabase(), 'ts', 'up', 1000);
CREATE VIEW v_sel_previous_syntax AS SELECT count() FROM timeSeriesSelector(ts, 'up', 0, 9999999999, 'timestamp_and_value');

BACKUP TABLE ts, TABLE v_sel, TABLE v_tags, TABLE v_pq, TABLE v_pq_previous_syntax, TABLE v_sel_previous_syntax
TO Memory('backup') FORMAT Null;
RESTORE TABLE ts AS ts_restored, TABLE v_sel AS v_sel_restored, TABLE v_tags AS v_tags_restored, TABLE v_pq AS v_pq_restored,
    TABLE v_pq_previous_syntax AS v_pq_previous_syntax_restored, TABLE v_sel_previous_syntax AS v_sel_previous_syntax_restored
FROM Memory('backup') FORMAT Null;

SELECT name, replaceAll(extract(create_table_query, ' AS (.*)$'), currentDatabase(), 'db')
FROM system.tables WHERE database = currentDatabase() AND name LIKE 'v\_%\_restored' ORDER BY name
FORMAT TSVRaw;

-- One more time series in the source table only: a restored view which still named the source table would read it.
INSERT INTO ts (metric_name, tags, samples) SELECT 'up', map('job', 'source'), [(1000, 7)];

SELECT 'v_sel', * FROM v_sel_restored;
SELECT 'v_pq_previous_syntax', * FROM v_pq_previous_syntax_restored;

DROP TABLE v_sel, v_tags, v_pq, v_pq_previous_syntax, v_sel_previous_syntax;
DROP TABLE v_sel_restored, v_tags_restored, v_pq_restored, v_pq_previous_syntax_restored, v_sel_previous_syntax_restored;
DROP TABLE ts, ts_restored;
