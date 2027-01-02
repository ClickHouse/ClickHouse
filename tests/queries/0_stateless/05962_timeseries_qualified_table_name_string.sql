-- Tags: no-fasttest
-- Tag no-fasttest: PromQL needs ANTLR4, which is disabled in the fast-test build.

SET allow_experimental_time_series_table = 1;

DROP DATABASE IF EXISTS {CLICKHOUSE_DATABASE_1:Identifier};
CREATE DATABASE {CLICKHOUSE_DATABASE_1:Identifier};

CREATE TABLE ts ENGINE = TimeSeries;
CREATE TABLE {CLICKHOUSE_DATABASE_1:Identifier}.ts ENGINE = TimeSeries;

INSERT INTO ts (metric_name, tags, samples) VALUES ('m_current', map(), [(toDateTime64(1, 3), 11.)]);
INSERT INTO {CLICKHOUSE_DATABASE_1:Identifier}.ts (metric_name, tags, samples) VALUES ('m_other', map(), [(toDateTime64(1, 3), 22.)]);

-- Parallel replicas are disabled for this query: the initiator sends the argument of `timeSeriesSamples` to the
-- replicas unqualified, so they look the table up in the `default` database, see https://github.com/ClickHouse/ClickHouse/issues/118130.
SELECT 'unqualified', sum(arraySum(x -> x.2, samples)) FROM timeSeriesSamples('ts') SETTINGS enable_parallel_replicas = 0;
SELECT 'two_strings', sum(arraySum(x -> x.2, samples)) FROM timeSeriesSamples({CLICKHOUSE_DATABASE_1:String}, 'ts');
SELECT 'one_qualified_string', sum(arraySum(x -> x.2, samples)) FROM timeSeriesSamples({CLICKHOUSE_DATABASE_1:String} || '.ts');
SELECT 'tags', metric_name FROM timeSeriesTags({CLICKHOUSE_DATABASE_1:String} || '.ts');
SELECT 'selector', sum(arraySum(x -> x.2, samples)) FROM timeSeriesSelector({CLICKHOUSE_DATABASE_1:String} || '.ts', 'm_other', min_time = 0, max_time = 10, return_columns = 'id_samples');
SELECT 'prometheus_query', value FROM prometheusQuery({CLICKHOUSE_DATABASE_1:String} || '.ts', 'm_other', time = 10);

DROP TABLE ts;
DROP DATABASE {CLICKHOUSE_DATABASE_1:Identifier};
