-- Tags: no-fasttest, no-replicated-database
-- Tag no-fasttest: PromQL needs ANTLR4, which is disabled in the fast-test build.
-- Tag no-replicated-database: the test replays stored definitions with `DETACH TABLE` + `ATTACH TABLE`,
--                             and `DatabaseReplicated::checkQueryValid` rejects a non-permanent `DETACH TABLE`.

-- An unqualified `TimeSeries` table in `CREATE TABLE ... AS timeSeriesSelector(...)`, `AS prometheusQuery(...)`,
-- `AS timeSeriesFindMetricFamilies(...)`, or in the query of a view over them or over `timeSeriesTags(...)` and the other
-- target table functions, gets the current database when the definition is stored, as the tables of a view's query do:
-- the definition is replayed, and the view is read, under other databases.

SET enable_time_series_table = 1;

CREATE TABLE ts ENGINE = TimeSeries;
INSERT INTO ts (metric_name, tags, samples) SELECT 'up', map('job', 'prometheus'), [(1000, 42)];
-- The metric families table is written directly: an insert into the `TimeSeries` table writes samples only. The name is
-- qualified because an asynchronous insert through a table function resolves an unqualified name in the default database.
INSERT INTO TABLE FUNCTION timeSeriesMetricFamilies({CLICKHOUSE_DATABASE:Identifier}.ts) (metric_family, type, unit, help) VALUES ('up', 'gauge', '', 'source');

CREATE TABLE t_sel AS timeSeriesSelector(ts, 'up', min_time = 0, max_time = 9999999999, return_columns = 'id_timestamp_value');
CREATE TABLE t_sel_string AS timeSeriesSelector('ts', 'up', min_time = 0, max_time = 9999999999, return_columns = 'id_timestamp_value');
CREATE TABLE t_pq AS prometheusQuery(ts, 'up', time = 1000);
CREATE TABLE t_pqr AS prometheusQueryRange(ts, 'up', start_time = 1000, end_time = 1300, step = 60);
CREATE TABLE t_fmf AS timeSeriesFindMetricFamilies(ts);

-- A name given with its database is left as written.
CREATE TABLE t_sel_qualified AS timeSeriesSelector({CLICKHOUSE_DATABASE:Identifier}.ts, 'up', min_time = 0, max_time = 9999999999, return_columns = 'id_timestamp_value');
CREATE TABLE t_sel_with_database AS timeSeriesSelector({CLICKHOUSE_DATABASE:String}, ts, 'up', min_time = 0, max_time = 9999999999, return_columns = 'id_timestamp_value');

-- `currentDatabase()` is evaluated when the definition is stored, as for `merge`.
CREATE TABLE t_pq_current_database AS prometheusQuery(currentDatabase(), 'ts', 'up', time = 1000);

CREATE VIEW v_tags AS SELECT metric_name, tags['job'] FROM timeSeriesTags(ts);
-- An empty database means the current one.
CREATE VIEW v_tags_empty_database AS SELECT metric_name, tags['job'] FROM timeSeriesTags('', ts);

-- The syntax of the versions before 27.1: the arguments after the query or the selector are positional.
CREATE VIEW v_pq_previous_syntax AS SELECT value FROM prometheusQuery(ts, 'up', 1000);
CREATE VIEW v_sel_previous_syntax AS SELECT count() FROM timeSeriesSelector(ts, 'up', 0, 9999999999, 'timestamp_and_value');

SELECT name, replaceAll(extract(create_table_query, ' AS (.*)$'), currentDatabase(), 'db')
FROM system.tables WHERE database = currentDatabase() AND (name LIKE 't\_%' OR name LIKE 'v\_%') ORDER BY name
FORMAT TSVRaw;

-- A same-named table with two rows in the database that is current at the replay and at the reads: a definition that
-- had kept the unqualified name would read it. One table per function, and a view.
CREATE DATABASE {CLICKHOUSE_DATABASE_1:Identifier};
USE {CLICKHOUSE_DATABASE_1:Identifier};
CREATE TABLE ts ENGINE = TimeSeries;
INSERT INTO ts (metric_name, tags, samples) SELECT 'up', map('job', 'decoy'), [(1000, 1), (2000, 2)];
INSERT INTO TABLE FUNCTION timeSeriesMetricFamilies({CLICKHOUSE_DATABASE_1:Identifier}.ts) (metric_family, type, unit, help) VALUES ('up', 'gauge', '', 'decoy'), ('decoy', 'counter', '', 'decoy');

DETACH TABLE {CLICKHOUSE_DATABASE:Identifier}.t_sel;
ATTACH TABLE {CLICKHOUSE_DATABASE:Identifier}.t_sel;
DETACH TABLE {CLICKHOUSE_DATABASE:Identifier}.t_pq;
ATTACH TABLE {CLICKHOUSE_DATABASE:Identifier}.t_pq;
DETACH TABLE {CLICKHOUSE_DATABASE:Identifier}.t_fmf;
ATTACH TABLE {CLICKHOUSE_DATABASE:Identifier}.t_fmf;

SELECT 't_sel', value FROM {CLICKHOUSE_DATABASE:Identifier}.t_sel;
SELECT 't_pq', value FROM {CLICKHOUSE_DATABASE:Identifier}.t_pq;
SELECT 't_fmf', metric_family, help FROM {CLICKHOUSE_DATABASE:Identifier}.t_fmf;
SELECT 'v_tags', * FROM {CLICKHOUSE_DATABASE:Identifier}.v_tags;

DROP DATABASE {CLICKHOUSE_DATABASE_1:Identifier};

USE {CLICKHOUSE_DATABASE:Identifier};
DROP TABLE v_tags, v_tags_empty_database, v_pq_previous_syntax, v_sel_previous_syntax;
DROP TABLE t_sel, t_sel_string, t_pq, t_pqr, t_fmf, t_sel_qualified, t_sel_with_database, t_pq_current_database;
DROP TABLE ts;
