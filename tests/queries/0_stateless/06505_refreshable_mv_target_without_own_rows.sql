-- Tags: zookeeper, no-fasttest, no-ordinary-database, no-replicated-database
-- no-fasttest: most engines of external databases are not in that build.
-- no-ordinary-database: a refresh without APPEND exchanges two tables.
-- no-replicated-database: such a database refuses these targets for another reason.

-- A refresh without APPEND exchanges the target with a copy of it, so the target must have its own rows.

CREATE TABLE src (a UInt64) ENGINE = MergeTree ORDER BY a;
INSERT INTO src VALUES (1), (2);
CREATE TABLE base (a UInt64) ENGINE = MergeTree ORDER BY a;

-- Nothing listens at these addresses, and nothing connects to them.
CREATE TABLE t_mysql (a UInt64) ENGINE = MySQL('127.0.0.1:1', 'db', 't', 'user', 'password');
CREATE TABLE t_postgresql (a UInt64) ENGINE = PostgreSQL('127.0.0.1:1', 'db', 't', 'user', 'password');
CREATE TABLE t_mysql_function (a UInt64) AS mysql('127.0.0.1:1', 'db', 't', 'user', 'password');
CREATE TABLE t_sqlite (a UInt64) ENGINE = SQLite('06505_no_such_file.sqlite', 't');
CREATE TABLE t_odbc (a UInt64) ENGINE = ODBC('DSN=06505', 'db', 't');
CREATE TABLE t_jdbc (a UInt64) ENGINE = JDBC('06505', 'db', 't');
CREATE TABLE t_redis (a UInt64) ENGINE = Redis('127.0.0.1:1') PRIMARY KEY a;
CREATE TABLE t_arrow_flight (a UInt64) ENGINE = ArrowFlight('127.0.0.1:1', 't');
CREATE TABLE t_kafka (a UInt64) ENGINE = Kafka('127.0.0.1:1', 'topic', '06505', 'JSONEachRow');
CREATE TABLE t_keeper_map (a UInt64) ENGINE = KeeperMap('/' || currentDatabase() || '/06505') PRIMARY KEY a;
CREATE TABLE t_alias ENGINE = Alias('base');
CREATE TABLE t_buffer (a UInt64) ENGINE = Buffer(currentDatabase(), 'base', 1, 100, 100, 100, 100, 100000, 100000);
CREATE TABLE t_distributed (a UInt64) ENGINE = Distributed(test_shard_localhost, currentDatabase(), 'base');

CREATE MATERIALIZED VIEW v REFRESH AFTER 1 YEAR TO t_mysql EMPTY AS SELECT a FROM src; -- { serverError BAD_ARGUMENTS }
CREATE MATERIALIZED VIEW v REFRESH AFTER 1 YEAR TO t_postgresql EMPTY AS SELECT a FROM src; -- { serverError BAD_ARGUMENTS }
CREATE MATERIALIZED VIEW v REFRESH AFTER 1 YEAR TO t_mysql_function EMPTY AS SELECT a FROM src; -- { serverError BAD_ARGUMENTS }
CREATE MATERIALIZED VIEW v REFRESH AFTER 1 YEAR TO t_sqlite EMPTY AS SELECT a FROM src; -- { serverError BAD_ARGUMENTS }
CREATE MATERIALIZED VIEW v REFRESH AFTER 1 YEAR TO t_odbc EMPTY AS SELECT a FROM src; -- { serverError BAD_ARGUMENTS }
CREATE MATERIALIZED VIEW v REFRESH AFTER 1 YEAR TO t_jdbc EMPTY AS SELECT a FROM src; -- { serverError BAD_ARGUMENTS }
CREATE MATERIALIZED VIEW v REFRESH AFTER 1 YEAR TO t_redis EMPTY AS SELECT a FROM src; -- { serverError BAD_ARGUMENTS }
CREATE MATERIALIZED VIEW v REFRESH AFTER 1 YEAR TO t_arrow_flight EMPTY AS SELECT a FROM src; -- { serverError BAD_ARGUMENTS }
CREATE MATERIALIZED VIEW v REFRESH AFTER 1 YEAR TO t_kafka EMPTY AS SELECT a FROM src; -- { serverError BAD_ARGUMENTS }
CREATE MATERIALIZED VIEW v REFRESH AFTER 1 YEAR TO t_keeper_map EMPTY AS SELECT a FROM src; -- { serverError BAD_ARGUMENTS }
CREATE MATERIALIZED VIEW v REFRESH AFTER 1 YEAR TO t_alias EMPTY AS SELECT a FROM src; -- { serverError BAD_ARGUMENTS }
CREATE MATERIALIZED VIEW v REFRESH AFTER 1 YEAR TO t_buffer EMPTY AS SELECT a FROM src; -- { serverError BAD_ARGUMENTS }
CREATE MATERIALIZED VIEW v REFRESH AFTER 1 YEAR TO t_distributed EMPTY AS SELECT a FROM src; -- { serverError BAD_ARGUMENTS }

-- The same engines for an inner table, which is not created then.
CREATE MATERIALIZED VIEW v REFRESH AFTER 1 YEAR (a UInt64) ENGINE = MySQL('127.0.0.1:1', 'db', 't', 'user', 'password') EMPTY AS SELECT a FROM src; -- { serverError BAD_ARGUMENTS }
CREATE MATERIALIZED VIEW v REFRESH AFTER 1 YEAR (a UInt64) ENGINE = SQLite('06505_no_such_file.sqlite', 't') EMPTY AS SELECT a FROM src; -- { serverError BAD_ARGUMENTS }
CREATE MATERIALIZED VIEW v REFRESH AFTER 1 YEAR (a UInt64) ENGINE = ODBC('DSN=06505', 'db', 't') EMPTY AS SELECT a FROM src; -- { serverError BAD_ARGUMENTS }
CREATE MATERIALIZED VIEW v REFRESH AFTER 1 YEAR (a UInt64) ENGINE = JDBC('06505', 'db', 't') EMPTY AS SELECT a FROM src; -- { serverError BAD_ARGUMENTS }
CREATE MATERIALIZED VIEW v REFRESH AFTER 1 YEAR (a UInt64) ENGINE = Redis('127.0.0.1:1') PRIMARY KEY a EMPTY AS SELECT a FROM src; -- { serverError BAD_ARGUMENTS }
CREATE MATERIALIZED VIEW v REFRESH AFTER 1 YEAR (a UInt64) ENGINE = ArrowFlight('127.0.0.1:1', 't') EMPTY AS SELECT a FROM src; -- { serverError BAD_ARGUMENTS }
CREATE MATERIALIZED VIEW v REFRESH AFTER 1 YEAR (a UInt64) ENGINE = Kafka('127.0.0.1:1', 'topic', '06505', 'JSONEachRow') EMPTY AS SELECT a FROM src; -- { serverError BAD_ARGUMENTS }
CREATE MATERIALIZED VIEW v REFRESH AFTER 1 YEAR (a UInt64) ENGINE = KeeperMap('/' || currentDatabase() || '/06505') PRIMARY KEY a EMPTY AS SELECT a FROM src; -- { serverError BAD_ARGUMENTS }
CREATE MATERIALIZED VIEW v REFRESH AFTER 1 YEAR ENGINE = Buffer(currentDatabase(), 'base', 1, 100, 100, 100, 100, 100000, 100000) EMPTY AS SELECT a FROM src; -- { serverError BAD_ARGUMENTS }
CREATE MATERIALIZED VIEW v REFRESH AFTER 1 YEAR ENGINE = PostgreSQL('127.0.0.1:1', 'db', 't', 'user', 'password') EMPTY AS SELECT a FROM src; -- { serverError BAD_ARGUMENTS }
CREATE MATERIALIZED VIEW v REFRESH AFTER 1 YEAR ENGINE = MongoDB('127.0.0.1:1', 'db', 't', 'user', 'password') EMPTY AS SELECT a FROM src; -- { serverError BAD_ARGUMENTS }
CREATE MATERIALIZED VIEW v REFRESH AFTER 1 YEAR ENGINE = MSSQL('127.0.0.1:1', 'db', 't', 'user', 'password') EMPTY AS SELECT a FROM src; -- { serverError BAD_ARGUMENTS }
CREATE MATERIALIZED VIEW v REFRESH AFTER 1 YEAR ENGINE = Oracle('127.0.0.1:1', 'db', 't', 'user', 'password') EMPTY AS SELECT a FROM src; -- { serverError BAD_ARGUMENTS }
CREATE MATERIALIZED VIEW v REFRESH AFTER 1 YEAR ENGINE = Elasticsearch('http://127.0.0.1:1', 't') EMPTY AS SELECT a FROM src; -- { serverError BAD_ARGUMENTS }
CREATE MATERIALIZED VIEW v REFRESH AFTER 1 YEAR ENGINE = YTsaurus('http://127.0.0.1:1', '//tmp/t', 'token') EMPTY AS SELECT a FROM src; -- { serverError BAD_ARGUMENTS }
CREATE MATERIALIZED VIEW v REFRESH AFTER 1 YEAR ENGINE = NATS SETTINGS nats_url = '127.0.0.1:1', nats_subjects = 's', nats_format = 'JSONEachRow' EMPTY AS SELECT a FROM src; -- { serverError BAD_ARGUMENTS }
CREATE MATERIALIZED VIEW v REFRESH AFTER 1 YEAR ENGINE = Pulsar SETTINGS pulsar_service_url = 'pulsar://127.0.0.1:1', pulsar_topic_list = 't', pulsar_format = 'JSONEachRow' EMPTY AS SELECT a FROM src; -- { serverError BAD_ARGUMENTS }
CREATE MATERIALIZED VIEW v REFRESH AFTER 1 YEAR ENGINE = Merge(currentDatabase(), 'base') EMPTY AS SELECT a FROM src; -- { serverError BAD_ARGUMENTS }
CREATE MATERIALIZED VIEW v REFRESH AFTER 1 YEAR ENGINE = Remote('127.0.0.1', currentDatabase(), 'base') EMPTY AS SELECT a FROM src; -- { serverError BAD_ARGUMENTS }
CREATE MATERIALIZED VIEW v REFRESH AFTER 1 YEAR ENGINE = Distributed(test_shard_localhost, currentDatabase(), 'base') EMPTY AS SELECT a FROM src; -- { serverError BAD_ARGUMENTS }
SELECT 'inner tables', count() FROM system.tables WHERE database = currentDatabase() AND name LIKE '.%inner%';

-- A target that is a view: only a view that is not refreshable and has an inner table with its own rows is accepted.
CREATE MATERIALIZED VIEW mv_to TO base AS SELECT a FROM src;
CREATE MATERIALIZED VIEW mv_buffer ENGINE = Buffer(currentDatabase(), 'base', 1, 100, 100, 100, 100, 100000, 100000) AS SELECT a FROM src;
CREATE MATERIALIZED VIEW mv_inner ENGINE = MergeTree ORDER BY a AS SELECT a FROM src;
CREATE MATERIALIZED VIEW rmv_inner REFRESH AFTER 1 YEAR ENGINE = MergeTree ORDER BY a EMPTY AS SELECT a FROM src;
CREATE MATERIALIZED VIEW v REFRESH AFTER 1 YEAR TO mv_to EMPTY AS SELECT a FROM src; -- { serverError BAD_ARGUMENTS }
CREATE MATERIALIZED VIEW v REFRESH AFTER 1 YEAR TO mv_buffer EMPTY AS SELECT a FROM src; -- { serverError BAD_ARGUMENTS }
CREATE MATERIALIZED VIEW v REFRESH AFTER 1 YEAR TO rmv_inner EMPTY AS SELECT a FROM src; -- { serverError BAD_ARGUMENTS }
CREATE MATERIALIZED VIEW v_inner REFRESH AFTER 1 YEAR TO mv_inner EMPTY AS SELECT a FROM src;
SYSTEM REFRESH VIEW v_inner;
SYSTEM WAIT VIEW v_inner;
SYSTEM REFRESH VIEW v_inner;
SYSTEM WAIT VIEW v_inner;
SELECT 'two refreshes', a FROM v_inner ORDER BY a;
-- The view that replaces another one is checked too, and the old view stays.
CREATE OR REPLACE MATERIALIZED VIEW v_inner REFRESH AFTER 1 YEAR TO t_alias EMPTY AS SELECT a FROM src; -- { serverError BAD_ARGUMENTS }
SELECT 'after CREATE OR REPLACE', a FROM v_inner ORDER BY a;

-- A copy of a TimeSeries table has its own inner tables, but it writes to the same external ones.
SET enable_time_series_table = 1;
CREATE TABLE samples (id UUID, timestamp DateTime64(3), value Float64) ENGINE = MergeTree ORDER BY (id, timestamp);
CREATE TABLE ts_external ENGINE = TimeSeries SETTINGS version = 9 SAMPLES samples;
CREATE TABLE ts_buffer ENGINE = TimeSeries SETTINGS version = 9 SAMPLES ENGINE = Buffer(currentDatabase(), 'samples', 1, 100, 100, 100, 100, 100000, 100000);
CREATE TABLE ts_expression ENGINE = TimeSeries SETTINGS version = 9
    SAMPLES ENGINE = Buffer(currentDatabase(), if(currentDatabase() = 'default', '', 'samples'), 1, 100, 100, 100, 100, 100000, 100000);
CREATE TABLE ts_inner ENGINE = TimeSeries;
CREATE TABLE ts_src (a UInt64) ENGINE = MergeTree ORDER BY a;
CREATE MATERIALIZED VIEW v REFRESH AFTER 1 YEAR TO ts_external EMPTY AS SELECT 'm' AS metric_name; -- { serverError BAD_ARGUMENTS }
CREATE MATERIALIZED VIEW v REFRESH AFTER 1 YEAR TO ts_buffer EMPTY AS SELECT 'm' AS metric_name; -- { serverError BAD_ARGUMENTS }
CREATE MATERIALIZED VIEW v REFRESH AFTER 1 YEAR TO ts_expression EMPTY AS SELECT 'm' AS metric_name; -- { serverError BAD_ARGUMENTS }
CREATE MATERIALIZED VIEW v_ts REFRESH AFTER 1 YEAR TO ts_inner EMPTY AS
    SELECT 'm' AS metric_name, map('k', 'v')::Map(String, String) AS tags, [(toDateTime64(a, 3), a::Float64)] AS samples FROM ts_src
    SETTINGS enable_time_series_table = 1;
INSERT INTO ts_src VALUES (1);
SYSTEM REFRESH VIEW v_ts;
SYSTEM WAIT VIEW v_ts;
SELECT 'refresh of TimeSeries', arrayMap(x -> x.2, samples) FROM v_ts;
TRUNCATE TABLE ts_src;
INSERT INTO ts_src VALUES (2);
SYSTEM REFRESH VIEW v_ts;
SYSTEM WAIT VIEW v_ts;
SELECT 'refresh of TimeSeries', arrayMap(x -> x.2, samples) FROM v_ts;

-- APPEND, and a Buffer without a destination.
CREATE MATERIALIZED VIEW v_append REFRESH AFTER 1 YEAR APPEND TO t_alias EMPTY AS SELECT a FROM src;
CREATE MATERIALIZED VIEW v_append_kafka REFRESH AFTER 1 YEAR APPEND TO t_kafka EMPTY AS SELECT a FROM src;
CREATE MATERIALIZED VIEW v_append_kafka_inner REFRESH AFTER 1 YEAR APPEND (a UInt64) ENGINE = Kafka('127.0.0.1:1', 'topic', '06505', 'JSONEachRow') EMPTY AS SELECT a FROM src;
CREATE MATERIALIZED VIEW v_buffer REFRESH AFTER 1 YEAR ENGINE = Buffer('', '', 1, 100000, 100000, 100000, 100000, 100000000, 100000000) EMPTY AS SELECT a FROM src;
SYSTEM REFRESH VIEW v_buffer;
SYSTEM WAIT VIEW v_buffer;
SYSTEM REFRESH VIEW v_buffer;
SYSTEM WAIT VIEW v_buffer;
SELECT 'two refreshes, Buffer', a FROM v_buffer ORDER BY a;

-- A view that exists already is not checked when it is attached or restored.
CREATE TABLE t (a UInt64) ENGINE = MergeTree ORDER BY a;
CREATE MATERIALIZED VIEW v REFRESH AFTER 1 YEAR TO t EMPTY AS SELECT a FROM src;
EXCHANGE TABLES t AND t_alias;
DETACH TABLE v;
ATTACH TABLE v;
BACKUP TABLE v TO Memory('v') FORMAT Null;
DROP TABLE v;
RESTORE TABLE v FROM Memory('v') FORMAT Null;
SELECT 'restored', name FROM system.tables WHERE database = currentDatabase() AND name = 'v';

DROP TABLE v, v_buffer, v_append_kafka_inner, v_append_kafka, v_append, v_ts, v_inner, rmv_inner, mv_inner, mv_buffer, mv_to, ts_inner, ts_expression, ts_buffer, ts_external, ts_src, samples;
DROP TABLE t_keeper_map, t_kafka, t_arrow_flight, t_redis, t_jdbc, t_odbc, t_sqlite;
DROP TABLE t_alias, t, t_distributed, t_buffer, t_mysql_function, t_postgresql, t_mysql, base, src;
