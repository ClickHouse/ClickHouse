-- A new `CREATE TABLE ... AS view(SELECT ...)` creates a view with the creator as its definer.
-- A new `CREATE TABLE ... AS f(...)` over a table function that has no table engine is refused.

CREATE TABLE src (x UInt32, s String) ENGINE = MergeTree ORDER BY x;
INSERT INTO src VALUES (1, 'a'), (2, 'b');

CREATE TABLE v_plain AS view(SELECT x, s FROM src WHERE x > 1);
CREATE VIEW v_native DEFINER = CURRENT_USER SQL SECURITY DEFINER AS SELECT x, s FROM src WHERE x > 1;

-- The declared columns are the columns of the view.
CREATE TABLE v_cols (x UInt64, s String) AS view(SELECT x, s FROM src);

CREATE TABLE IF NOT EXISTS v_plain AS view(SELECT 1);

CREATE TABLE v_replace AS view(SELECT 1 AS a);
CREATE OR REPLACE TABLE v_replace AS view(SELECT x FROM src WHERE x = 1);

CREATE TABLE v_empty EMPTY AS view(SELECT x FROM src);
CREATE TABLE v_comment AS view(SELECT x FROM src) COMMENT 'c';

-- No `REPLACE VIEW` statement exists.
REPLACE TABLE v_plain AS view(SELECT 1); -- { serverError SUPPORT_IS_DISABLED }

CREATE TEMPORARY TABLE v_tmp AS view(SELECT 1); -- { serverError INCORRECT_QUERY }

CREATE TABLE v_idx (x UInt32, INDEX i x TYPE minmax GRANULARITY 1) AS view(SELECT x FROM src); -- { serverError INCORRECT_QUERY }
CREATE TABLE v_constraint (x UInt32, CONSTRAINT c CHECK x > 0) AS view(SELECT x FROM src); -- { serverError INCORRECT_QUERY }

SELECT name, engine, comment, replaceAll(create_table_query, currentDatabase(), 'db')
FROM system.tables WHERE database = currentDatabase() AND name LIKE 'v\_%' ORDER BY name;

-- The query stores what `CREATE VIEW` stores.
SELECT replaceOne(
    (SELECT create_table_query FROM system.tables WHERE database = currentDatabase() AND name = 'v_plain'), 'v_plain', 'v_native')
    = (SELECT create_table_query FROM system.tables WHERE database = currentDatabase() AND name = 'v_native');

SELECT * FROM v_plain ORDER BY ALL;
SELECT toTypeName(x) FROM v_cols LIMIT 1;
SELECT * FROM v_replace;

-- The view reads what the table function reads: a common table expression that a subquery does not see because of
-- `enable_global_with_statement` does not hide the table of the same name there.
CREATE TABLE cte_hidden_in_subquery AS view(
    WITH src AS (SELECT 3 AS x) SELECT x FROM (SELECT x FROM src SETTINGS enable_global_with_statement = 0));
SET enable_global_with_statement = 0;
CREATE TABLE cte_hidden_in_session AS view(WITH src AS (SELECT 3 AS x) SELECT x FROM (SELECT x FROM src));
SET enable_global_with_statement = 1;
CREATE TABLE cte_visible AS view(WITH src AS (SELECT 3 AS x) SELECT x FROM (SELECT x FROM src));

DETACH TABLE cte_hidden_in_subquery;
ATTACH TABLE cte_hidden_in_subquery;
SELECT 'cte_hidden_in_subquery', * FROM cte_hidden_in_subquery ORDER BY ALL;
SELECT 'cte_hidden_in_session', * FROM cte_hidden_in_session ORDER BY ALL;
SELECT 'cte_visible', * FROM cte_visible ORDER BY ALL;

DROP TABLE cte_hidden_in_subquery;
DROP TABLE cte_hidden_in_session;
DROP TABLE cte_visible;

-- Functions without a table engine.
CREATE TABLE r_1 AS numbers(3); -- { serverError SUPPORT_IS_DISABLED }
CREATE TABLE r_2 AS numbers_mt(3); -- { serverError SUPPORT_IS_DISABLED }
CREATE TABLE r_3 AS zeros(3); -- { serverError SUPPORT_IS_DISABLED }
CREATE TABLE r_4 AS zeros_mt(3); -- { serverError SUPPORT_IS_DISABLED }
CREATE TABLE r_5 AS primes(3); -- { serverError SUPPORT_IS_DISABLED }
CREATE TABLE r_6 AS generate_series(1, 3); -- { serverError SUPPORT_IS_DISABLED }
CREATE TABLE r_7 AS generateSeries(1, 3); -- { serverError SUPPORT_IS_DISABLED }
CREATE TABLE r_8 AS values('x UInt8', 1); -- { serverError SUPPORT_IS_DISABLED }
CREATE TABLE r_9 AS VALUES('x UInt8', 1); -- { serverError SUPPORT_IS_DISABLED }
CREATE TABLE r_10 AS format(JSONEachRow, '{"a": 1}'); -- { serverError SUPPORT_IS_DISABLED }
CREATE TABLE r_11 AS input('x UInt8'); -- { serverError SUPPORT_IS_DISABLED }
CREATE TABLE r_12 AS filesystem(); -- { serverError SUPPORT_IS_DISABLED }
CREATE TABLE r_13 AS SQLStandardValues((1, 'a')); -- { serverError SUPPORT_IS_DISABLED }

-- A column list, `OR REPLACE` and `EMPTY` change nothing.
CREATE TABLE r_14 (number UInt64) AS numbers(3); -- { serverError SUPPORT_IS_DISABLED }
CREATE OR REPLACE TABLE r_15 AS numbers(3); -- { serverError SUPPORT_IS_DISABLED }
CREATE TABLE r_16 EMPTY AS numbers(3); -- { serverError SUPPORT_IS_DISABLED }

CREATE TABLE r_17 AS traceView('00000000-0000-0000-0000-000000000001'); -- { serverError SUPPORT_IS_DISABLED }

SET allow_experimental_time_series_table = 1;
CREATE TABLE ts ENGINE = TimeSeries;
CREATE TABLE r_18 AS timeSeriesSelector('ts', 'up', min_time = 0, max_time = 1000, return_columns = 'id_samples'); -- { serverError SUPPORT_IS_DISABLED }
CREATE TABLE r_19 AS prometheusQuery('ts', 'up', 1000); -- { serverError SUPPORT_IS_DISABLED }
CREATE TABLE r_20 AS prometheusQueryRange('ts', 'up', 1000, 2000, 60); -- { serverError SUPPORT_IS_DISABLED }
CREATE TABLE r_21 AS timeSeriesFindMetricFamilies('ts'); -- { serverError SUPPORT_IS_DISABLED }

SELECT count() FROM system.tables WHERE database = currentDatabase() AND name LIKE 'r\_%';

DROP TABLE ts;
DROP TABLE v_plain;
DROP TABLE v_native;
DROP TABLE v_cols;
DROP TABLE v_replace;
DROP TABLE v_empty;
DROP TABLE v_comment;
DROP TABLE src;
