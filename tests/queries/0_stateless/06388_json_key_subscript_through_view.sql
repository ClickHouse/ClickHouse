-- Tags: no-fasttest

SET enable_analyzer = 1;
SET optimize_functions_to_subcolumns = 1;

DROP VIEW IF EXISTS v_json_key_subscript;
DROP TABLE IF EXISTS t_json_key_subscript;

CREATE TABLE t_json_key_subscript
(
    id UInt64,
    j JSON(k UInt64, i UInt64, p UInt64),
    INDEX idx_i j['i'] TYPE minmax GRANULARITY 1
)
ENGINE = MergeTree ORDER BY j['k'] PARTITION BY j['p']
SETTINGS index_granularity = 1;

INSERT INTO t_json_key_subscript SELECT number, concat('{"k":', toString(number), ',"i":', toString(number), ',"p":', toString(number % 5), '}')::JSON FROM numbers(100);

CREATE VIEW v_json_key_subscript AS SELECT j['k'] AS k, j['i'] AS i, j['p'] AS p FROM t_json_key_subscript;

-- Key and index pruning survives when j['k'] is read through a view, subquery or CTE
SELECT count() FROM v_json_key_subscript WHERE k = 42 SETTINGS force_primary_key = 1;
SELECT count() FROM (SELECT j['k'] AS k FROM t_json_key_subscript) WHERE k = 42 SETTINGS force_primary_key = 1;
WITH s AS (SELECT j['k'] AS k FROM t_json_key_subscript) SELECT count() FROM s WHERE k = 42 SETTINGS force_primary_key = 1;
SELECT count() FROM (SELECT k, count() FROM (SELECT j['k'] AS k FROM t_json_key_subscript) GROUP BY k) WHERE k = 42 SETTINGS force_primary_key = 1;
SELECT count() FROM v_json_key_subscript WHERE i = 42 SETTINGS force_data_skipping_indices = 'idx_i';
SELECT count() FROM v_json_key_subscript WHERE p = 3 SETTINGS force_index_by_date = 1;

DROP VIEW v_json_key_subscript;
DROP TABLE t_json_key_subscript;

DROP VIEW IF EXISTS v_json_key_subscript_output;
DROP TABLE IF EXISTS t_json_key_subscript_output;

CREATE TABLE t_json_key_subscript_output (id UInt64, j JSON(k UInt64, payload String))
ENGINE = MergeTree ORDER BY j['k']
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, index_granularity = 8192, index_granularity_bytes = '10Mi';

INSERT INTO t_json_key_subscript_output SELECT number, concat('{"k":', toString(number), ',"payload":"', repeat('x', 1024), '"}')::JSON FROM numbers(1000);

CREATE VIEW v_json_key_subscript_output AS SELECT j['k'] AS k FROM t_json_key_subscript_output;

-- A key path used only for output still reads its subcolumn and not the whole JSON
SELECT sum(j['k']) FROM t_json_key_subscript_output SETTINGS max_bytes_to_read = 100000;
SELECT sum(k) FROM (SELECT j['k'] AS k FROM t_json_key_subscript_output) SETTINGS max_bytes_to_read = 100000;
SELECT sum(k) FROM (SELECT id, j['k'] AS k FROM t_json_key_subscript_output) AS a INNER JOIN numbers(10) AS b ON a.id = b.number SETTINGS max_bytes_to_read = 100000;
SELECT sum(k) FROM v_json_key_subscript_output SETTINGS analyzer_inline_views = 1, max_bytes_to_read = 100000;

-- A filter above an aggregation, window function or `LIMIT` does not reach a key path in its input
SELECT s FROM (SELECT sum(j['k']) AS s FROM t_json_key_subscript_output) WHERE s > 0 SETTINGS max_bytes_to_read = 100000;
SELECT s FROM (SELECT sum(k) AS s FROM (SELECT j['k'] AS k FROM t_json_key_subscript_output)) WHERE s > 0 SETTINGS max_bytes_to_read = 100000;
SELECT sum(k) AS s FROM (SELECT j['k'] AS k FROM t_json_key_subscript_output) HAVING s > 0 SETTINGS max_bytes_to_read = 100000;
SELECT sum(s) FROM (SELECT k % 2 AS g, sum(k) AS s FROM (SELECT j['k'] AS k FROM t_json_key_subscript_output) GROUP BY g) WHERE s > 0 SETTINGS max_bytes_to_read = 100000;
SELECT sum(s) FROM (SELECT sum(j['k']) OVER () AS s FROM t_json_key_subscript_output) WHERE s > 0 SETTINGS max_bytes_to_read = 100000;
SELECT sum(s) FROM (SELECT sum(k) OVER () AS s FROM (SELECT j['k'] AS k FROM t_json_key_subscript_output)) WHERE s > 0 SETTINGS max_bytes_to_read = 100000;
SELECT k FROM (SELECT j['k'] AS k FROM t_json_key_subscript_output) QUALIFY row_number() OVER (ORDER BY k) = 1 SETTINGS max_bytes_to_read = 100000;
SELECT count() FROM (SELECT j['k'] AS k FROM t_json_key_subscript_output LIMIT 10) WHERE k < 1000 SETTINGS max_bytes_to_read = 100000;

DROP VIEW v_json_key_subscript_output;
DROP TABLE t_json_key_subscript_output;
