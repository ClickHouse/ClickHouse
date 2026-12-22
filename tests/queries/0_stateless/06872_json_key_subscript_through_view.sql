-- Tags: no-fasttest

SET enable_analyzer = 1;
SET optimize_functions_to_subcolumns = 1;

DROP VIEW IF EXISTS v_json_key_subscript;
DROP TABLE IF EXISTS t_json_key_subscript;

CREATE TABLE t_json_key_subscript
(
    id UInt64,
    j JSON(k UInt64, i UInt64),
    INDEX idx_i j['i'] TYPE minmax GRANULARITY 1
)
ENGINE = MergeTree ORDER BY j['k']
SETTINGS index_granularity = 1;

INSERT INTO t_json_key_subscript SELECT number, concat('{"k":', toString(number), ',"i":', toString(number), '}') FROM numbers(100);

CREATE VIEW v_json_key_subscript AS SELECT j['k'] AS k, j['i'] AS i FROM t_json_key_subscript;

SELECT count() FROM v_json_key_subscript WHERE k = 42 SETTINGS force_primary_key = 1;
SELECT count() FROM (SELECT j['k'] AS k FROM t_json_key_subscript) WHERE k = 42 SETTINGS force_primary_key = 1;
WITH s AS (SELECT j['k'] AS k FROM t_json_key_subscript) SELECT count() FROM s WHERE k = 42 SETTINGS force_primary_key = 1;
SELECT count() FROM v_json_key_subscript WHERE i = 42 SETTINGS force_data_skipping_indices = 'idx_i';

DROP VIEW v_json_key_subscript;
DROP TABLE t_json_key_subscript;
