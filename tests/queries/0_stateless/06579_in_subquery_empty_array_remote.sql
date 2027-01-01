-- https://github.com/ClickHouse/ClickHouse/issues/149013
-- `x IN (SELECT [])` has to work on a shard too, where the text of the query is analyzed again.

DROP VIEW IF EXISTS v_empty_array;
DROP TABLE IF EXISTS t_in_empty_array;

CREATE TABLE t_in_empty_array (id UInt64) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_in_empty_array SELECT number FROM numbers(5);
CREATE VIEW v_empty_array AS SELECT [] AS a;

SELECT 'in', count() FROM remote('127.0.0.{1,2}', currentDatabase(), t_in_empty_array) WHERE id IN (SELECT []);
SELECT 'not in', count() FROM remote('127.0.0.{1,2}', currentDatabase(), t_in_empty_array) WHERE id NOT IN (SELECT []);
SELECT 'serialized plan', count() FROM remote('127.0.0.{1,2}', currentDatabase(), t_in_empty_array) WHERE id NOT IN (SELECT []) SETTINGS serialize_query_plan = 1;
SELECT 'view', count() FROM remote('127.0.0.{1,2}', currentDatabase(), t_in_empty_array) WHERE id NOT IN v_empty_array;
SELECT 'global', count() FROM remote('127.0.0.{1,2}', currentDatabase(), t_in_empty_array) WHERE id GLOBAL NOT IN (SELECT []);
SELECT 'typed', count() FROM remote('127.0.0.{1,2}', currentDatabase(), t_in_empty_array) WHERE id NOT IN (SELECT []::Array(UInt64));

DROP VIEW v_empty_array;
DROP TABLE t_in_empty_array;
