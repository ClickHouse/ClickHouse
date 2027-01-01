-- https://github.com/ClickHouse/ClickHouse/issues/149013
-- `x IN (SELECT [])` has to work on a shard too, where the text of the query is analyzed again.

DROP VIEW IF EXISTS v_empty_array;
DROP TABLE IF EXISTS t_in_empty_array;
DROP TABLE IF EXISTS t_in_empty_array_index;

CREATE TABLE t_in_empty_array (id UInt64) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_in_empty_array SELECT number FROM numbers(5);
CREATE VIEW v_empty_array AS SELECT [] AS a;

SELECT 'in', count() FROM remote('127.0.0.{1,2}', currentDatabase(), t_in_empty_array) WHERE id IN (SELECT []);
SELECT 'not in', count() FROM remote('127.0.0.{1,2}', currentDatabase(), t_in_empty_array) WHERE id NOT IN (SELECT []);
SELECT 'serialized plan', count() FROM remote('127.0.0.{1,2}', currentDatabase(), t_in_empty_array) WHERE id NOT IN (SELECT []) SETTINGS serialize_query_plan = 1;
SELECT 'view', count() FROM remote('127.0.0.{1,2}', currentDatabase(), t_in_empty_array) WHERE id NOT IN v_empty_array;
SELECT 'global', count() FROM remote('127.0.0.{1,2}', currentDatabase(), t_in_empty_array) WHERE id GLOBAL NOT IN (SELECT []);
SELECT 'typed', count() FROM remote('127.0.0.{1,2}', currentDatabase(), t_in_empty_array) WHERE id NOT IN (SELECT []::Array(UInt64));
SELECT 'tuple', count() FROM remote('127.0.0.{1,2}', currentDatabase(), t_in_empty_array) WHERE tuple(id) NOT IN (SELECT []);

-- The skip index casts the elements of the set to the type of the column.
CREATE TABLE t_in_empty_array_index
(
    x UInt64,
    m Map(String, UInt64),
    INDEX ix x TYPE bloom_filter GRANULARITY 1,
    INDEX im mapKeys(m) TYPE bloom_filter GRANULARITY 1
)
ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_in_empty_array_index SELECT number, map('k', number) FROM numbers(5);

SELECT 'index', count() FROM t_in_empty_array_index WHERE x IN (SELECT []) SETTINGS transform_null_in = 1;
SELECT 'map index', count() FROM t_in_empty_array_index WHERE m['k'] IN (SELECT []);

-- The key is the same in every clause, so it is `NULL` in the rows with subtotals.
SELECT 'rollup', id, id IN (SELECT []) AS e, count() FROM t_in_empty_array WHERE id < 2 GROUP BY id, id IN (SELECT []) WITH ROLLUP ORDER BY ALL SETTINGS group_by_use_nulls = 1;

-- An array of type `Array(Nothing)` can have elements, they are equal to no value.
SELECT 'elements', countIf(id IN (SELECT arrayResize(materialize([]), 2))), countIf(id NOT IN (SELECT arrayResize(materialize([]), 2))) FROM t_in_empty_array;

SELECT tuple() IN (SELECT []); -- { serverError NUMBER_OF_COLUMNS_DOESNT_MATCH }

DROP VIEW v_empty_array;
DROP TABLE t_in_empty_array;
DROP TABLE t_in_empty_array_index;
