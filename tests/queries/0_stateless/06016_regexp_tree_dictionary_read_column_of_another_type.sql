-- Reading a `REGEXP_TREE` dictionary as a table returns its tree nodes. A key or an attribute with the name of a node column
-- and another type is not read from them, as any other attribute the nodes do not have.
-- https://github.com/ClickHouse/ClickHouse/issues/136992

DROP DICTIONARY IF EXISTS regexp_dict_attributes;
DROP DICTIONARY IF EXISTS regexp_dict_key;
DROP TABLE IF EXISTS regexp_nodes;

CREATE TABLE regexp_nodes (id UInt64, parent_id UInt64, regexp String, keys Array(String), values Array(String)) ENGINE = MergeTree ORDER BY id;
INSERT INTO regexp_nodes VALUES
    (1, 0, 'Linux', ['id', 'keys', 'name'], ['linux', '7', 'L']),
    (2, 0, 'Windows', ['id', 'keys', 'name'], ['windows', '8', 'W']),
    (3, 0, 'Mac', ['id', 'keys', 'name'], ['mac', '9', 'M']);

CREATE DICTIONARY regexp_dict_attributes (regexp String, id String, keys UInt8)
PRIMARY KEY regexp SOURCE(CLICKHOUSE(DB currentDatabase() TABLE 'regexp_nodes')) LAYOUT(REGEXP_TREE) LIFETIME(0);

SELECT regexp FROM regexp_dict_attributes ORDER BY regexp;
-- `count` reads the cheapest declared column, `keys`.
SELECT count() FROM regexp_dict_attributes;
SELECT max(id) FROM regexp_dict_attributes; -- { serverError NOT_FOUND_COLUMN_IN_BLOCK }
SELECT sum(keys) FROM regexp_dict_attributes; -- { serverError NOT_FOUND_COLUMN_IN_BLOCK }
SELECT * FROM regexp_dict_attributes; -- { serverError NOT_FOUND_COLUMN_IN_BLOCK }
SELECT id, regexp, arraySort(keys) FROM dictionary('regexp_dict_attributes') ORDER BY id;

CREATE DICTIONARY regexp_dict_key (id String, name String)
PRIMARY KEY id SOURCE(CLICKHOUSE(DB currentDatabase() TABLE 'regexp_nodes')) LAYOUT(REGEXP_TREE) LIFETIME(0);

SELECT count() FROM regexp_dict_key;
SELECT max(id) FROM regexp_dict_key; -- { serverError NOT_FOUND_COLUMN_IN_BLOCK }

DROP DICTIONARY regexp_dict_key;
DROP DICTIONARY regexp_dict_attributes;
DROP TABLE regexp_nodes;
