-- https://github.com/ClickHouse/ClickHouse/issues/143606
-- `dictGetDescendants` stopped at a self-parented key and dropped the children of its siblings that were not visited yet.

DROP DICTIONARY IF EXISTS dict_hashed_06345;
DROP DICTIONARY IF EXISTS dict_flat_06345;
DROP TABLE IF EXISTS tree_06345;

CREATE TABLE tree_06345 (id UInt64, parent_id UInt64) ENGINE = Memory;
INSERT INTO tree_06345 VALUES (1, 2), (2, 2), (3, 1), (4, 3);

CREATE DICTIONARY dict_hashed_06345 (id UInt64, parent_id UInt64 HIERARCHICAL)
PRIMARY KEY id SOURCE(CLICKHOUSE(TABLE 'tree_06345')) LIFETIME(0) LAYOUT(HASHED());

CREATE DICTIONARY dict_flat_06345 (id UInt64, parent_id UInt64 HIERARCHICAL)
PRIMARY KEY id SOURCE(CLICKHOUSE(TABLE 'tree_06345')) LIFETIME(0) LAYOUT(FLAT());

SELECT 'hashed';
SELECT arraySort(dictGetDescendants('dict_hashed_06345', toUInt64(2)));
SELECT groupArray(arraySort(dictGetDescendants('dict_hashed_06345', id))) FROM (SELECT arrayJoin([2, 1, 2, 3]) AS id);

SELECT 'flat';
SELECT arraySort(dictGetDescendants('dict_flat_06345', toUInt64(2)));
SELECT groupArray(arraySort(dictGetDescendants('dict_flat_06345', id))) FROM (SELECT arrayJoin([2, 1, 2, 3]) AS id);

DROP DICTIONARY dict_hashed_06345;
DROP DICTIONARY dict_flat_06345;
DROP TABLE tree_06345;
