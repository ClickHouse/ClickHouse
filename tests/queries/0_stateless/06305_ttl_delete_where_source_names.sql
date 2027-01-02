-- Tags: need-query-parameters

-- The array column hides the table `vals`. The other operand `expired` is a real table.
CREATE TABLE src (vals Array(UInt64)) ENGINE = Memory;
INSERT INTO src VALUES ([200, 201]);
CREATE TABLE vals (v UInt64) ENGINE = Memory;
INSERT INTO vals VALUES (100), (101);
CREATE TABLE expired (v UInt64) ENGINE = Memory;
INSERT INTO expired VALUES (102);

CREATE TABLE ttl_column (d DateTime, v UInt64) ENGINE = MergeTree ORDER BY d
    TTL d WHERE v IN (SELECT toUInt64(100) FROM src WHERE toUInt64(100) IN vals)
        OR v IN (WITH c AS (SELECT * FROM src) SELECT toUInt64(101) FROM c WHERE toUInt64(101) IN vals)
        OR v IN (SELECT toUInt64(100) FROM (SELECT vals FROM src) WHERE toUInt64(100) IN vals)
        OR v IN (
            WITH c(expired) AS (SELECT toUInt64(102) FROM src WHERE toUInt64(102) IN expired),
                 unused AS (SELECT vals FROM absent WHERE 1 IN expired)
            SELECT expired FROM c);
INSERT INTO ttl_column SELECT now() - INTERVAL 1 HOUR, number + 100 FROM numbers(3);
OPTIMIZE TABLE ttl_column FINAL;
SELECT arraySort(groupArray(v)) FROM ttl_column;
DROP TABLE ttl_column;
DROP TABLE expired;
DROP TABLE vals;
DROP TABLE src;

-- Both names refer to the string alias, even when it follows the dictionary lookup.
CREATE DICTIONARY good (id UInt64, x UInt8 DEFAULT 0)
    PRIMARY KEY id SOURCE(NULL()) LAYOUT(HASHED()) LIFETIME(0);
CREATE DICTIONARY name (id UInt64, x UInt8 DEFAULT 1)
    PRIMARY KEY id SOURCE(NULL()) LAYOUT(HASHED()) LIFETIME(0);

CREATE TABLE ttl_alias (d DateTime, v UInt64) ENGINE = MergeTree ORDER BY d
    TTL d WHERE v = 102
        OR v IN (WITH dictGet(name, 'x', toUInt64(100)) AS flag, 'good' AS name SELECT toUInt64(100) WHERE flag = 1)
        OR v IN (SELECT toUInt64(101) WHERE dictGet(name, 'x', toUInt64(101)) = 1 OR ('good' AS name) != 'good');
INSERT INTO ttl_alias SELECT now() - INTERVAL 1 HOUR, number + 100 FROM numbers(3);
OPTIMIZE TABLE ttl_alias FINAL;
SELECT arraySort(groupArray(v)) FROM ttl_alias;
DROP TABLE ttl_alias;
DROP DICTIONARY name;

-- The source inside the dictionary argument needs its database during a merge.
-- The view supplies the dictionary name on every replica when it replays the DDL.
CREATE VIEW dict_names AS SELECT 'good' AS name;
CREATE TABLE ttl_dict (d DateTime, v UInt64) ENGINE = MergeTree ORDER BY d
    TTL d WHERE dictGet(assumeNotNull((SELECT concat({CLICKHOUSE_DATABASE:String}, '.', name) FROM dict_names)), 'x', v) = 0;
INSERT INTO ttl_dict SELECT now() - INTERVAL 1 HOUR, number + 100 FROM numbers(2);
OPTIMIZE TABLE ttl_dict FINAL;
SELECT count() FROM ttl_dict;
DROP TABLE ttl_dict;
DROP VIEW dict_names;
DROP DICTIONARY good;
