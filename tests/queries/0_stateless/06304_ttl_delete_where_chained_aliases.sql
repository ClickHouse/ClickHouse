-- Both scalar subqueries read the tuple `vals`. Reading the table instead would delete 100 or 101.
CREATE TABLE vals (v UInt64) ENGINE = Memory;
INSERT INTO vals VALUES (100), (101);

CREATE TABLE ttl_chain (d DateTime, v UInt64) ENGINE = MergeTree ORDER BY d
    TTL d WHERE v = 102 OR v IN (
        WITH a AS (SELECT yes),
             (SELECT toUInt64(100) IN vals) AS yes,
             (200, 201) AS vals
        SELECT toUInt64(100) FROM a WHERE yes)
    OR v IN (
        WITH (200, 201) AS vals,
             (SELECT toUInt64(101) IN vals) AS yes,
             b AS (SELECT yes)
        SELECT toUInt64(101) FROM b WHERE yes);

INSERT INTO ttl_chain SELECT now() - INTERVAL 1 HOUR, number + 100 FROM numbers(3);
OPTIMIZE TABLE ttl_chain FINAL;
SELECT arraySort(groupArray(v)) FROM ttl_chain;
DROP TABLE ttl_chain;

-- The first three subqueries bind `vals` in a nested expression, in the projection and in a lambda.
-- The last reads the table inside the definition of `vals` itself, so it deletes 102.
CREATE TABLE ttl_nested (d DateTime, v UInt64) ENGINE = MergeTree ORDER BY d
    TTL d WHERE v IN (
        WITH (SELECT toUInt64(100) IN vals) AS yes,
             tuple((200, 201) AS vals) AS nested
        SELECT toUInt64(100) WHERE yes)
    OR v IN (
        WITH (SELECT toUInt64(100) IN vals) AS yes
        SELECT tupleElement((101, 102) AS vals, 1) WHERE yes)
    OR v IN (
        WITH ((x, y) -> (x IN ((200, 201) AS vals) OR y IN vals)) AS f
        SELECT toUInt64(101) WHERE f(100, 101))
    OR v IN (
        WITH (SELECT toUInt64(100) IN vals) AS vals
        SELECT toUInt64(102) WHERE vals);

INSERT INTO ttl_nested SELECT now() - INTERVAL 1 HOUR, number + 100 FROM numbers(3);
OPTIMIZE TABLE ttl_nested FINAL;
SELECT arraySort(groupArray(v)) FROM ttl_nested;
DROP TABLE ttl_nested;
DROP TABLE vals;
