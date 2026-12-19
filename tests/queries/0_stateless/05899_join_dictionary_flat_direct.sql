-- Tags: no-parallel-replicas
-- DirectKeyValueJoin cannot be chosen with parallel replicas, so the ParallelReplicas runner
-- variant would throw NOT_IMPLEMENTED instead of exercising the path under test.

-- Regression test for https://github.com/ClickHouse/ClickHouse/issues/112907
-- A direct join over a FLAT dictionary silently returned attribute values belonging to other keys
-- once the probe block grew: `getColumnVectorData` (src/Dictionaries/DictionaryHelpers.h) returned
-- a reference into a column that had just been materialized by `removeSpecialRepresentations`, and
-- only a function-local `ColumnPtr` owned it, so the data was read after being freed. The left key
-- column is echoed from the probe block and stayed correct, which made the corruption look like a
-- mere misalignment of attributes.
--
-- `val = c` holds for every row by construction: the dictionary maps id -> id % 97 and every probe
-- key is at most 4, so a non-zero count is a joined value that belongs to a different key.

DROP DICTIONARY IF EXISTS dict_flat_direct_05899;
DROP TABLE IF EXISTS dict_flat_source_05899;
DROP TABLE IF EXISTS probe_05899;

CREATE TABLE dict_flat_source_05899 (id UInt64, name String, val UInt32) ENGINE = MergeTree ORDER BY id;
INSERT INTO dict_flat_source_05899
SELECT number, concat('n', toString(number % 40)), toUInt32(number % 97) FROM numbers(500);

CREATE DICTIONARY dict_flat_direct_05899 (id UInt64, name String DEFAULT '', val UInt32 DEFAULT 0)
PRIMARY KEY id
SOURCE(CLICKHOUSE(TABLE 'dict_flat_source_05899' DB currentDatabase()))
LAYOUT(FLAT()) LIFETIME(MIN 0 MAX 0);

-- The probe key is UInt16 while the dictionary key is UInt64, so the key column reaching the lookup
-- is not the one stored in the part. 5000 rows also makes the probe block span several chunks.
CREATE TABLE probe_05899 (a UInt16, c UInt16) ENGINE = MergeTree ORDER BY (a, c);
INSERT INTO probe_05899 SELECT number % 7, number % 5 FROM numbers(5000);

SET join_use_nulls = 0;

SELECT 'default algorithm';
SELECT countIf(val != c)
FROM (SELECT l.c AS c, r.val AS val FROM probe_05899 AS l LEFT JOIN dict_flat_direct_05899 AS r ON l.c = r.id);

SELECT 'forced direct';
SELECT countIf(val != c)
FROM (SELECT l.c AS c, r.val AS val FROM probe_05899 AS l
      LEFT JOIN dict_flat_direct_05899 AS r ON l.c = r.id
      SETTINGS join_algorithm = 'direct');

SELECT 'forced direct, small probe';
SELECT countIf(val != c)
FROM (SELECT l.c AS c, r.val AS val FROM (SELECT a, c FROM probe_05899 ORDER BY a, c LIMIT 400) AS l
      LEFT JOIN dict_flat_direct_05899 AS r ON l.c = r.id
      SETTINGS join_algorithm = 'direct');

SELECT 'forced direct, string attribute';
SELECT countIf(name != concat('n', toString(c)))
FROM (SELECT l.c AS c, r.name AS name FROM probe_05899 AS l
      LEFT JOIN dict_flat_direct_05899 AS r ON l.c = r.id
      SETTINGS join_algorithm = 'direct');

SELECT 'forced direct, filtered probe';
SELECT countIf(val != c)
FROM (SELECT l.c AS c, r.val AS val FROM probe_05899 AS l
      LEFT JOIN dict_flat_direct_05899 AS r ON l.c = r.id
      WHERE l.a = 0
      SETTINGS join_algorithm = 'direct');

SELECT 'forced direct matches hash join';
SELECT
    (SELECT groupArray((c, val)) FROM
        (SELECT l.c AS c, r.val AS val FROM probe_05899 AS l
         LEFT JOIN dict_flat_direct_05899 AS r ON l.c = r.id
         GROUP BY c, val ORDER BY c, val
         SETTINGS join_algorithm = 'direct'))
    = (SELECT groupArray((c, val)) FROM
        (SELECT l.c AS c, r.val AS val FROM probe_05899 AS l
         LEFT JOIN dict_flat_direct_05899 AS r ON l.c = r.id
         GROUP BY c, val ORDER BY c, val
         SETTINGS join_algorithm = 'hash'));

SELECT 'direct join is the algorithm under test';
SELECT count() > 0 FROM
(
    EXPLAIN actions = 1
    SELECT count() FROM probe_05899 AS l LEFT JOIN dict_flat_direct_05899 AS r ON l.c = r.id
    SETTINGS join_algorithm = 'direct'
)
WHERE explain ILIKE '%Algorithm: DirectKeyValueJoin%';

DROP DICTIONARY dict_flat_direct_05899;
DROP TABLE probe_05899;
DROP TABLE dict_flat_source_05899;
