-- `CREATE TABLE ... AS` derives the implicit statistics from the settings of the new table, not from those of the
-- source table. Explicit statistics are copied. Attaching the table again derives the same implicit statistics.

SET allow_statistics = 1;
SET materialize_statistics_on_insert = 1;

DROP TABLE IF EXISTS src;
DROP TABLE IF EXISTS dst_basic;
DROP TABLE IF EXISTS dst_none;
DROP TABLE IF EXISTS dst_copy;
DROP TABLE IF EXISTS dst_memory;

-- `auto_statistics_types` is randomized by the test harness, so pin it.
CREATE TABLE src
(
    x UInt64,
    y UInt64 STATISTICS(uniq_v2)
)
ENGINE = MergeTree
ORDER BY tuple()
SETTINGS auto_statistics_types = 'basic, uniq_v2';

CREATE TABLE dst_basic AS src
ENGINE = MergeTree
ORDER BY tuple()
SETTINGS auto_statistics_types = 'basic';

CREATE TABLE dst_none AS src
ENGINE = MergeTree
ORDER BY tuple()
SETTINGS auto_statistics_types = '';

-- Without an engine, the settings of the source table are copied too.
CREATE TABLE dst_copy AS src;

CREATE TABLE dst_memory AS src ENGINE = Memory;

SELECT 'system.columns';
SELECT table, name, statistics
FROM system.columns
WHERE database = currentDatabase()
ORDER BY table, position;

INSERT INTO dst_basic SELECT number % 10, number % 10 FROM numbers(1000);
INSERT INTO dst_none SELECT number % 10, number % 10 FROM numbers(1000);
INSERT INTO dst_copy SELECT number % 10, number % 10 FROM numbers(1000);

SELECT 'system.parts_columns';
SELECT table, column, statistics, estimates.cardinality
FROM system.parts_columns
WHERE database = currentDatabase() AND table LIKE 'dst%' AND active
ORDER BY table, column;

DETACH TABLE dst_basic;
ATTACH TABLE dst_basic;
DETACH TABLE dst_none;
ATTACH TABLE dst_none;
DETACH TABLE dst_copy;
ATTACH TABLE dst_copy;

SELECT 'system.columns, attached again';
SELECT table, name, statistics
FROM system.columns
WHERE database = currentDatabase() AND table LIKE 'dst%' AND table != 'dst_memory'
ORDER BY table, position;

DROP TABLE src;
DROP TABLE dst_basic;
DROP TABLE dst_none;
DROP TABLE dst_copy;
DROP TABLE dst_memory;
