-- `CREATE TABLE ... AS` derives the implicit statistics from the settings of the new table, not from those of the
-- source table. Explicit statistics are copied. Attaching the table again derives the same implicit statistics.

SET allow_statistics = 1;
SET materialize_statistics_on_insert = 1;

DROP TABLE IF EXISTS src_off;
DROP TABLE IF EXISTS src_on;
DROP TABLE IF EXISTS dst_on;
DROP TABLE IF EXISTS dst_off;
DROP TABLE IF EXISTS dst_none;
DROP TABLE IF EXISTS dst_copy;
DROP TABLE IF EXISTS dst_memory;

-- `auto_statistics_types` is randomized by the test harness, so pin it.
CREATE TABLE src_off
(
    f Float64,
    g Float64 STATISTICS(uniq_v2),
    u UInt64
)
ENGINE = MergeTree
ORDER BY tuple()
SETTINGS auto_statistics_types = 'basic, uniq_v2', auto_statistics_assume_floats_distinct = 0;

CREATE TABLE src_on
(
    f Float64,
    g Float64 STATISTICS(uniq_v2),
    u UInt64
)
ENGINE = MergeTree
ORDER BY tuple()
SETTINGS auto_statistics_types = 'basic, uniq_v2', auto_statistics_assume_floats_distinct = 1;

CREATE TABLE dst_on AS src_off
ENGINE = MergeTree
ORDER BY tuple()
SETTINGS auto_statistics_types = 'basic, uniq_v2', auto_statistics_assume_floats_distinct = 1;

CREATE TABLE dst_off AS src_on
ENGINE = MergeTree
ORDER BY tuple()
SETTINGS auto_statistics_types = 'basic, uniq_v2', auto_statistics_assume_floats_distinct = 0;

CREATE TABLE dst_none AS src_on
ENGINE = MergeTree
ORDER BY tuple()
SETTINGS auto_statistics_types = '';

-- Without an engine, the settings of the source table are copied too.
CREATE TABLE dst_copy AS src_off;

CREATE TABLE dst_memory AS src_off ENGINE = Memory;

SELECT 'system.columns';
SELECT table, name, statistics
FROM system.columns
WHERE database = currentDatabase()
ORDER BY table, position;

INSERT INTO dst_on SELECT number % 10, number % 10, number % 10 FROM numbers(1000);
INSERT INTO dst_off SELECT number % 10, number % 10, number % 10 FROM numbers(1000);
INSERT INTO dst_none SELECT number % 10, number % 10, number % 10 FROM numbers(1000);
INSERT INTO dst_copy SELECT number % 10, number % 10, number % 10 FROM numbers(1000);

-- `f` of `dst_on` has no sketch: its cardinality is assumed from `basic` (100 zeros count as one value).
SELECT 'system.parts_columns';
SELECT table, column, statistics, estimates.cardinality
FROM system.parts_columns
WHERE database = currentDatabase() AND table LIKE 'dst%' AND active
ORDER BY table, column;

DETACH TABLE dst_on;
ATTACH TABLE dst_on;
DETACH TABLE dst_off;
ATTACH TABLE dst_off;
DETACH TABLE dst_none;
ATTACH TABLE dst_none;
DETACH TABLE dst_copy;
ATTACH TABLE dst_copy;

SELECT 'system.columns, attached again';
SELECT table, name, statistics
FROM system.columns
WHERE database = currentDatabase() AND table LIKE 'dst%' AND table != 'dst_memory'
ORDER BY table, position;

SELECT 'system.parts_columns, attached again';
SELECT table, column, statistics, estimates.cardinality
FROM system.parts_columns
WHERE database = currentDatabase() AND table LIKE 'dst%' AND active
ORDER BY table, column;

DROP TABLE src_off;
DROP TABLE src_on;
DROP TABLE dst_on;
DROP TABLE dst_off;
DROP TABLE dst_none;
DROP TABLE dst_copy;
DROP TABLE dst_memory;
