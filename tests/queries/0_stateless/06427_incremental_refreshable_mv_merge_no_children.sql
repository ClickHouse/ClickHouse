-- Tags: atomic-database
-- An incremental refresh from a `Merge` table that matches no tables (before the first table is created, or during a gap
-- in a rotation of tables) succeeds and appends nothing, and keeps the cursor of the tables that are not matched for a while.

DROP TABLE IF EXISTS mnc_mv;
DROP TABLE IF EXISTS mnc_dst;
DROP TABLE IF EXISTS mnc_m;
DROP TABLE IF EXISTS mnc_t1;
DROP TABLE IF EXISTS mnc_hidden;

CREATE TABLE mnc_m (a UInt64) ENGINE = Merge(currentDatabase(), '^mnc_t[0-9]+$');
CREATE TABLE mnc_dst (a UInt64) ENGINE = MergeTree ORDER BY a;
CREATE MATERIALIZED VIEW mnc_mv REFRESH EVERY 10 YEAR SETTINGS refresh_retries = 0 APPEND INCREMENTAL TO mnc_dst EMPTY
    AS SELECT a FROM mnc_m;

-- No table matches yet.
SYSTEM REFRESH VIEW mnc_mv;
SYSTEM WAIT VIEW mnc_mv;
SELECT 'no tables', count() FROM mnc_dst;

CREATE TABLE mnc_t1 (a UInt64) ENGINE = MergeTree ORDER BY a
    SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;
INSERT INTO mnc_t1 VALUES (1), (2);
SYSTEM REFRESH VIEW mnc_mv;
SYSTEM WAIT VIEW mnc_mv;
SELECT 'first table', arraySort(groupArray(a)) FROM mnc_dst;

-- A gap: the table does not match for a while.
RENAME TABLE mnc_t1 TO mnc_hidden;
SYSTEM REFRESH VIEW mnc_mv;
SYSTEM WAIT VIEW mnc_mv;
SELECT 'gap', arraySort(groupArray(a)) FROM mnc_dst;

-- The table matches again: it keeps its position, and only the new rows are appended.
RENAME TABLE mnc_hidden TO mnc_t1;
INSERT INTO mnc_t1 VALUES (3);
SYSTEM REFRESH VIEW mnc_mv;
SYSTEM WAIT VIEW mnc_mv;
SELECT 'after gap', arraySort(groupArray(a)) FROM mnc_dst;

DROP TABLE mnc_mv;
DROP TABLE mnc_dst;
DROP TABLE mnc_m;
DROP TABLE mnc_t1;
