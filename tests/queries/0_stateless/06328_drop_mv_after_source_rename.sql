-- Regression for #140257. The view's SELECT still names the original source.
DROP TABLE IF EXISTS mv_06328;
DROP TABLE IF EXISTS live_06328;
DROP TABLE IF EXISTS src_06328;
DROP TABLE IF EXISTS renamed_06328;

CREATE TABLE src_06328 (n UInt64) ENGINE = Memory;
CREATE MATERIALIZED VIEW mv_06328 ENGINE = Memory AS SELECT n FROM src_06328;
RENAME TABLE src_06328 TO renamed_06328;
SELECT dependencies_table FROM system.tables WHERE database = currentDatabase() AND name = 'renamed_06328';

-- A new source with the old name has its own live dependency.
CREATE TABLE src_06328 (n UInt64) ENGINE = Memory;
CREATE MATERIALIZED VIEW live_06328 ENGINE = Memory AS SELECT n FROM src_06328;
DROP TABLE mv_06328 SYNC;
SELECT name, dependencies_table FROM system.tables
WHERE database = currentDatabase() AND name IN ('renamed_06328', 'src_06328') ORDER BY name;

CREATE TABLE mv_06328 (n UInt64) ENGINE = Memory;
INSERT INTO renamed_06328 VALUES (5);
DROP TABLE mv_06328 SYNC;
CREATE VIEW mv_06328 AS SELECT 1 AS n;
INSERT INTO renamed_06328 VALUES (6);
SELECT n FROM renamed_06328 ORDER BY n;

-- Ordinary delivery and cleanup without a rename.
INSERT INTO src_06328 VALUES (7);
SELECT n FROM live_06328;
DROP TABLE live_06328 SYNC;
SELECT dependencies_table FROM system.tables WHERE database = currentDatabase() AND name = 'src_06328';

DROP VIEW mv_06328;
DROP TABLE src_06328;
DROP TABLE renamed_06328;
