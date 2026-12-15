-- TABLE is optional for a single-table TRUNCATE: `all` and `tables` are table names
-- unless the whole `[ALL] TABLES FROM` prefix follows.
SELECT formatQuerySingleLine('TRUNCATE all');
SELECT formatQuerySingleLine('TRUNCATE ALL');
SELECT formatQuerySingleLine('TRUNCATE all SYNC');
SELECT formatQuerySingleLine('TRUNCATE all ON CLUSTER c');
SELECT formatQuerySingleLine('TRUNCATE all.t');
SELECT formatQuerySingleLine('TRUNCATE tables');
SELECT formatQuerySingleLine('TRUNCATE tables SYNC');
SELECT formatQuerySingleLine('TRUNCATE tables.t');
SELECT formatQuerySingleLine('TRUNCATE IF EXISTS all');

-- The [ALL] TABLES FROM form is unchanged.
SELECT formatQuerySingleLine('TRUNCATE ALL TABLES FROM db');
SELECT formatQuerySingleLine('TRUNCATE all tables from all');
SELECT formatQuerySingleLine('TRUNCATE TABLES FROM IF EXISTS db NOT ILIKE ''x%'' ON CLUSTER c');
SELECT formatQuerySingleLine('TRUNCATE tables FROM tables');

-- ALL is only part of ALL TABLES FROM.
SELECT formatQuerySingleLineOrNull('TRUNCATE ALL t');
SELECT formatQuerySingleLineOrNull('TRUNCATE ALL TABLE t');
SELECT formatQuerySingleLineOrNull('DROP ALL TABLE t');
SELECT formatQuerySingleLineOrNull('DETACH ALL TABLE t');
SELECT formatQuerySingleLineOrNull('TRUNCATE ALL TABLES db');

CREATE TABLE `all` (x UInt8) ENGINE = MergeTree ORDER BY x;
CREATE TABLE `tables` (x UInt8) ENGINE = MergeTree ORDER BY x;
CREATE TABLE `SYNC` (x UInt8) ENGINE = MergeTree ORDER BY x;
INSERT INTO `all` VALUES (1);
INSERT INTO `tables` VALUES (2);
INSERT INTO `SYNC` VALUES (3);
TRUNCATE all SYNC;
SELECT 'all', count() FROM `all`;
SELECT 'SYNC', count() FROM `SYNC`;
TRUNCATE tables;
SELECT 'tables', count() FROM `tables`;
DROP TABLE `all`;
DROP TABLE `tables`;
DROP TABLE `SYNC`;
