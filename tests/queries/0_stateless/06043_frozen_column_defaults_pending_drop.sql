-- A default frozen after a pending `DROP COLUMN` or `CLEAR COLUMN` (see `freeze_column_defaults_on_alter`) has the type
-- the column had when it was frozen. The part still stores the dropped column, and the values filled from the frozen
-- default are converted to the current type of the column, like the values that are read.

SET mutations_sync = 0, alter_sync = 0;

DROP TABLE IF EXISTS t_frozen_drop;

SELECT '-- CLEAR COLUMN, then a change of the type and the default';

CREATE TABLE t_frozen_drop (x UInt8, y UInt32 DEFAULT 5) ENGINE = MergeTree ORDER BY x
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

INSERT INTO t_frozen_drop VALUES (1, 99);
SYSTEM STOP MERGES t_frozen_drop;
ALTER TABLE t_frozen_drop CLEAR COLUMN y;
SELECT 'cleared', y, toTypeName(y) FROM t_frozen_drop;
ALTER TABLE t_frozen_drop MODIFY COLUMN y UInt64 DEFAULT 6;
SELECT 'modified', y, toTypeName(y), y + 1 FROM t_frozen_drop;
SYSTEM START MERGES t_frozen_drop;
-- Waits for the mutations before it as well.
ALTER TABLE t_frozen_drop DELETE WHERE 0 SETTINGS mutations_sync = 2;
INSERT INTO t_frozen_drop (x) VALUES (2);
SELECT 'executed', x, y, toTypeName(y), y + 1 FROM t_frozen_drop ORDER BY x;

DROP TABLE t_frozen_drop;

SELECT '-- The same in a Compact part';

CREATE TABLE t_frozen_drop (x UInt8, y UInt32 DEFAULT 5) ENGINE = MergeTree ORDER BY x
SETTINGS min_bytes_for_wide_part = '10G', min_rows_for_wide_part = 1000000000;

INSERT INTO t_frozen_drop VALUES (1, 99);
SYSTEM STOP MERGES t_frozen_drop;
ALTER TABLE t_frozen_drop CLEAR COLUMN y;
ALTER TABLE t_frozen_drop MODIFY COLUMN y UInt64 DEFAULT 6;
SELECT 'modified', y, toTypeName(y), y + 1 FROM t_frozen_drop;
SYSTEM START MERGES t_frozen_drop;
ALTER TABLE t_frozen_drop DELETE WHERE 0 SETTINGS mutations_sync = 2;
SELECT 'executed', y, toTypeName(y), y + 1 FROM t_frozen_drop;

DROP TABLE t_frozen_drop;

SELECT '-- DROP COLUMN, the column is added again, then a change of the type and the default';

CREATE TABLE t_frozen_drop (x UInt8, y UInt32 DEFAULT 5) ENGINE = MergeTree ORDER BY x
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

INSERT INTO t_frozen_drop VALUES (1, 99);
SYSTEM STOP MERGES t_frozen_drop;
ALTER TABLE t_frozen_drop DROP COLUMN y;
ALTER TABLE t_frozen_drop ADD COLUMN y UInt16 DEFAULT 7;
SELECT 'added', y, toTypeName(y) FROM t_frozen_drop;
ALTER TABLE t_frozen_drop MODIFY COLUMN y UInt64 DEFAULT 6;
SELECT 'modified', y, toTypeName(y), y + 1 FROM t_frozen_drop;
SYSTEM START MERGES t_frozen_drop;
ALTER TABLE t_frozen_drop DELETE WHERE 0 SETTINGS mutations_sync = 2;
SELECT 'executed', y, toTypeName(y), y + 1 FROM t_frozen_drop;

DROP TABLE t_frozen_drop;

SELECT '-- A frozen default of another kind of type';

CREATE TABLE t_frozen_drop (x UInt8, y String DEFAULT '5') ENGINE = MergeTree ORDER BY x
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

INSERT INTO t_frozen_drop VALUES (1, '99');
SYSTEM STOP MERGES t_frozen_drop;
ALTER TABLE t_frozen_drop CLEAR COLUMN y;
ALTER TABLE t_frozen_drop MODIFY COLUMN y UInt64 DEFAULT 6;
SELECT 'modified', y, toTypeName(y), y + 1 FROM t_frozen_drop;
SELECT 'prewhere', x FROM t_frozen_drop PREWHERE y = 5;
SYSTEM START MERGES t_frozen_drop;
ALTER TABLE t_frozen_drop DELETE WHERE 0 SETTINGS mutations_sync = 2;
SELECT 'executed', y, toTypeName(y), y + 1 FROM t_frozen_drop;

DROP TABLE t_frozen_drop;
