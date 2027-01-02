-- `CLEAR COLUMN` together with `MODIFY COLUMN` that changes a `Nullable` column to a type that is not `Nullable`.
-- The cleared rows take the converted previous default: for NULL, the default that the conversion uses. A later change
-- of the default does not change them again, and the dependent `MATERIALIZED` column stays consistent with them.

SET alter_sync = 2, mutations_sync = 2, freeze_column_defaults_on_alter = 1;

DROP TABLE IF EXISTS t_frozen_clear_null;

SELECT '-- NULL default, then another default';
CREATE TABLE t_frozen_clear_null (id UInt8, y Nullable(UInt8) DEFAULT NULL, z UInt32 MATERIALIZED ifNull(y, 0) + 1)
ENGINE = MergeTree ORDER BY id SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;
INSERT INTO t_frozen_clear_null (id, y) VALUES (1, 99);
ALTER TABLE t_frozen_clear_null CLEAR COLUMN y, MODIFY COLUMN y UInt8 DEFAULT 6;
SELECT id, y, z FROM t_frozen_clear_null;
ALTER TABLE t_frozen_clear_null MODIFY COLUMN y DEFAULT 8;
SELECT id, y, z FROM t_frozen_clear_null;
OPTIMIZE TABLE t_frozen_clear_null FINAL;
SELECT id, y, z FROM t_frozen_clear_null;
DROP TABLE t_frozen_clear_null;

SELECT '-- Compact part, NULL default, then another default';
CREATE TABLE t_frozen_clear_null (id UInt8, y Nullable(UInt8) DEFAULT NULL, z UInt32 MATERIALIZED ifNull(y, 0) + 1)
ENGINE = MergeTree ORDER BY id SETTINGS min_bytes_for_wide_part = 1000000000, min_rows_for_wide_part = 1000000000;
INSERT INTO t_frozen_clear_null (id, y) VALUES (1, 99);
ALTER TABLE t_frozen_clear_null CLEAR COLUMN y, MODIFY COLUMN y UInt16 DEFAULT 6;
SELECT id, y, z FROM t_frozen_clear_null;
ALTER TABLE t_frozen_clear_null MODIFY COLUMN y DEFAULT 8;
SELECT id, y, z FROM t_frozen_clear_null;
OPTIMIZE TABLE t_frozen_clear_null FINAL;
SELECT id, y, z FROM t_frozen_clear_null;
DROP TABLE t_frozen_clear_null;

SELECT '-- A value that is not NULL, of another type than the new one';
CREATE TABLE t_frozen_clear_null (id UInt8, y Nullable(String) DEFAULT '4', z UInt32 MATERIALIZED ifNull(toUInt32(y), 0) + 1)
ENGINE = MergeTree ORDER BY id SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;
INSERT INTO t_frozen_clear_null (id, y) VALUES (1, '99');
ALTER TABLE t_frozen_clear_null CLEAR COLUMN y, MODIFY COLUMN y UInt8 DEFAULT 6;
SELECT id, y, z FROM t_frozen_clear_null;
ALTER TABLE t_frozen_clear_null MODIFY COLUMN y DEFAULT 8;
SELECT id, y, z FROM t_frozen_clear_null;
OPTIMIZE TABLE t_frozen_clear_null FINAL;
SELECT id, y, z FROM t_frozen_clear_null;
DROP TABLE t_frozen_clear_null;

SELECT '-- Compact part, the type changes, then a mutation of another column and another default';
CREATE TABLE t_frozen_clear_null (id UInt8, y UInt16 DEFAULT 4, x UInt8, z UInt32 MATERIALIZED y + 1)
ENGINE = MergeTree ORDER BY id SETTINGS min_bytes_for_wide_part = 1000000000, min_rows_for_wide_part = 1000000000;
INSERT INTO t_frozen_clear_null (id, y, x) VALUES (1, 99, 1);
ALTER TABLE t_frozen_clear_null CLEAR COLUMN y, MODIFY COLUMN y UInt32 DEFAULT 6;
SELECT id, y, z FROM t_frozen_clear_null;
SELECT column FROM system.parts_columns WHERE database = currentDatabase() AND table = 't_frozen_clear_null' AND active ORDER BY column;
ALTER TABLE t_frozen_clear_null UPDATE x = x + 1 WHERE 1;
ALTER TABLE t_frozen_clear_null MODIFY COLUMN y DEFAULT 8;
SELECT id, y, x, z FROM t_frozen_clear_null;
OPTIMIZE TABLE t_frozen_clear_null FINAL;
SELECT id, y, x, z FROM t_frozen_clear_null;
DROP TABLE t_frozen_clear_null;
