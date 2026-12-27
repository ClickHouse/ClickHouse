-- `CLEAR COLUMN` together with `MODIFY COLUMN` that changes the type and the default: the cleared rows keep the
-- previous default, converted to the new type, and the dependent `MATERIALIZED` column is recomputed from the same
-- value. A NULL default converted to a type that is not `Nullable` is replaced with the current default.

SET alter_sync = 2, mutations_sync = 2, freeze_column_defaults_on_alter = 1;

DROP TABLE IF EXISTS t_frozen_clear_type;

SELECT '-- Wide part, the type changes';
CREATE TABLE t_frozen_clear_type (id UInt8, y UInt8 DEFAULT 4, z UInt32 MATERIALIZED y + 1)
ENGINE = MergeTree ORDER BY id SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;
INSERT INTO t_frozen_clear_type (id, y) VALUES (1, 99);
ALTER TABLE t_frozen_clear_type CLEAR COLUMN y, MODIFY COLUMN y UInt16 DEFAULT 6;
SELECT id, y, toTypeName(y), z FROM t_frozen_clear_type;
OPTIMIZE TABLE t_frozen_clear_type FINAL;
SELECT id, y, z FROM t_frozen_clear_type;
DROP TABLE t_frozen_clear_type;

SELECT '-- Wide part, Nullable to not Nullable';
CREATE TABLE t_frozen_clear_type (id UInt8, y Nullable(UInt8) DEFAULT 4, z UInt32 MATERIALIZED ifNull(y, 0) + 1)
ENGINE = MergeTree ORDER BY id SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;
INSERT INTO t_frozen_clear_type (id, y) VALUES (1, 99);
ALTER TABLE t_frozen_clear_type CLEAR COLUMN y, MODIFY COLUMN y UInt8 DEFAULT 6;
SELECT id, y, z FROM t_frozen_clear_type;
DROP TABLE t_frozen_clear_type;

SELECT '-- NULL default, Nullable to not Nullable';
CREATE TABLE t_frozen_clear_type (id UInt8, y Nullable(UInt8) DEFAULT NULL, z UInt32 MATERIALIZED ifNull(y, 0) + 1)
ENGINE = MergeTree ORDER BY id SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;
INSERT INTO t_frozen_clear_type (id, y) VALUES (1, 99);
ALTER TABLE t_frozen_clear_type CLEAR COLUMN y, MODIFY COLUMN y UInt8 DEFAULT 6;
SELECT id, y, z FROM t_frozen_clear_type;
OPTIMIZE TABLE t_frozen_clear_type FINAL;
SELECT id, y, z FROM t_frozen_clear_type;
DROP TABLE t_frozen_clear_type;

SELECT '-- Compact part, NULL default, Nullable to not Nullable';
CREATE TABLE t_frozen_clear_type (id UInt8, y Nullable(UInt8) DEFAULT NULL, z UInt32 MATERIALIZED ifNull(y, 0) + 1)
ENGINE = MergeTree ORDER BY id SETTINGS min_bytes_for_wide_part = 1000000000, min_rows_for_wide_part = 1000000000;
INSERT INTO t_frozen_clear_type (id, y) VALUES (1, 99);
ALTER TABLE t_frozen_clear_type CLEAR COLUMN y, MODIFY COLUMN y UInt16 DEFAULT 6;
SELECT id, y, z FROM t_frozen_clear_type;
DROP TABLE t_frozen_clear_type;
