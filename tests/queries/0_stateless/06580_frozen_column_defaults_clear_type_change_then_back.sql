-- `CLEAR COLUMN` together with `MODIFY COLUMN` that changes the type of a column records the frozen default in the new
-- type, converted. A later change of the type converts the converted value, not the value before the first conversion.

SET alter_sync = 2, mutations_sync = 2, freeze_column_defaults_on_alter = 1;

DROP TABLE IF EXISTS t_frozen_clear_back;

SELECT '-- Narrowing, then widening';
CREATE TABLE t_frozen_clear_back (id UInt8, y UInt16 DEFAULT 300, z UInt32 MATERIALIZED y + 1)
ENGINE = MergeTree ORDER BY id SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;
INSERT INTO t_frozen_clear_back (id, y) VALUES (1, 99);
ALTER TABLE t_frozen_clear_back CLEAR COLUMN y, MODIFY COLUMN y UInt8 DEFAULT 6;
SELECT id, y, z FROM t_frozen_clear_back;
ALTER TABLE t_frozen_clear_back MODIFY COLUMN y UInt16;
SELECT id, y, z FROM t_frozen_clear_back;
OPTIMIZE TABLE t_frozen_clear_back FINAL;
SELECT id, y, z FROM t_frozen_clear_back;
DROP TABLE t_frozen_clear_back;

SELECT '-- Compact part, narrowing, then widening';
CREATE TABLE t_frozen_clear_back (id UInt8, y UInt16 DEFAULT 300, z UInt32 MATERIALIZED y + 1)
ENGINE = MergeTree ORDER BY id SETTINGS min_bytes_for_wide_part = 1000000000, min_rows_for_wide_part = 1000000000;
INSERT INTO t_frozen_clear_back (id, y) VALUES (1, 99);
ALTER TABLE t_frozen_clear_back CLEAR COLUMN y, MODIFY COLUMN y UInt8 DEFAULT 6;
SELECT id, y, z FROM t_frozen_clear_back;
ALTER TABLE t_frozen_clear_back MODIFY COLUMN y UInt16;
SELECT id, y, z FROM t_frozen_clear_back;
OPTIMIZE TABLE t_frozen_clear_back FINAL;
SELECT id, y, z FROM t_frozen_clear_back;
DROP TABLE t_frozen_clear_back;

SELECT '-- String to a number and back';
CREATE TABLE t_frozen_clear_back (id UInt8, y String DEFAULT '004', z String MATERIALIZED concat(toString(y), '!'))
ENGINE = MergeTree ORDER BY id SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;
INSERT INTO t_frozen_clear_back (id, y) VALUES (1, 'x');
ALTER TABLE t_frozen_clear_back CLEAR COLUMN y, MODIFY COLUMN y UInt8 DEFAULT 6;
SELECT id, y, z FROM t_frozen_clear_back;
ALTER TABLE t_frozen_clear_back MODIFY COLUMN y String;
SELECT id, y, z FROM t_frozen_clear_back;
OPTIMIZE TABLE t_frozen_clear_back FINAL;
SELECT id, y, z FROM t_frozen_clear_back;
DROP TABLE t_frozen_clear_back;

SELECT '-- Nullable value that is not NULL, narrowing, then widening';
CREATE TABLE t_frozen_clear_back (id UInt8, y Nullable(UInt16) DEFAULT 300, z UInt32 MATERIALIZED ifNull(y, 0) + 1)
ENGINE = MergeTree ORDER BY id SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;
INSERT INTO t_frozen_clear_back (id, y) VALUES (1, 99);
ALTER TABLE t_frozen_clear_back CLEAR COLUMN y, MODIFY COLUMN y UInt8 DEFAULT 6;
SELECT id, y, z FROM t_frozen_clear_back;
ALTER TABLE t_frozen_clear_back MODIFY COLUMN y UInt16;
SELECT id, y, z FROM t_frozen_clear_back;
OPTIMIZE TABLE t_frozen_clear_back FINAL;
SELECT id, y, z FROM t_frozen_clear_back;
DROP TABLE t_frozen_clear_back;

SELECT '-- The default of the type, then widening';
CREATE TABLE t_frozen_clear_back (id UInt8, y Int16, z Int32 MATERIALIZED y + 1)
ENGINE = MergeTree ORDER BY id SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;
INSERT INTO t_frozen_clear_back (id, y) VALUES (1, 99);
ALTER TABLE t_frozen_clear_back CLEAR COLUMN y, MODIFY COLUMN y Int8 DEFAULT 6;
SELECT id, y, z FROM t_frozen_clear_back;
ALTER TABLE t_frozen_clear_back MODIFY COLUMN y Int16;
SELECT id, y, z FROM t_frozen_clear_back;
OPTIMIZE TABLE t_frozen_clear_back FINAL;
SELECT id, y, z FROM t_frozen_clear_back;
DROP TABLE t_frozen_clear_back;
