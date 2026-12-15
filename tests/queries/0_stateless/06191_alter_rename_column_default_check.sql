-- https://github.com/ClickHouse/ClickHouse/issues/141573

-- A `DROP COLUMN` after a `RENAME COLUMN` checks the defaults with the new name.
DROP TABLE IF EXISTS t_rename_drop;
CREATE TABLE t_rename_drop (x UInt8, w UInt8, z UInt8 DEFAULT x + 1) ENGINE = MergeTree ORDER BY tuple();
ALTER TABLE t_rename_drop RENAME COLUMN x TO x2, DROP COLUMN w;
DESCRIBE TABLE t_rename_drop;
DROP TABLE t_rename_drop;

-- A type change after a `RENAME COLUMN` checks the stored default with the new name.
DROP TABLE IF EXISTS t_rename_modify_type;
CREATE TABLE t_rename_modify_type (a UInt8, b UInt16 DEFAULT a) ENGINE = MergeTree ORDER BY tuple();
ALTER TABLE t_rename_modify_type RENAME COLUMN a TO a2, MODIFY COLUMN b UInt32;
DESCRIBE TABLE t_rename_modify_type;
DROP TABLE t_rename_modify_type;

-- A type change before a `RENAME COLUMN` checks the stored default with the new name.
DROP TABLE IF EXISTS t_modify_type_rename;
CREATE TABLE t_modify_type_rename (a UInt8, b UInt16 DEFAULT a) ENGINE = MergeTree ORDER BY tuple();
ALTER TABLE t_modify_type_rename MODIFY COLUMN b UInt32, RENAME COLUMN a TO a2;
DESCRIBE TABLE t_modify_type_rename;
DROP TABLE t_modify_type_rename;

-- A new default before a `RENAME COLUMN` that it reads is checked with the new name.
DROP TABLE IF EXISTS t_modify_default_rename;
CREATE TABLE t_modify_default_rename (a UInt8, b UInt16) ENGINE = MergeTree ORDER BY tuple();
ALTER TABLE t_modify_default_rename MODIFY COLUMN b DEFAULT a + 1, RENAME COLUMN a TO a2;
DESCRIBE TABLE t_modify_default_rename;
DROP TABLE t_modify_default_rename;

-- A rename that makes a column in a lambda refer to the lambda argument is still refused with another command.
DROP TABLE IF EXISTS t_rename_lambda;
CREATE TABLE t_rename_lambda (c UInt8, w UInt8, arr Array(UInt8), z Array(UInt8) DEFAULT arrayMap(x -> x + c, arr)) ENGINE = MergeTree ORDER BY tuple();
ALTER TABLE t_rename_lambda RENAME COLUMN c TO x, DROP COLUMN w; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
DROP TABLE t_rename_lambda;
