-- `enable_block_number_column` and `enable_block_offset_column` can be set only when the table is created.
-- Parts keep the columns they were written with, so a change of the settings on an existing table can leave
-- duplicates in (`_block_number`, `_block_offset`) and make lightweight updates modify wrong rows.

DROP TABLE IF EXISTS t_alter_block_columns;

CREATE TABLE t_alter_block_columns (id UInt64, v String) ENGINE = MergeTree ORDER BY id
SETTINGS enable_block_number_column = 0, enable_block_offset_column = 1;

INSERT INTO t_alter_block_columns SELECT number, 'a' FROM numbers(5);
INSERT INTO t_alter_block_columns SELECT number + 5, 'b' FROM numbers(5);
OPTIMIZE TABLE t_alter_block_columns FINAL;

-- This is the state that must not get `enable_block_number_column`: the pairs are not unique.
SELECT count(), uniqExact(_block_number, _block_offset) FROM t_alter_block_columns;

ALTER TABLE t_alter_block_columns MODIFY SETTING enable_block_number_column = 1; -- { serverError BAD_ARGUMENTS }
ALTER TABLE t_alter_block_columns MODIFY SETTING allow_experimental_block_number_column = 1; -- { serverError BAD_ARGUMENTS }
ALTER TABLE t_alter_block_columns MODIFY SETTING enable_block_number_column = 1, enable_block_offset_column = 1; -- { serverError BAD_ARGUMENTS }
ALTER TABLE t_alter_block_columns MODIFY SETTING enable_block_offset_column = 0; -- { serverError BAD_ARGUMENTS }
ALTER TABLE t_alter_block_columns MODIFY SETTING enable_block_offset_column = DEFAULT; -- { serverError BAD_ARGUMENTS }
ALTER TABLE t_alter_block_columns RESET SETTING enable_block_offset_column; -- { serverError BAD_ARGUMENTS }
ALTER TABLE t_alter_block_columns RESET SETTING allow_experimental_block_number_column; -- { serverError BAD_ARGUMENTS }

-- Even an `ALTER` that keeps the current value.
ALTER TABLE t_alter_block_columns MODIFY SETTING enable_block_number_column = 0; -- { serverError BAD_ARGUMENTS }
ALTER TABLE t_alter_block_columns MODIFY SETTING enable_block_offset_column = 1; -- { serverError BAD_ARGUMENTS }

-- Together with another setting.
ALTER TABLE t_alter_block_columns MODIFY SETTING merge_with_ttl_timeout = 100, enable_block_number_column = 1; -- { serverError BAD_ARGUMENTS }

-- Other alters are not affected.
ALTER TABLE t_alter_block_columns MODIFY SETTING merge_with_ttl_timeout = 100;
ALTER TABLE t_alter_block_columns ADD COLUMN c UInt8;

SELECT extractAll(engine_full, 'enable_block_\\w+_column = \\w+') FROM system.tables WHERE database = currentDatabase() AND name = 't_alter_block_columns';

DROP TABLE t_alter_block_columns;

-- It does not matter what the table has now: an empty table with both settings disabled is refused as well.
CREATE TABLE t_alter_block_columns (id UInt64, v String) ENGINE = MergeTree ORDER BY id
SETTINGS enable_block_number_column = 0, enable_block_offset_column = 0;

ALTER TABLE t_alter_block_columns MODIFY SETTING enable_block_number_column = 1, enable_block_offset_column = 1; -- { serverError BAD_ARGUMENTS }
ALTER TABLE t_alter_block_columns MODIFY SETTING enable_block_number_column = 1; -- { serverError BAD_ARGUMENTS }
ALTER TABLE t_alter_block_columns MODIFY SETTING enable_block_offset_column = 1; -- { serverError BAD_ARGUMENTS }

DROP TABLE t_alter_block_columns;

-- The only allowed change is to disable both settings at once on a table that has both. It cannot be undone.
CREATE TABLE t_alter_block_columns (id UInt64, v String) ENGINE = MergeTree ORDER BY id
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;

INSERT INTO t_alter_block_columns SELECT number, 'a' FROM numbers(5);

ALTER TABLE t_alter_block_columns MODIFY SETTING enable_block_number_column = 0; -- { serverError BAD_ARGUMENTS }
ALTER TABLE t_alter_block_columns MODIFY SETTING enable_block_offset_column = 0; -- { serverError BAD_ARGUMENTS }
ALTER TABLE t_alter_block_columns RESET SETTING enable_block_number_column; -- { serverError BAD_ARGUMENTS }
ALTER TABLE t_alter_block_columns MODIFY SETTING enable_block_number_column = 0, enable_block_offset_column = 0;

SELECT extractAll(engine_full, 'enable_block_\\w+_column = \\w+') FROM system.tables WHERE database = currentDatabase() AND name = 't_alter_block_columns';

ALTER TABLE t_alter_block_columns MODIFY SETTING enable_block_number_column = 1, enable_block_offset_column = 1; -- { serverError BAD_ARGUMENTS }

DROP TABLE t_alter_block_columns;
