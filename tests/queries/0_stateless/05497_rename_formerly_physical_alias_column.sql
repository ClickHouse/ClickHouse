DROP TABLE IF EXISTS t_rename_formerly_physical_alias;

CREATE TABLE t_rename_formerly_physical_alias (id UInt64, a UInt64)
ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 1000000000, min_rows_for_wide_part = 1000000000;

INSERT INTO t_rename_formerly_physical_alias VALUES (1, 42);
ALTER TABLE t_rename_formerly_physical_alias MODIFY COLUMN a UInt64 ALIAS id + 100;
ALTER TABLE t_rename_formerly_physical_alias RENAME COLUMN a TO a_old SETTINGS alter_sync = 2;

-- `SELECT` returns the correct value even if the rewrite stored the alias in the part.
SELECT id, a_old FROM t_rename_formerly_physical_alias;
SELECT column
FROM system.parts_columns
WHERE database = currentDatabase() AND table = 't_rename_formerly_physical_alias'
    AND active AND column IN ('id', 'a', 'a_old')
ORDER BY column;

DROP TABLE t_rename_formerly_physical_alias;
