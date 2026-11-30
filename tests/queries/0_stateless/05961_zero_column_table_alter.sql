-- A table can reach zero columns, e.g. when the only column is dropped while an `ADD COLUMN
-- IF NOT EXISTS` of the same ALTER is parsed as ignored because the column existed at
-- validation time. The stored CREATE query of such a table has no structure section (the
-- formatter omits an empty column list), and any further ALTER must re-add it instead of
-- failing with "Cannot alter table ... metadata doesn't have structure". Found by the AST fuzzer.
--
-- `MergeTree` tables always carry an implicit `_minmax_count_projection`, and an ALTER that
-- would leave them without columns is refused early (`Empty list of columns passed` from the
-- projection rebuild, or `Cannot DROP or CLEAR all columns` for a single `DROP COLUMN`).
-- `Memory` has no implicit projection, so the zero-column state is reachable only there.

DROP TABLE IF EXISTS zero_column_alter;

CREATE TABLE zero_column_alter (x Int64)
ENGINE = Memory;

-- Leave the table with zero columns: `prepare` ignores the addition because `x` exists.
ALTER TABLE zero_column_alter (DROP COLUMN x), (ADD COLUMN IF NOT EXISTS x Int64 DEFAULT 7);

SELECT count() FROM system.columns
WHERE database = currentDatabase() AND table = 'zero_column_alter';

-- Sanity check: this is the zero-column state whose stored CREATE query has no structure.
SELECT positionCaseInsensitive(create_table_query, 'Int64') > 0 AS has_old_structure
FROM system.tables
WHERE database = currentDatabase() AND name = 'zero_column_alter';

-- The implicit projection of a MergeTree table refuses the same combination of commands.
DROP TABLE IF EXISTS zero_column_merge_tree;

CREATE TABLE zero_column_merge_tree (x Int64)
ENGINE = MergeTree ORDER BY tuple();

ALTER TABLE zero_column_merge_tree (DROP COLUMN x), (ADD COLUMN IF NOT EXISTS x Int64 DEFAULT 7); -- { serverError EMPTY_LIST_OF_COLUMNS_PASSED }

SELECT count() FROM system.columns
WHERE database = currentDatabase() AND table = 'zero_column_merge_tree';

-- Previously the next ALTER failed with a logical error: "Cannot alter table ...
-- metadata doesn't have structure".
ALTER TABLE zero_column_alter
    (DROP COLUMN IF EXISTS x), (ADD COLUMN IF NOT EXISTS x Nullable(Int32) DEFAULT 7),
    (RENAME COLUMN IF EXISTS ry TO rx);

SELECT name, type, default_kind, default_expression
FROM system.columns
WHERE database = currentDatabase() AND table = 'zero_column_alter'
ORDER BY name;

SELECT positionCaseInsensitive(create_table_query, 'Nullable(Int32)') > 0 AS has_new_structure
FROM system.tables
WHERE database = currentDatabase() AND name = 'zero_column_alter';

INSERT INTO zero_column_alter VALUES (1);

SELECT x FROM zero_column_alter ORDER BY x;

DROP TABLE zero_column_alter;
DROP TABLE zero_column_merge_tree;
