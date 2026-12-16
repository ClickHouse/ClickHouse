-- Tags: no-parallel, no-fasttest
-- Tag no-parallel: uses the server-global failpoint mt_select_parts_to_mutate_no_free_threads

-- A column with a dotted name (`n.a`) is a `String`. A pending `CLEAR COLUMN` drops what the part stores for it, and a
-- later pending `MODIFY COLUMN` to an array of the `Nested` data structure `n` freezes its old default (see
-- `freeze_column_defaults_on_alter`), which the reader converts on read. Another array of the structure (`n.b`) is
-- stored in the part. When the sizes of the arrays differ, a merge, which writes one sizes stream for the structure,
-- must refuse the part instead of writing the sizes of `n.b` for `n.a`.

SET alter_sync = 0, mutations_sync = 0;

DROP TABLE IF EXISTS t_frozen_nested_sizes_clear;

SYSTEM ENABLE FAILPOINT mt_select_parts_to_mutate_no_free_threads;

SELECT '-- The default is longer than the other array';

CREATE TABLE t_frozen_nested_sizes_clear (x UInt8, `n.b` Array(UInt8), `n.a` String DEFAULT '[1,2,3]')
ENGINE = MergeTree ORDER BY x
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

INSERT INTO t_frozen_nested_sizes_clear VALUES (1, [7, 8], '[5,6]');
ALTER TABLE t_frozen_nested_sizes_clear CLEAR COLUMN `n.a`;
ALTER TABLE t_frozen_nested_sizes_clear MODIFY COLUMN `n.a` Array(UInt8) DEFAULT [9, 10];
SELECT 'pending', * FROM t_frozen_nested_sizes_clear;
OPTIMIZE TABLE t_frozen_nested_sizes_clear FINAL; -- { serverError SIZES_OF_ARRAYS_DONT_MATCH }
SELECT 'after the merge', * FROM t_frozen_nested_sizes_clear;

DROP TABLE t_frozen_nested_sizes_clear;

SELECT '-- The default is shorter than the other array';

CREATE TABLE t_frozen_nested_sizes_clear (x UInt8, `n.b` Array(UInt8), `n.a` String DEFAULT '[1]')
ENGINE = MergeTree ORDER BY x
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

INSERT INTO t_frozen_nested_sizes_clear VALUES (1, [7, 8], '[5,6]');
ALTER TABLE t_frozen_nested_sizes_clear CLEAR COLUMN `n.a`;
ALTER TABLE t_frozen_nested_sizes_clear MODIFY COLUMN `n.a` Array(UInt8) DEFAULT [9, 10];
SELECT 'pending', * FROM t_frozen_nested_sizes_clear;
OPTIMIZE TABLE t_frozen_nested_sizes_clear FINAL; -- { serverError SIZES_OF_ARRAYS_DONT_MATCH }
SELECT 'after the merge', * FROM t_frozen_nested_sizes_clear;

DROP TABLE t_frozen_nested_sizes_clear;

SYSTEM DISABLE FAILPOINT mt_select_parts_to_mutate_no_free_threads;
