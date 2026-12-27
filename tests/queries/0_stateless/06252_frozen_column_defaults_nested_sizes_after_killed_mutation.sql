-- A column with a dotted name (`n.a`) is a `String` with a recorded default (see `freeze_column_defaults_on_alter`).
-- The mutation that changes it to an array of the `Nested` data structure `n` is killed, so the part keeps the scalar
-- default, and the reader converts it on read. Another array of the structure (`n.b`) is stored in the part: it is added
-- after the conversion, as the conversion of a column next to a stored array of the structure is refused. When the
-- sizes of the arrays differ, a merge, which writes one sizes stream for the structure, must refuse the part, as it does
-- for a stored scalar, instead of writing the sizes of `n.b` for `n.a`.

SET mutations_sync = 2, alter_sync = 2;

DROP TABLE IF EXISTS t_frozen_nested_sizes;

SELECT '-- The default is longer than the other array';

CREATE TABLE t_frozen_nested_sizes (x UInt8) ENGINE = MergeTree ORDER BY x
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

INSERT INTO t_frozen_nested_sizes VALUES (1);
ALTER TABLE t_frozen_nested_sizes ADD COLUMN `n.a` String DEFAULT '[1,2,3]';
ALTER TABLE t_frozen_nested_sizes MODIFY COLUMN `n.a` DEFAULT '[9,10]';
SYSTEM STOP MERGES t_frozen_nested_sizes;
ALTER TABLE t_frozen_nested_sizes MODIFY COLUMN `n.a` Array(UInt8) SETTINGS alter_sync = 0, mutations_sync = 0;
KILL MUTATION WHERE database = currentDatabase() AND table = 't_frozen_nested_sizes' AND NOT is_done FORMAT Null;
SYSTEM START MERGES t_frozen_nested_sizes;
ALTER TABLE t_frozen_nested_sizes ADD COLUMN `n.b` Array(UInt8) DEFAULT [7, 8];
ALTER TABLE t_frozen_nested_sizes MATERIALIZE COLUMN `n.b`;
SELECT 'killed', * FROM t_frozen_nested_sizes;
OPTIMIZE TABLE t_frozen_nested_sizes FINAL; -- { serverError SIZES_OF_ARRAYS_DONT_MATCH }
SELECT 'after the merge', * FROM t_frozen_nested_sizes;
CHECK TABLE t_frozen_nested_sizes SETTINGS check_query_single_value_result = 1;

DROP TABLE t_frozen_nested_sizes;

SELECT '-- The default is shorter than the other array';

CREATE TABLE t_frozen_nested_sizes (x UInt8) ENGINE = MergeTree ORDER BY x
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

INSERT INTO t_frozen_nested_sizes VALUES (1);
ALTER TABLE t_frozen_nested_sizes ADD COLUMN `n.a` String DEFAULT '[1]';
ALTER TABLE t_frozen_nested_sizes MODIFY COLUMN `n.a` DEFAULT '[9,10]';
SYSTEM STOP MERGES t_frozen_nested_sizes;
ALTER TABLE t_frozen_nested_sizes MODIFY COLUMN `n.a` Array(UInt8) SETTINGS alter_sync = 0, mutations_sync = 0;
KILL MUTATION WHERE database = currentDatabase() AND table = 't_frozen_nested_sizes' AND NOT is_done FORMAT Null;
SYSTEM START MERGES t_frozen_nested_sizes;
ALTER TABLE t_frozen_nested_sizes ADD COLUMN `n.b` Array(UInt8) DEFAULT [7, 8];
ALTER TABLE t_frozen_nested_sizes MATERIALIZE COLUMN `n.b`;
SELECT 'killed', * FROM t_frozen_nested_sizes;
OPTIMIZE TABLE t_frozen_nested_sizes FINAL; -- { serverError SIZES_OF_ARRAYS_DONT_MATCH }
SELECT 'after the merge', * FROM t_frozen_nested_sizes;
CHECK TABLE t_frozen_nested_sizes SETTINGS check_query_single_value_result = 1;

DROP TABLE t_frozen_nested_sizes;
