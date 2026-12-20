-- A column with a dotted name (`n.a`) and a recorded default (see `freeze_column_defaults_on_alter`) is changed to `Array`.
-- It becomes an array of the `Nested` data structure `n`, and the reader of a `Wide` part requests it as a subcolumn
-- of the structure. The part records the default under the name of the column, and the reader has to find it there:
-- the rows keep the value that was recorded for them, converted to the new type.

SET mutations_sync = 2, alter_sync = 2;

DROP TABLE IF EXISTS t_frozen_to_array;

SELECT '-- A Wide part';

CREATE TABLE t_frozen_to_array (x UInt8) ENGINE = MergeTree ORDER BY x
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

INSERT INTO t_frozen_to_array VALUES (1);
ALTER TABLE t_frozen_to_array ADD COLUMN `n.a` String DEFAULT '[1,2]';
ALTER TABLE t_frozen_to_array MODIFY COLUMN `n.a` DEFAULT '[9]';
INSERT INTO t_frozen_to_array (x) VALUES (2);
SELECT * FROM t_frozen_to_array ORDER BY x;
ALTER TABLE t_frozen_to_array MODIFY COLUMN `n.a` Array(UInt8);
SELECT * FROM t_frozen_to_array ORDER BY x;
OPTIMIZE TABLE t_frozen_to_array FINAL;
SELECT * FROM t_frozen_to_array ORDER BY x;

DROP TABLE t_frozen_to_array;

SELECT '-- A Compact part';

CREATE TABLE t_frozen_to_array (x UInt8) ENGINE = MergeTree ORDER BY x
SETTINGS min_bytes_for_wide_part = '10G', min_rows_for_wide_part = 1000000000;

INSERT INTO t_frozen_to_array VALUES (1);
ALTER TABLE t_frozen_to_array ADD COLUMN `n.a` String DEFAULT '[1,2]';
ALTER TABLE t_frozen_to_array MODIFY COLUMN `n.a` DEFAULT '[9]';
ALTER TABLE t_frozen_to_array MODIFY COLUMN `n.a` Array(UInt8);
SELECT * FROM t_frozen_to_array ORDER BY x;

DROP TABLE t_frozen_to_array;

SELECT '-- A Wide part with share_nested_offsets = 0';

CREATE TABLE t_frozen_to_array (x UInt8) ENGINE = MergeTree ORDER BY x
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, share_nested_offsets = 0;

INSERT INTO t_frozen_to_array VALUES (1);
ALTER TABLE t_frozen_to_array ADD COLUMN `n.a` String DEFAULT '[1,2]';
ALTER TABLE t_frozen_to_array MODIFY COLUMN `n.a` DEFAULT '[9]';
ALTER TABLE t_frozen_to_array MODIFY COLUMN `n.a` Array(UInt8);
SELECT * FROM t_frozen_to_array ORDER BY x;

DROP TABLE t_frozen_to_array;

SELECT '-- Reads while the mutation that changes the type is pending';

CREATE TABLE t_frozen_to_array (x UInt8) ENGINE = MergeTree ORDER BY x
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

INSERT INTO t_frozen_to_array VALUES (1);
ALTER TABLE t_frozen_to_array ADD COLUMN `n.a` String DEFAULT '[1,2]';
ALTER TABLE t_frozen_to_array MODIFY COLUMN `n.a` DEFAULT '[9]';
SYSTEM STOP MERGES t_frozen_to_array;
ALTER TABLE t_frozen_to_array MODIFY COLUMN `n.a` Array(UInt8) SETTINGS alter_sync = 0, mutations_sync = 0;
SELECT 'all columns', * FROM t_frozen_to_array;
SELECT 'the column', `n.a` FROM t_frozen_to_array;
SELECT 'the sizes', `n.a`.size0 FROM t_frozen_to_array;
SELECT 'WHERE', x, `n.a` FROM t_frozen_to_array WHERE has(`n.a`, 2);
SELECT 'PREWHERE', x FROM t_frozen_to_array PREWHERE has(`n.a`, 2);
SELECT 'PREWHERE, the current default', count() FROM t_frozen_to_array PREWHERE has(`n.a`, 9);
SELECT 'mutations in progress', count() FROM system.mutations
WHERE database = currentDatabase() AND table = 't_frozen_to_array' AND NOT is_done;
SYSTEM START MERGES t_frozen_to_array;
ALTER TABLE t_frozen_to_array DELETE WHERE 0;
SELECT 'the mutation is done', * FROM t_frozen_to_array;

DROP TABLE t_frozen_to_array;

SELECT '-- Another array of the structure is stored in the part';

CREATE TABLE t_frozen_to_array (x UInt8, `n.b` Array(UInt8)) ENGINE = MergeTree ORDER BY x
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

INSERT INTO t_frozen_to_array VALUES (1, [7, 8]);
ALTER TABLE t_frozen_to_array ADD COLUMN `n.a` String DEFAULT '[1,2]';
ALTER TABLE t_frozen_to_array MODIFY COLUMN `n.a` DEFAULT '[9,10]';
SYSTEM STOP MERGES t_frozen_to_array;
ALTER TABLE t_frozen_to_array MODIFY COLUMN `n.a` Array(UInt8) SETTINGS alter_sync = 0, mutations_sync = 0;
SELECT 'pending', * FROM t_frozen_to_array;
SELECT 'pending', `n.a` FROM t_frozen_to_array;
SYSTEM START MERGES t_frozen_to_array;
ALTER TABLE t_frozen_to_array DELETE WHERE 0;
SELECT 'the mutation is done', * FROM t_frozen_to_array;

DROP TABLE t_frozen_to_array;

SELECT '-- A recorded default of a Nullable column';

CREATE TABLE t_frozen_to_array (x UInt8) ENGINE = MergeTree ORDER BY x
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

INSERT INTO t_frozen_to_array VALUES (1);
ALTER TABLE t_frozen_to_array ADD COLUMN `n.a` Nullable(String) DEFAULT '[1,2]';
ALTER TABLE t_frozen_to_array MODIFY COLUMN `n.a` DEFAULT '[9]';
ALTER TABLE t_frozen_to_array MODIFY COLUMN `n.a` Array(UInt8);
SELECT * FROM t_frozen_to_array ORDER BY x;

DROP TABLE t_frozen_to_array;

SELECT '-- The column is renamed before the type is changed';

CREATE TABLE t_frozen_to_array (x UInt8) ENGINE = MergeTree ORDER BY x
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

INSERT INTO t_frozen_to_array VALUES (1);
ALTER TABLE t_frozen_to_array ADD COLUMN `n.a` String DEFAULT '[1,2]';
ALTER TABLE t_frozen_to_array MODIFY COLUMN `n.a` DEFAULT '[9]';
ALTER TABLE t_frozen_to_array RENAME COLUMN `n.a` TO `n.c`;
SYSTEM STOP MERGES t_frozen_to_array;
ALTER TABLE t_frozen_to_array MODIFY COLUMN `n.c` Array(UInt8) SETTINGS alter_sync = 0, mutations_sync = 0;
SELECT 'pending', * FROM t_frozen_to_array;
SELECT 'pending', `n.c`, `n.c`.size0 FROM t_frozen_to_array WHERE has(`n.c`, 2);
SYSTEM START MERGES t_frozen_to_array;
ALTER TABLE t_frozen_to_array DELETE WHERE 0;
SELECT 'the mutation is done', * FROM t_frozen_to_array;

DROP TABLE t_frozen_to_array;

SELECT '-- The name of the array in the structure has a dot';

CREATE TABLE t_frozen_to_array (x UInt8) ENGINE = MergeTree ORDER BY x
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

INSERT INTO t_frozen_to_array VALUES (1);
ALTER TABLE t_frozen_to_array ADD COLUMN `n.a.b` String DEFAULT '[1,2]', ADD COLUMN `n.c` String DEFAULT '[3,4]';
ALTER TABLE t_frozen_to_array MODIFY COLUMN `n.a.b` DEFAULT '[9]', MODIFY COLUMN `n.c` DEFAULT '[8]';
SYSTEM STOP MERGES t_frozen_to_array;
ALTER TABLE t_frozen_to_array MODIFY COLUMN `n.a.b` Array(UInt8) SETTINGS alter_sync = 0, mutations_sync = 0;
SELECT 'pending', * FROM t_frozen_to_array;
SELECT 'pending', `n.a.b`, `n.a.b`.size0 FROM t_frozen_to_array;
SYSTEM START MERGES t_frozen_to_array;
ALTER TABLE t_frozen_to_array DELETE WHERE 0;
SELECT 'the mutation is done', * FROM t_frozen_to_array;
ALTER TABLE t_frozen_to_array MODIFY COLUMN `n.c` Array(UInt8);
SELECT 'both are arrays', * FROM t_frozen_to_array;

DROP TABLE t_frozen_to_array;

SELECT '-- The mutation of the type change is killed, and a merge writes the column';

CREATE TABLE t_frozen_to_array (x UInt8, `n.b` Array(UInt8)) ENGINE = MergeTree ORDER BY x
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

INSERT INTO t_frozen_to_array VALUES (1, [7, 8]);
ALTER TABLE t_frozen_to_array ADD COLUMN `n.a` String DEFAULT '[1,2]';
ALTER TABLE t_frozen_to_array MODIFY COLUMN `n.a` DEFAULT '[9,10]';
SYSTEM STOP MERGES t_frozen_to_array;
ALTER TABLE t_frozen_to_array MODIFY COLUMN `n.a` Array(UInt8) SETTINGS alter_sync = 0, mutations_sync = 0;
KILL MUTATION WHERE database = currentDatabase() AND table = 't_frozen_to_array' AND NOT is_done FORMAT Null;
SYSTEM START MERGES t_frozen_to_array;
INSERT INTO t_frozen_to_array (x, `n.b`) VALUES (2, [5, 6]);
SELECT 'killed', * FROM t_frozen_to_array ORDER BY x;
OPTIMIZE TABLE t_frozen_to_array FINAL;
SELECT 'merged', * FROM t_frozen_to_array ORDER BY x;
SELECT 'parts', count() FROM system.parts WHERE database = currentDatabase() AND table = 't_frozen_to_array' AND active;

DROP TABLE t_frozen_to_array;

SELECT '-- The default of another column reads the array';

CREATE TABLE t_frozen_to_array (x UInt8) ENGINE = MergeTree ORDER BY x
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

INSERT INTO t_frozen_to_array VALUES (1);
ALTER TABLE t_frozen_to_array ADD COLUMN `n.a` String DEFAULT '[1,2]';
ALTER TABLE t_frozen_to_array MODIFY COLUMN `n.a` DEFAULT '[9]';
SYSTEM STOP MERGES t_frozen_to_array;
ALTER TABLE t_frozen_to_array MODIFY COLUMN `n.a` Array(UInt8) SETTINGS alter_sync = 0, mutations_sync = 0;
ALTER TABLE t_frozen_to_array ADD COLUMN z UInt64 DEFAULT length(`n.a`) + 100 SETTINGS alter_sync = 0;
SELECT 'pending', z FROM t_frozen_to_array;
SELECT 'pending', * FROM t_frozen_to_array;
SYSTEM START MERGES t_frozen_to_array;
ALTER TABLE t_frozen_to_array MATERIALIZE COLUMN z;
SELECT 'materialized', * FROM t_frozen_to_array;

DROP TABLE t_frozen_to_array;
