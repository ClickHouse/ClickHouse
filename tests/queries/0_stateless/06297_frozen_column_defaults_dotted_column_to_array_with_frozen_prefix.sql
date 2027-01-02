-- A column with a dotted name (`n.a`) is a `String` with a frozen default (see `freeze_column_defaults_on_alter`), and
-- the table has another column `n` that is not a `Nested` data structure. The part does not store `n`, it records a
-- frozen default for it. While a `MODIFY COLUMN` of `n.a` to an array is pending, the reader requests `n.a` as the
-- subcolumn `a` of `n`; the frozen default recorded under `n.a` must give the values, not the default of `n` or the
-- current default of `n.a`.

SET alter_sync = 2, mutations_sync = 2;

DROP TABLE IF EXISTS t_frozen_prefix;

CREATE TABLE t_frozen_prefix (id UInt8) ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, share_nested_offsets = 1;

INSERT INTO t_frozen_prefix VALUES (1);
ALTER TABLE t_frozen_prefix ADD COLUMN n UInt8 DEFAULT 3, ADD COLUMN `n.a` String DEFAULT '[1,2]';
ALTER TABLE t_frozen_prefix MODIFY COLUMN n DEFAULT 4, MODIFY COLUMN `n.a` DEFAULT '[9]';
SELECT 'frozen', n, `n.a` FROM t_frozen_prefix;

SYSTEM STOP MERGES t_frozen_prefix;
ALTER TABLE t_frozen_prefix MODIFY COLUMN `n.a` Array(UInt8) SETTINGS alter_sync = 0, mutations_sync = 0;

SELECT 'pending', `n.a` FROM t_frozen_prefix;
SELECT 'pending both', n, `n.a` FROM t_frozen_prefix;
SELECT 'pending all', * FROM t_frozen_prefix;
SELECT 'size', `n.a`.size0 FROM t_frozen_prefix;
SELECT 'prewhere', id FROM t_frozen_prefix PREWHERE has(`n.a`, 2);
SELECT 'where', id FROM t_frozen_prefix WHERE has(`n.a`, 2);

KILL MUTATION WHERE database = currentDatabase() AND table = 't_frozen_prefix' AND NOT is_done FORMAT Null;

DROP TABLE t_frozen_prefix;

-- Both freezes still pending (the part records neither yet).

CREATE TABLE t_frozen_prefix (id UInt8) ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, share_nested_offsets = 1;

INSERT INTO t_frozen_prefix VALUES (1);
ALTER TABLE t_frozen_prefix ADD COLUMN n UInt8 DEFAULT 3, ADD COLUMN `n.a` String DEFAULT '[1,2]';
SYSTEM STOP MERGES t_frozen_prefix;
ALTER TABLE t_frozen_prefix MODIFY COLUMN n DEFAULT 4, MODIFY COLUMN `n.a` DEFAULT '[9]' SETTINGS alter_sync = 0, mutations_sync = 0;
ALTER TABLE t_frozen_prefix MODIFY COLUMN `n.a` Array(UInt8) SETTINGS alter_sync = 0, mutations_sync = 0;

SELECT 'pending freezes', n, `n.a` FROM t_frozen_prefix;
SELECT 'pending freezes', `n.a`, `n.a`.size0 FROM t_frozen_prefix;
SELECT 'pending freezes prewhere', id FROM t_frozen_prefix PREWHERE has(`n.a`, 2);

KILL MUTATION WHERE database = currentDatabase() AND table = 't_frozen_prefix' AND NOT is_done FORMAT Null;

DROP TABLE t_frozen_prefix;
