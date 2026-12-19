-- A column with a dotted name (`n.a`) is a `String` with a frozen default (see `freeze_column_defaults_on_alter`), and
-- the part stores another column `n` that is not a `Nested` data structure. While a `MODIFY COLUMN` of `n.a` to an
-- array is pending, the reader requests `n.a` as the subcolumn `a` of `n`; the frozen default recorded under `n.a`
-- must still give the values, not the current default.

SET alter_sync = 2, mutations_sync = 2;

DROP TABLE IF EXISTS t_frozen_scalar_prefix;

CREATE TABLE t_frozen_scalar_prefix (id UInt8, n UInt8) ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, share_nested_offsets = 1;

INSERT INTO t_frozen_scalar_prefix VALUES (1, 3);
ALTER TABLE t_frozen_scalar_prefix ADD COLUMN `n.a` String DEFAULT '[1,2]';
ALTER TABLE t_frozen_scalar_prefix MODIFY COLUMN `n.a` DEFAULT '[9]';
SELECT 'frozen', `n.a` FROM t_frozen_scalar_prefix;

SYSTEM STOP MERGES t_frozen_scalar_prefix;
ALTER TABLE t_frozen_scalar_prefix MODIFY COLUMN `n.a` Array(UInt8) SETTINGS alter_sync = 0, mutations_sync = 0;

SELECT 'pending', * FROM t_frozen_scalar_prefix;
SELECT 'size', `n.a`.size0 FROM t_frozen_scalar_prefix;
SELECT 'prewhere', id FROM t_frozen_scalar_prefix PREWHERE has(`n.a`, 2);
SELECT 'where', id FROM t_frozen_scalar_prefix WHERE has(`n.a`, 2);

KILL MUTATION WHERE database = currentDatabase() AND table = 't_frozen_scalar_prefix' AND NOT is_done FORMAT Null;

DROP TABLE t_frozen_scalar_prefix;
