-- A sorting key column the part does not store has a DEFAULT that reads an earlier key column, whose MODIFY COLUMN to
-- LowCardinality is pending. The sort key of the MergeOnKey patches is evaluated before the alter conversions, from the
-- column in its type in the part.

SET enable_lightweight_update = 1;
-- Disable force_primary_key_reverse_order: `MODIFY ORDER BY` with an ascending `a` would change the direction of the reversed key column
SET force_primary_key_reverse_order = 0;

DROP TABLE IF EXISTS t_lwu_key_default;
CREATE TABLE t_lwu_key_default (a String, v String) ENGINE = MergeTree ORDER BY a
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1, patch_parts_version = 'v2';
INSERT INTO t_lwu_key_default SELECT toString(number), 'foo' FROM numbers(10);
ALTER TABLE t_lwu_key_default ADD COLUMN b UInt64, MODIFY ORDER BY (a, b);
ALTER TABLE t_lwu_key_default MODIFY COLUMN b UInt64 DEFAULT length(a);
SYSTEM STOP MERGES t_lwu_key_default;
UPDATE t_lwu_key_default SET v = 'bar' WHERE a >= '5';
ALTER TABLE t_lwu_key_default MODIFY COLUMN a LowCardinality(String) SETTINGS alter_sync = 0, mutations_sync = 0;

SELECT 'pending', count() FROM system.mutations WHERE database = currentDatabase() AND table = 't_lwu_key_default' AND NOT is_done;
SELECT a, v, b FROM t_lwu_key_default ORDER BY a;
SELECT v, count() FROM t_lwu_key_default GROUP BY v ORDER BY v;

SYSTEM START MERGES t_lwu_key_default;
ALTER TABLE t_lwu_key_default UPDATE v = 'baz' WHERE a = '0' SETTINGS mutations_sync = 2;
SELECT 'materialized', a, v, b FROM t_lwu_key_default ORDER BY a;

DROP TABLE t_lwu_key_default;
