DROP TABLE IF EXISTS t_lwu_default_chain;

SET mutations_sync = 2;

CREATE TABLE t_lwu_default_chain (id UInt64, x UInt64)
ENGINE = MergeTree ORDER BY id
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;

INSERT INTO t_lwu_default_chain SELECT number, number FROM numbers(3);

ALTER TABLE t_lwu_default_chain ADD COLUMN y UInt64 DEFAULT 5;
ALTER TABLE t_lwu_default_chain ADD COLUMN a UInt64 DEFAULT y + 1;
ALTER TABLE t_lwu_default_chain ADD COLUMN b UInt64 DEFAULT a + 1;

UPDATE t_lwu_default_chain SET y = 100 WHERE id = 1;

SELECT id, y, a, b FROM t_lwu_default_chain ORDER BY id;
SELECT id, b FROM t_lwu_default_chain ORDER BY id;
SELECT id, b FROM t_lwu_default_chain WHERE a = 101;

UPDATE t_lwu_default_chain SET a = 1000 WHERE id = 2;

SELECT id, y, a, b FROM t_lwu_default_chain ORDER BY id;

ALTER TABLE t_lwu_default_chain MATERIALIZE COLUMN a;

SELECT id, y, a FROM t_lwu_default_chain ORDER BY id SETTINGS apply_patch_parts = 0;

DROP TABLE t_lwu_default_chain;
