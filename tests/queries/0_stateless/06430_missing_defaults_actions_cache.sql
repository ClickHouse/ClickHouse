-- A reader analyzes the default expressions of the columns missing in a part once, and executes them for every block.
-- The results must be the same as when the columns are stored, for parts with different sets of columns and blocks with different values.

DROP TABLE IF EXISTS tab;
DROP TABLE IF EXISTS tab_stored;

CREATE TABLE tab (id UInt64, a UInt64, s String) ENGINE = MergeTree ORDER BY id
SETTINGS index_granularity = 64, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

SYSTEM STOP MERGES tab;

INSERT INTO tab SELECT number, number % 10, toString(number % 7) FROM numbers(5000);

ALTER TABLE tab
    ADD COLUMN const UInt64 DEFAULT 42,
    ADD COLUMN zero UInt64,
    ADD COLUMN from_zero UInt64 DEFAULT zero + 1,
    ADD COLUMN from_a UInt64 DEFAULT a * 2 + 1,
    ADD COLUMN from_default String DEFAULT concat(s, '_', toString(from_a)),
    ADD COLUMN t Tuple(x UInt64, y String) DEFAULT (id, from_default),
    ADD COLUMN u UUID DEFAULT generateUUIDv4();

-- This part has some of the columns, and is compact.
ALTER TABLE tab MODIFY SETTING min_bytes_for_wide_part = '1Gi', min_rows_for_wide_part = 1000000000;
INSERT INTO tab (id, a, s, const, from_a) SELECT number + 5000, number % 10, toString(number % 7), number, number % 3 FROM numbers(5000);
ALTER TABLE tab ADD COLUMN last UInt64 DEFAULT from_a + const + length(t.y);

SET max_block_size = 100;

CREATE TABLE tab_stored ENGINE = MergeTree ORDER BY id AS SELECT * FROM tab;

SELECT 'missing', table, sum(rows), sum(has(columns, 'last')) FROM
(
    SELECT table, name, any(rows) AS rows, groupArray(column) AS columns FROM system.parts_columns
    WHERE database = currentDatabase() AND table = 'tab' AND active GROUP BY table, name
)
GROUP BY table;

SELECT 'all columns', (SELECT sum(cityHash64(id, a, s, const, zero, from_zero, from_a, from_default, t, last)) FROM tab)
    = (SELECT sum(cityHash64(id, a, s, const, zero, from_zero, from_a, from_default, t, last)) FROM tab_stored);

SELECT 'constant', sum(cityHash64(const)) = (SELECT sum(cityHash64(const)) FROM tab_stored) FROM tab;
SELECT 'from a column without default', sum(cityHash64(from_zero)) = (SELECT sum(cityHash64(from_zero)) FROM tab_stored) FROM tab;

SELECT 'subcolumns', sum(cityHash64(t.x, t.y)) = (SELECT sum(cityHash64(t.x, t.y)) FROM tab_stored) FROM tab;
SELECT 'virtual columns', count(), sum(from_a), uniqExact(_part) > 1 FROM tab WHERE from_default LIKE '%_1%';

-- The steps of PREWHERE read different columns, and the last blocks have fewer rows.
SELECT 'steps', count(), sum(cityHash64(from_default, last)) = (SELECT sum(cityHash64(from_default, last)) FROM tab_stored WHERE a = 3 AND from_a > 1 AND t.y LIKE '%7%') FROM tab
PREWHERE a = 3 AND from_a > 1 AND t.y LIKE '%7%'
SETTINGS enable_multiple_prewhere_read_steps = 1;

-- The expression is executed for every block.
SELECT 'not deterministic', uniqExact(u) FROM tab;

-- A vertical merge reads the missing columns one by one.
SYSTEM START MERGES tab;
ALTER TABLE tab MODIFY SETTING min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, enable_vertical_merge_algorithm = 1,
    vertical_merge_algorithm_min_rows_to_activate = 1, vertical_merge_algorithm_min_columns_to_activate = 1, vertical_merge_algorithm_min_bytes_to_activate = 0;
OPTIMIZE TABLE tab FINAL;
SELECT 'after merge', (SELECT sum(cityHash64(id, a, s, const, zero, from_zero, from_a, from_default, t, last)) FROM tab)
    = (SELECT sum(cityHash64(id, a, s, const, zero, from_zero, from_a, from_default, t, last)) FROM tab_stored);

DROP TABLE tab;
DROP TABLE tab_stored;

-- The patch part is applied by the key column `k` missing in the part. It is computed before the patch is applied,
-- and the other missing columns after that.

-- `ALTER TABLE ... MODIFY ORDER BY` cannot express `DESC`.
SET force_primary_key_reverse_order = 0;
SET enable_lightweight_update = 1, apply_patch_parts = 1;

CREATE TABLE tab (a UInt64, v String) ENGINE = MergeTree PRIMARY KEY a ORDER BY a
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1, patch_parts_version = 'v2';

INSERT INTO tab SELECT intDiv(number, 10), 'old' FROM numbers(1000);

ALTER TABLE tab ADD COLUMN k UInt64, MODIFY ORDER BY (a, k);
-- With `freeze_column_defaults_on_alter = 0` the rows of the old parts take the new default expression.
ALTER TABLE tab MODIFY COLUMN k UInt64 DEFAULT a + 100 SETTINGS freeze_column_defaults_on_alter = 0;
ALTER TABLE tab ADD COLUMN from_k UInt64 DEFAULT k + 1, ADD COLUMN from_v String DEFAULT concat(v, '!');

UPDATE tab SET v = 'new' WHERE a >= 50;

SELECT 'missing key of a patch', countIf(k = a + 100), countIf(from_k = a + 101), countIf(v = 'new'), countIf(from_v = 'new!') FROM tab;

DROP TABLE tab;
