-- Random settings limits: force_primary_key_reverse_order=(0, 0)
-- The sorting key column `k` is missing in the parts, and its default reads the column `w` changed by a lightweight update.
-- The value of `k` must be the one from before the update in the key that patch parts are matched by,
-- in the result, and in the merged part. Otherwise the next updates are lost, and the merged part is not sorted.
-- An ALTER cannot give `k` such a default, so the parts are attached to a table created with it.

-- In the stress tests the AST fuzzer can turn these statements into ones that leave a part not sorted by `k`:
-- https://github.com/ClickHouse/ClickHouse/issues/129600, https://github.com/ClickHouse/ClickHouse/pull/124234
SET ast_fuzzer_runs = 0;
SET enable_lightweight_update = 1, apply_patch_parts = 1, mutations_sync = 2, alter_sync = 2;

DROP TABLE IF EXISTS tab SYNC;
DROP TABLE IF EXISTS src SYNC;

CREATE TABLE src (a UInt64, id UInt64, w String, v String) ENGINE = MergeTree ORDER BY a
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1, patch_parts_version = 'v2',
    apply_patches_on_merge = 1, index_granularity = 8, index_granularity_bytes = '10Mi', enable_vertical_merge_algorithm = 0;

SYSTEM STOP MERGES src;

INSERT INTO src SELECT intDiv(number, 10), number, 'x', 'old' FROM numbers(100);
INSERT INTO src SELECT intDiv(number, 10), number, 'x', 'old' FROM numbers(100, 100);

ALTER TABLE src ADD COLUMN k UInt64, ADD COLUMN from_k UInt64, MODIFY ORDER BY (a, k);

CREATE TABLE tab (a UInt64, id UInt64, w String, v String, k UInt64 DEFAULT length(w), from_k UInt64 DEFAULT k + 1)
ENGINE = MergeTree ORDER BY (a, k) PRIMARY KEY a
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1, patch_parts_version = 'v2',
    apply_patches_on_merge = 1, index_granularity = 8, index_granularity_bytes = '10Mi', enable_vertical_merge_algorithm = 0;

SYSTEM STOP MERGES tab;

ALTER TABLE tab ATTACH PARTITION tuple() FROM src;

UPDATE tab SET w = 'xxx' WHERE id % 10 < 5;
UPDATE tab SET v = 'new' WHERE w = 'xxx';

SELECT 'v', countIf(v = 'new') FROM tab;
SELECT 'v, w', countIf(v = 'new' AND w = 'xxx' AND id % 10 < 5), countIf(v = 'old' AND w = 'x' AND id % 10 >= 5) FROM tab;
SELECT 'v, k', countIf(v = 'new'), countIf(k = 1) FROM tab;
SELECT 'v, from_k', countIf(v = 'new'), countIf(from_k = 2) FROM tab;
SELECT 'prewhere', count(), countIf(k = 1), countIf(from_k = 2) FROM tab PREWHERE v = 'new';

SYSTEM START MERGES tab;
OPTIMIZE TABLE tab FINAL;

SELECT 'merged', count(), countIf(v = 'new' AND w = 'xxx' AND id % 10 < 5), countIf(k = 1), countIf(from_k = 2) FROM tab SETTINGS apply_patch_parts = 0;
SELECT 'sorted', countIf((a, k) < prev) FROM
(
    SELECT a, k, lagInFrame((a, k)) OVER (PARTITION BY _part ORDER BY _part_offset ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS prev FROM tab
);

DROP TABLE tab SYNC;
DROP TABLE src SYNC;
