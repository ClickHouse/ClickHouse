-- Random settings limits: force_primary_key_reverse_order=(0, 0)
-- The parts of `dst` come from tables without the DEFAULT, so they do not store the sorting key column `k`. Its value
-- must stay the one from before an update of the column `w` that the DEFAULT reads: the rows are sorted by that value.

-- ast_fuzzer_runs = 0: a fuzzed INSERT of another `w` before ATTACH PARTITION gives a part that is not sorted by `k`.
SET mutations_sync = 2, alter_sync = 2, enable_lightweight_update = 1, apply_patch_parts = 1, apply_mutations_on_fly = 0, ast_fuzzer_runs = 0;

CREATE TABLE src_wide (a UInt64, id UInt64, w String, v String) ENGINE = MergeTree ORDER BY a
SETTINGS index_granularity = 8, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, enable_block_number_column = 1, enable_block_offset_column = 1;

CREATE TABLE src_compact (a UInt64, id UInt64, w String, v String) ENGINE = MergeTree ORDER BY a
SETTINGS index_granularity = 8, min_bytes_for_wide_part = '1G', min_rows_for_wide_part = 0, enable_block_number_column = 1, enable_block_offset_column = 1;

INSERT INTO src_wide SELECT intDiv(number, 10), number, 'x', 'old' FROM numbers(100);
INSERT INTO src_compact SELECT * FROM src_wide;
ALTER TABLE src_wide ADD COLUMN k UInt64, MODIFY ORDER BY (a, k);
ALTER TABLE src_compact ADD COLUMN k UInt64, MODIFY ORDER BY (a, k);

CREATE TABLE dst (a UInt64, id UInt64, w String, v String, k UInt64 DEFAULT length(w)) ENGINE = MergeTree ORDER BY (a, k) PRIMARY KEY a
SETTINGS index_granularity = 8, enable_block_number_column = 1, enable_block_offset_column = 1, apply_patches_on_merge = 1;

CREATE VIEW state AS
SELECT
    countIf((a, k) < prev) AS unsorted,
    arraySort(groupUniqArray(k)) AS keys,
    countIf(w = 'xxx') AS new_w,
    countIf(v = 'new') AS new_v,
    (SELECT count() FROM system.parts_columns WHERE database = currentDatabase() AND table = 'dst' AND active AND column = 'k' AND name NOT LIKE 'patch-%') AS stored
FROM (SELECT a, k, w, v, lagInFrame((a, k)) OVER (PARTITION BY _part ORDER BY _part_offset ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS prev FROM dst);

ALTER TABLE dst ATTACH PARTITION tuple() FROM src_wide;
SELECT 'attached', * FROM state;

ALTER TABLE dst UPDATE w = 'xxx' WHERE id % 10 = 3;
SELECT 'ALTER UPDATE, wide', * FROM state;
OPTIMIZE TABLE dst FINAL;
SELECT 'OPTIMIZE FINAL', * FROM state;

TRUNCATE TABLE dst;
ALTER TABLE dst ATTACH PARTITION tuple() FROM src_compact;
ALTER TABLE dst UPDATE w = 'xxx' WHERE id % 10 = 3;
SELECT 'ALTER UPDATE, compact', * FROM state;

TRUNCATE TABLE dst;
ALTER TABLE dst MODIFY SETTING patch_parts_version = 'v1';
ALTER TABLE dst ATTACH PARTITION tuple() FROM src_wide;
UPDATE dst SET w = 'xxx' WHERE id % 10 = 3;
SELECT 'UPDATE v1', * FROM state;
SELECT 'UPDATE v1, PREWHERE', count(), countIf(k = 1) FROM dst PREWHERE w = 'xxx';
ALTER TABLE dst UPDATE v = 'new' WHERE id = 1000;
SELECT 'UPDATE v1, ALTER UPDATE of another column', * FROM state;

TRUNCATE TABLE dst;
ALTER TABLE dst ATTACH PARTITION tuple() FROM src_wide;
UPDATE dst SET w = 'xxx' WHERE id % 10 = 3;
ALTER TABLE dst DELETE WHERE id = 0;
SELECT 'UPDATE v1, ALTER DELETE', * FROM state;

TRUNCATE TABLE dst;
ALTER TABLE dst ATTACH PARTITION tuple() FROM src_wide;
UPDATE dst SET w = 'xxx' WHERE id % 10 = 3;
ALTER TABLE dst MODIFY SETTING patch_parts_version = 'v2';
UPDATE dst SET v = 'new' WHERE id % 10 IN (3, 4);
SELECT 'UPDATE v1, UPDATE v2', * FROM state;

TRUNCATE TABLE dst;
ALTER TABLE dst ATTACH PARTITION tuple() FROM src_wide;
UPDATE dst SET w = 'xxx' WHERE id % 10 = 3;
ALTER TABLE dst APPLY PATCHES;
SELECT 'UPDATE v2, APPLY PATCHES', * FROM state;

TRUNCATE TABLE dst;
ALTER TABLE dst ATTACH PARTITION tuple() FROM src_wide;
SYSTEM STOP MERGES dst;
ALTER TABLE dst UPDATE w = 'xxx' WHERE id % 10 = 3 SETTINGS mutations_sync = 0;
UPDATE dst SET v = 'new' WHERE id % 10 IN (3, 4);
SYSTEM START MERGES dst;
ALTER TABLE dst UPDATE id = id WHERE 0;
SELECT 'UPDATE v2 next to a pending ALTER UPDATE', * FROM state;

DROP TABLE state;
DROP TABLE dst;

-- The DEFAULT reads `w` through another column that is not stored.
ALTER TABLE src_wide ADD COLUMN d UInt64;
CREATE TABLE dst (a UInt64, id UInt64, w String, v String, k UInt64 DEFAULT d, d UInt64 DEFAULT length(w)) ENGINE = MergeTree ORDER BY (a, k) PRIMARY KEY a
SETTINGS index_granularity = 8, enable_block_number_column = 1, enable_block_offset_column = 1;
ALTER TABLE dst ATTACH PARTITION tuple() FROM src_wide;
ALTER TABLE dst UPDATE w = 'xxx' WHERE id % 10 = 3;
SELECT 'chain of defaults', countIf((a, k) < prev), arraySort(groupUniqArray(k)), arraySort(groupUniqArray(d))
FROM (SELECT a, k, d, lagInFrame((a, k)) OVER (PARTITION BY _part ORDER BY _part_offset ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS prev FROM dst);
DROP TABLE dst;

-- A query reads `k` only through another column that is not stored.
CREATE TABLE dst (a UInt64, id UInt64, w String, v String, k UInt64 DEFAULT length(w), d UInt64 DEFAULT k + 1) ENGINE = MergeTree ORDER BY (a, k) PRIMARY KEY a
SETTINGS index_granularity = 8, enable_block_number_column = 1, enable_block_offset_column = 1, patch_parts_version = 'v1';
ALTER TABLE dst ATTACH PARTITION tuple() FROM src_wide;
UPDATE dst SET w = 'xxx' WHERE id % 10 = 3;
SELECT 'column computed from the sorting key', arraySort(groupUniqArray(d)) FROM dst;
DROP TABLE dst;
DROP TABLE src_wide;

-- The sorting key is a subcolumn.
CREATE TABLE src_wide (a UInt64, id UInt64, w String) ENGINE = MergeTree ORDER BY a
SETTINGS index_granularity = 8, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, enable_block_number_column = 1, enable_block_offset_column = 1;
INSERT INTO src_wide SELECT intDiv(number, 10), number, 'x' FROM numbers(100);
ALTER TABLE src_wide ADD COLUMN t Tuple(k UInt64), MODIFY ORDER BY (a, t.k);
CREATE TABLE dst (a UInt64, id UInt64, w String, t Tuple(k UInt64) DEFAULT tuple(length(w))) ENGINE = MergeTree ORDER BY (a, t.k) PRIMARY KEY a
SETTINGS index_granularity = 8, enable_block_number_column = 1, enable_block_offset_column = 1, patch_parts_version = 'v1';
ALTER TABLE dst ATTACH PARTITION tuple() FROM src_wide;
UPDATE dst SET w = 'xxx' WHERE id % 10 = 3;
SELECT 'subcolumn', countIf((a, k) < prev), arraySort(groupUniqArray(k))
FROM (SELECT a, t.k AS k, lagInFrame((a, k)) OVER (PARTITION BY _part ORDER BY _part_offset ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS prev FROM dst);
SELECT 'whole column', arraySort(groupUniqArray(t)) FROM dst;
DROP TABLE dst;
DROP TABLE src_wide;

-- A pending change of the type of `w`: the value of `w` in the part cannot be converted, the updated one can.
CREATE TABLE src_wide (a UInt64, id UInt64, w String) ENGINE = MergeTree ORDER BY a
SETTINGS index_granularity = 8, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, enable_block_number_column = 1, enable_block_offset_column = 1;
INSERT INTO src_wide SELECT intDiv(number, 10), number, if(number % 10 = 3, 'x', '1') FROM numbers(100);
ALTER TABLE src_wide ADD COLUMN k UInt64, MODIFY ORDER BY (a, k);
CREATE TABLE dst (a UInt64, id UInt64, w String, k UInt64 DEFAULT length(toString(w))) ENGINE = MergeTree ORDER BY (a, k) PRIMARY KEY a
SETTINGS index_granularity = 8, enable_block_number_column = 1, enable_block_offset_column = 1, patch_parts_version = 'v1';
ALTER TABLE dst ATTACH PARTITION tuple() FROM src_wide;
UPDATE dst SET w = '100' WHERE w = 'x';
SYSTEM STOP MERGES dst;
ALTER TABLE dst MODIFY COLUMN w UInt64 SETTINGS alter_sync = 0;
SELECT 'pending MODIFY COLUMN', sum(w), arraySort(groupUniqArray(k)) FROM dst;
SYSTEM START MERGES dst;
ALTER TABLE dst UPDATE id = id WHERE 0;
SELECT 'finished MODIFY COLUMN', sum(w), arraySort(groupUniqArray(k)), countIf((a, k) < prev)
FROM (SELECT a, k, w, lagInFrame((a, k)) OVER (PARTITION BY _part ORDER BY _part_offset ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS prev FROM dst);
DROP TABLE dst;
DROP TABLE src_wide;

-- The DEFAULT gives another value for the old type of `w`: 2 for '01', 1 for 1. The patch does not change `w`, so the new type counts.
CREATE TABLE src_type (a UInt64, id UInt64, w String, v String) ENGINE = MergeTree ORDER BY a
SETTINGS index_granularity = 8, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, enable_block_number_column = 1, enable_block_offset_column = 1;
INSERT INTO src_type SELECT a, id, '01', v FROM src_compact;
ALTER TABLE src_type ADD COLUMN k UInt64, MODIFY ORDER BY (a, k);
CREATE TABLE dst (a UInt64, id UInt64, w String, v String, k UInt64 DEFAULT length(toString(w))) ENGINE = MergeTree ORDER BY (a, k) PRIMARY KEY a
SETTINGS index_granularity = 8, enable_block_number_column = 1, enable_block_offset_column = 1, patch_parts_version = 'v1';
ALTER TABLE dst ATTACH PARTITION tuple() FROM src_type;
UPDATE dst SET v = 'new' WHERE id % 10 = 3;
SYSTEM STOP MERGES dst;
ALTER TABLE dst MODIFY COLUMN w UInt64 SETTINGS alter_sync = 0;
SELECT 'pending MODIFY COLUMN, UPDATE v1 of another column', arraySort(groupUniqArray(k)), countIf(v = 'new') FROM dst;
DROP TABLE dst;
DROP TABLE src_type;

-- A TTL resets `w` in some of the rows.
CREATE TABLE dst (a UInt64, id UInt64, w String, v String, k UInt64 DEFAULT length(w)) ENGINE = MergeTree ORDER BY (a, k) PRIMARY KEY a
SETTINGS index_granularity = 8, enable_block_number_column = 1, enable_block_offset_column = 1;
ALTER TABLE dst ATTACH PARTITION tuple() FROM src_compact;
ALTER TABLE dst MODIFY COLUMN w String TTL if(id % 10 = 3, toDate('2000-01-01'), toDate('2100-01-01')) + INTERVAL 1 DAY SETTINGS materialize_ttl_after_modify = 0;
ALTER TABLE dst MATERIALIZE TTL;
SELECT 'column TTL', countIf((a, k) < prev), arraySort(groupUniqArray(k)), countIf(w = ''), (SELECT count() FROM system.parts_columns WHERE database = currentDatabase() AND table = 'dst' AND active AND column = 'k')
FROM (SELECT a, k, w, lagInFrame((a, k)) OVER (PARTITION BY _part ORDER BY _part_offset ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS prev FROM dst);
DROP TABLE dst;
DROP TABLE src_compact;

-- `MATERIALIZE COLUMN` changes the stored values of a column that the DEFAULT reads.
CREATE TABLE src_wide (a UInt64, id UInt64, m UInt64 MATERIALIZED 1) ENGINE = MergeTree ORDER BY a
SETTINGS index_granularity = 8, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, enable_block_number_column = 1, enable_block_offset_column = 1;
INSERT INTO src_wide SELECT intDiv(number, 10), number FROM numbers(100);
ALTER TABLE src_wide ADD COLUMN k UInt64, MODIFY ORDER BY (a, k);
CREATE TABLE dst (a UInt64, id UInt64, m UInt64 MATERIALIZED if(id % 10 = 3, 3, 1), k UInt64 DEFAULT m) ENGINE = MergeTree ORDER BY (a, k) PRIMARY KEY a
SETTINGS index_granularity = 8, enable_block_number_column = 1, enable_block_offset_column = 1;
ALTER TABLE dst ATTACH PARTITION tuple() FROM src_wide;
ALTER TABLE dst MATERIALIZE COLUMN m;
SELECT 'MATERIALIZE COLUMN', countIf((a, k) < prev), arraySort(groupUniqArray(k)), countIf(m = 3), (SELECT count() FROM system.parts_columns WHERE database = currentDatabase() AND table = 'dst' AND active AND column = 'k')
FROM (SELECT a, k, m, lagInFrame((a, k)) OVER (PARTITION BY _part ORDER BY _part_offset ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS prev FROM dst);
DROP TABLE dst;
DROP TABLE src_wide;

-- While `CLEAR COLUMN w` is pending, `w` is already read as its DEFAULT, so `k` depends on `q`. One mutation of the part runs both commands,
-- because `UPDATE` is queued first.
CREATE TABLE src (a UInt64, id UInt64, q UInt64, w String) ENGINE = MergeTree ORDER BY a
SETTINGS index_granularity = 8, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, enable_block_number_column = 1, enable_block_offset_column = 1;
INSERT INTO src SELECT intDiv(number, 10), number, 1, 'x' FROM numbers(100);
ALTER TABLE src ADD COLUMN k UInt64, MODIFY ORDER BY (a, k);
CREATE TABLE dst (a UInt64, id UInt64, q UInt64, w String DEFAULT toString(q), k UInt64 DEFAULT length(w)) ENGINE = MergeTree ORDER BY (a, k) PRIMARY KEY a
SETTINGS index_granularity = 8, enable_block_number_column = 1, enable_block_offset_column = 1;
ALTER TABLE dst ATTACH PARTITION tuple() FROM src;
SYSTEM STOP MERGES dst;
ALTER TABLE dst UPDATE q = 100 WHERE id % 10 = 3 SETTINGS mutations_sync = 0;
ALTER TABLE dst CLEAR COLUMN w SETTINGS mutations_sync = 0, alter_sync = 0;
SYSTEM START MERGES dst;
ALTER TABLE dst UPDATE id = id WHERE 0;
SELECT 'ALTER UPDATE next to a pending CLEAR COLUMN', countIf((a, k) < prev), arraySort(groupUniqArray(k)), (SELECT count() FROM system.parts_columns WHERE database = currentDatabase() AND table = 'dst' AND active AND column = 'k')
FROM (SELECT a, k, lagInFrame((a, k)) OVER (PARTITION BY _part ORDER BY _part_offset ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS prev FROM dst);
DROP TABLE dst;
DROP TABLE src;
