-- The byte estimates of `EXPLAIN ESTIMATE` count the array sizes that a member of a `Nested` added after the part was
-- written reads from a stored sibling, and the patch parts of lightweight updates that the read applies.

SET optimize_use_projections = 0, optimize_use_implicit_projections = 0;

DROP TABLE IF EXISTS estimate_nested_added;
CREATE TABLE estimate_nested_added (id UInt8, n Nested(a UInt64))
ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, ratio_of_defaults_for_sparse_serialization = 1;
INSERT INTO estimate_nested_added SELECT number % 2, [number, number + 1] FROM numbers(1000);
ALTER TABLE estimate_nested_added ADD COLUMN n.b Array(UInt8);

-- 1000 bytes of `id` and 8000 of the sizes of `n`, which the part stores with `n.a`.
SELECT 'added nested size0', data_uncompressed_bytes FROM (EXPLAIN ESTIMATE SELECT id, n.b.size0 FROM estimate_nested_added);
SELECT 'added nested member', data_uncompressed_bytes FROM (EXPLAIN ESTIMATE SELECT id, n.b FROM estimate_nested_added);
SELECT sum(n.b.size0) FROM estimate_nested_added;

DROP TABLE estimate_nested_added;

DROP TABLE IF EXISTS estimate_patch;
CREATE TABLE estimate_patch (id UInt64, payload String)
ENGINE = MergeTree ORDER BY id
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1,
    min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, ratio_of_defaults_for_sparse_serialization = 1;
SYSTEM STOP MERGES estimate_patch;
INSERT INTO estimate_patch SELECT number, 'a' FROM numbers(1000);

SET enable_lightweight_update = 1;
UPDATE estimate_patch SET payload = repeat('x', 1000) WHERE 1;

-- The base part has 9000 bytes of `payload`; the patch adds 1000 values of 1000 bytes.
SELECT 'patch', data_uncompressed_bytes >= 1000000 FROM (EXPLAIN ESTIMATE SELECT payload FROM estimate_patch);
SELECT 'patch not applied', data_uncompressed_bytes FROM (EXPLAIN ESTIMATE SELECT payload FROM estimate_patch) SETTINGS apply_patch_parts = 0;
SELECT sum(length(payload)) FROM estimate_patch;

DROP TABLE estimate_patch;
