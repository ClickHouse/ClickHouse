-- A lightweight UPDATE writes a patch part without the streams of the `Quantized` codec, so the companion codes
-- subcolumn `v.quantized` is recomputed from the patched vectors while the patch is applied, for the updated rows
-- only (docs/en/sql-reference/statements/update.md; the `Quantized` codec block in src/Parsers/ParserCreateQuery.cpp).
-- With one row per block only one block holds the updated row; every other block must keep the codes it read from
-- the part, so the codes of the whole table equal those of a table that was inserted with the final vectors.

SET enable_quantized_codec = 1;
SET enable_lightweight_update = 1;
SET apply_patch_parts = 1;
SET mutations_sync = 1;
SET enable_parallel_replicas = 0;
SET optimize_trivial_count_query = 0;
SET use_query_condition_cache = 0;
SET max_block_size = 1;

DROP TABLE IF EXISTS t_codes_blocks;
DROP TABLE IF EXISTS t_codes_blocks_ref;

CREATE TABLE t_codes_blocks (id UInt64, v Array(Float32) CODEC(Quantized('int8', 8)))
ENGINE = MergeTree ORDER BY id
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1, patch_parts_version = 'v1',
    min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;
CREATE TABLE t_codes_blocks_ref (id UInt64, v Array(Float32) CODEC(Quantized('int8', 8)))
ENGINE = MergeTree ORDER BY id;

INSERT INTO t_codes_blocks SELECT number, arrayMap(j -> toFloat32(number + j), range(8)) FROM numbers(8);
INSERT INTO t_codes_blocks_ref
SELECT number, if(number = 6, [1, 1, 1, 1, 1, 1, 1, 1]::Array(Float32), arrayMap(j -> toFloat32(number + j), range(8)))
FROM numbers(8);

-- The patch part must survive the read, so it is not merged into the source part first.
SYSTEM STOP MERGES t_codes_blocks;
UPDATE t_codes_blocks SET v = [1, 1, 1, 1, 1, 1, 1, 1] WHERE id = 6;

-- Every row has codes of the declared width (8 codes + a 4-byte norm for the `int8` method).
SELECT count(), countIf(length(v.quantized) = 12) FROM t_codes_blocks;
-- The updated row gets the codes of its new vector, the unchanged blocks keep the codes of the part.
SELECT (SELECT sum(cityHash64(id, v.quantized)) FROM t_codes_blocks)
     = (SELECT sum(cityHash64(id, v.quantized)) FROM t_codes_blocks_ref);
SELECT countIf(v != [1, 1, 1, 1, 1, 1, 1, 1]) FROM t_codes_blocks WHERE id = 6;

DROP TABLE t_codes_blocks;
DROP TABLE t_codes_blocks_ref;
