-- Tags: no-parallel-replicas
-- (the two-stage codes rewrite is disabled under parallel replicas, so the plan check below cannot hold there)
-- A mutation that rewrites a column with a `Quantized` codec writes the codec's streams, like an insert or a merge does:
-- the quantized codes, and the codebook of the `product` method.

SET enable_quantized_codec = 1;
SET mutations_sync = 1;

DROP TABLE IF EXISTS t_product;
DROP TABLE IF EXISTS t_rabitq;
DROP TABLE IF EXISTS t_rabitq_ref;
DROP TABLE IF EXISTS t_materialized;
DROP TABLE IF EXISTS t_materialized_ref;
DROP TABLE IF EXISTS t_dependency;
DROP TABLE IF EXISTS t_dependency_ref;
DROP TABLE IF EXISTS t_block_sizes;
DROP TABLE IF EXISTS t_lwu_compact;
DROP TABLE IF EXISTS t_lwu_wide;
DROP TABLE IF EXISTS t_lwu_ref;
DROP TABLE IF EXISTS t_lwu_v1_merge;
DROP TABLE IF EXISTS t_lwu_v1_join;
DROP TABLE IF EXISTS t_lwu_product;
DROP TABLE IF EXISTS t_lwu_superseded;
DROP TABLE IF EXISTS t_lwu_superseded_v1;
DROP TABLE IF EXISTS t_lwu_superseded_ref;

-- `product` (always a Wide part).
CREATE TABLE t_product (id UInt64, v Array(Float32) CODEC(Quantized('product', 8, 2, 2)))
ENGINE = MergeTree ORDER BY id SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;
INSERT INTO t_product SELECT number, arrayMap(j -> toFloat32(sipHash64(number, j) % 2000 / 1000.0 - 1.0), range(8)) FROM numbers(100);
ALTER TABLE t_product UPDATE v = arrayMap(x -> -x, v) WHERE id % 3 = 0;

SELECT 'product', has(substreams, 'v.quantized'), has(substreams, 'v.product_quantization_codebook')
FROM system.parts_columns WHERE database = currentDatabase() AND table = 't_product' AND active AND column = 'v';
SELECT count(), sum(length(v.quantized)), countIf(length(v.product_quantization_codebook) = 128) FROM t_product;
SELECT countIf(explain ILIKE '%quantized shortlist%') > 0, countIf(explain ILIKE '%productQuantizationDistance%') > 0
FROM (EXPLAIN actions = 1 SELECT id FROM t_product ORDER BY L2Distance(v, [1., 1., 1., 1., 1., 1., 1., 1.]::Array(Float32)) LIMIT 5
      SETTINGS vector_search_use_quantized_codes = 1);
SELECT count() FROM (SELECT id FROM t_product ORDER BY L2Distance(v, [1., 1., 1., 1., 1., 1., 1., 1.]::Array(Float32)) LIMIT 5)
SETTINGS vector_search_use_quantized_codes = 1;

DETACH TABLE t_product;
ATTACH TABLE t_product;
SELECT count(), sum(length(v.quantized)), countIf(length(v.product_quantization_codebook) = 128) FROM t_product;

-- `rabitq` in a Compact part: the codes equal those of an inserted part with the same vectors.
CREATE TABLE t_rabitq (id UInt64, v Array(Float32) CODEC(Quantized('rabitq', 8)))
ENGINE = MergeTree ORDER BY id SETTINGS min_bytes_for_wide_part = '1G', min_rows_for_wide_part = 1000000000;
CREATE TABLE t_rabitq_ref (id UInt64, v Array(Float32) CODEC(Quantized('rabitq', 8)))
ENGINE = MergeTree ORDER BY id;
INSERT INTO t_rabitq SELECT number, arrayMap(j -> toFloat32(sipHash64(number, j) % 2000 / 1000.0 - 1.0), range(8)) FROM numbers(100);
ALTER TABLE t_rabitq UPDATE v = arrayMap(x -> -x, v) WHERE id % 3 = 0;
INSERT INTO t_rabitq_ref SELECT id, v FROM t_rabitq;

SELECT 'rabitq', part_type, has(substreams, 'v.quantized')
FROM system.parts_columns WHERE database = currentDatabase() AND table = 't_rabitq' AND active AND column = 'v';
SELECT (SELECT sum(cityHash64(id, v.quantized)) FROM t_rabitq) = (SELECT sum(cityHash64(id, v.quantized)) FROM t_rabitq_ref);

-- A MATERIALIZED column: MATERIALIZE COLUMN recomputes it (the inserted values differ from its expression).
CREATE TABLE t_materialized
(
    id UInt64,
    w Array(Float32),
    v Array(Float32) MATERIALIZED arrayMap(x -> x * 2, w) CODEC(Quantized('rabitq', 8))
)
ENGINE = MergeTree ORDER BY id SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;
CREATE TABLE t_materialized_ref (id UInt64, v Array(Float32) CODEC(Quantized('rabitq', 8)))
ENGINE = MergeTree ORDER BY id;
SET insert_allow_materialized_columns = 1;
INSERT INTO t_materialized (id, w, v)
SELECT id, w, w AS v FROM (SELECT number AS id, arrayMap(j -> toFloat32(sipHash64(number, j) % 2000 / 1000.0 - 1.0), range(8)) AS w FROM numbers(100));
SET insert_allow_materialized_columns = 0;
SELECT countIf(v != arrayMap(x -> x * 2, w)) FROM t_materialized;

ALTER TABLE t_materialized MATERIALIZE COLUMN v;
INSERT INTO t_materialized_ref SELECT id, v FROM t_materialized;
SELECT 'materialize column', has(substreams, 'v.quantized')
FROM system.parts_columns WHERE database = currentDatabase() AND table = 't_materialized' AND active AND column = 'v';
SELECT count(), sum(length(v.quantized)) FROM t_materialized;
SELECT countIf(v != arrayMap(x -> x * 2, w)) FROM t_materialized;
SELECT (SELECT sum(cityHash64(id, v.quantized)) FROM t_materialized) = (SELECT sum(cityHash64(id, v.quantized)) FROM t_materialized_ref);

-- A MATERIALIZED column recomputed by an update of the column it is computed from.
CREATE TABLE t_dependency
(
    id UInt64,
    w Array(Float32),
    v Array(Float32) MATERIALIZED arrayMap(x -> x * 2, w) CODEC(Quantized('rabitq', 8))
)
ENGINE = MergeTree ORDER BY id SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;
CREATE TABLE t_dependency_ref (id UInt64, v Array(Float32) CODEC(Quantized('rabitq', 8)))
ENGINE = MergeTree ORDER BY id;
INSERT INTO t_dependency (id, w) SELECT number, arrayMap(j -> toFloat32(sipHash64(number, j) % 2000 / 1000.0 - 1.0), range(8)) FROM numbers(100);
ALTER TABLE t_dependency UPDATE w = arrayMap(x -> -x, w) WHERE id % 3 = 0;
INSERT INTO t_dependency_ref SELECT id, v FROM t_dependency;

SELECT 'update dependency', has(substreams, 'v.quantized')
FROM system.parts_columns WHERE database = currentDatabase() AND table = 't_dependency' AND active AND column = 'v';
SELECT countIf(v != arrayMap(x -> x * 2, w)) FROM t_dependency;
SELECT (SELECT sum(cityHash64(id, v.quantized)) FROM t_dependency) = (SELECT sum(cityHash64(id, v.quantized)) FROM t_dependency_ref);

-- The column-level block sizes apply only to the vectors of a mutated column too.
CREATE TABLE t_block_sizes (id UInt64, v Array(Float32) CODEC(Quantized('rabitq', 64)) SETTINGS (min_compress_block_size = 256))
ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0, index_granularity = 64,
    index_granularity_bytes = '10Mi', min_compress_block_size = 65536, max_compress_block_size = 1048576,
    min_columns_to_activate_adaptive_write_buffer = 0, max_memory_ratio_to_activate_adaptive_write_buffer = 0;
INSERT INTO t_block_sizes SELECT number, arrayMap(j -> toFloat32(sipHash64(number, j) % 2000 / 1000.0 - 1.0), range(64)) FROM numbers(1024)
SETTINGS max_insert_threads = 1, min_insert_block_size_rows = 1000000, min_insert_block_size_bytes = 0;
OPTIMIZE TABLE t_block_sizes FINAL;
SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 't_block_sizes' AND active;
ALTER TABLE t_block_sizes UPDATE v = arrayMap(x -> -x, v) WHERE id % 3 = 0;

-- Compressed blocks the data granules start in: vectors, codes, granules.
SELECT uniqExact((`v.mark`).offset_in_compressed_file), uniqExact((`v.quantized.mark`).offset_in_compressed_file), count()
FROM mergeTreeIndex(currentDatabase(), t_block_sizes, with_marks = true) WHERE rows_in_granule > 0;

-- A lightweight UPDATE writes a patch part without the codec's streams: the codes of the updated rows are computed from
-- the new vectors when the patch is applied, in Compact and Wide patch parts, for every method that does not need a codebook.
SET apply_patch_parts = 1;
SET enable_lightweight_update = 1;

CREATE TABLE t_lwu_compact
(
    id UInt64,
    v_rabitq Array(Float32) CODEC(Quantized('rabitq', 8)),
    v_turboquant Array(Float32) CODEC(Quantized('turboquant', 8)),
    v_int8 Array(Float32) CODEC(Quantized('int8', 8)),
    v_prefix_int8 Array(Float32) CODEC(Quantized('prefix', 8, 4, 'int8')),
    v_prefix_bf16 Array(Float32) CODEC(Quantized('prefix', 8, 8, 'bf16'))
)
ENGINE = MergeTree ORDER BY id
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1, patch_parts_version = 'v2',
    min_bytes_for_wide_part = '1G', min_rows_for_wide_part = 1000000000;
CREATE TABLE t_lwu_wide AS t_lwu_compact ENGINE = MergeTree ORDER BY id
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1, patch_parts_version = 'v2',
    min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;
CREATE TABLE t_lwu_ref AS t_lwu_compact ENGINE = MergeTree ORDER BY id;

INSERT INTO t_lwu_compact SELECT id, w, w, w, w, w
FROM (SELECT number AS id, arrayMap(j -> toFloat32(sipHash64(number, j) % 2000 / 1000.0 - 1.0), range(8)) AS w FROM numbers(100));
INSERT INTO t_lwu_wide SELECT * FROM t_lwu_compact;
INSERT INTO t_lwu_ref SELECT id, w, w, w, w, w
FROM (SELECT number AS id, if(number = 50, [1, 1, 1, 1, 1, 1, 1, 1]::Array(Float32), arrayMap(j -> toFloat32(sipHash64(number, j) % 2000 / 1000.0 - 1.0), range(8))) AS w FROM numbers(100));

UPDATE t_lwu_compact SET v_rabitq = [1, 1, 1, 1, 1, 1, 1, 1], v_turboquant = [1, 1, 1, 1, 1, 1, 1, 1], v_int8 = [1, 1, 1, 1, 1, 1, 1, 1],
    v_prefix_int8 = [1, 1, 1, 1, 1, 1, 1, 1], v_prefix_bf16 = [1, 1, 1, 1, 1, 1, 1, 1] WHERE id = 50;
UPDATE t_lwu_wide SET v_rabitq = [1, 1, 1, 1, 1, 1, 1, 1], v_turboquant = [1, 1, 1, 1, 1, 1, 1, 1], v_int8 = [1, 1, 1, 1, 1, 1, 1, 1],
    v_prefix_int8 = [1, 1, 1, 1, 1, 1, 1, 1], v_prefix_bf16 = [1, 1, 1, 1, 1, 1, 1, 1] WHERE id = 50;

SELECT 'lwu', table, part_type FROM system.parts
WHERE database = currentDatabase() AND table IN ('t_lwu_compact', 't_lwu_wide') AND active AND name LIKE 'patch-%' ORDER BY table;

SELECT 'lwu compact',
    (SELECT sum(cityHash64(id, v_rabitq.quantized)) FROM t_lwu_compact) = (SELECT sum(cityHash64(id, v_rabitq.quantized)) FROM t_lwu_ref),
    (SELECT sum(cityHash64(id, v_turboquant.quantized)) FROM t_lwu_compact) = (SELECT sum(cityHash64(id, v_turboquant.quantized)) FROM t_lwu_ref),
    (SELECT sum(cityHash64(id, v_int8.quantized)) FROM t_lwu_compact) = (SELECT sum(cityHash64(id, v_int8.quantized)) FROM t_lwu_ref),
    (SELECT sum(cityHash64(id, v_prefix_int8.quantized)) FROM t_lwu_compact) = (SELECT sum(cityHash64(id, v_prefix_int8.quantized)) FROM t_lwu_ref),
    (SELECT sum(cityHash64(id, v_prefix_bf16.quantized)) FROM t_lwu_compact) = (SELECT sum(cityHash64(id, v_prefix_bf16.quantized)) FROM t_lwu_ref);
SELECT 'lwu wide',
    (SELECT sum(cityHash64(id, v_rabitq.quantized)) FROM t_lwu_wide) = (SELECT sum(cityHash64(id, v_rabitq.quantized)) FROM t_lwu_ref),
    (SELECT sum(cityHash64(id, v_turboquant.quantized)) FROM t_lwu_wide) = (SELECT sum(cityHash64(id, v_turboquant.quantized)) FROM t_lwu_ref),
    (SELECT sum(cityHash64(id, v_int8.quantized)) FROM t_lwu_wide) = (SELECT sum(cityHash64(id, v_int8.quantized)) FROM t_lwu_ref),
    (SELECT sum(cityHash64(id, v_prefix_int8.quantized)) FROM t_lwu_wide) = (SELECT sum(cityHash64(id, v_prefix_int8.quantized)) FROM t_lwu_ref),
    (SELECT sum(cityHash64(id, v_prefix_bf16.quantized)) FROM t_lwu_wide) = (SELECT sum(cityHash64(id, v_prefix_bf16.quantized)) FROM t_lwu_ref);
-- The vectors are read by the PREWHERE step and the codes by the next one.
SELECT 'lwu prewhere',
    (SELECT sum(cityHash64(id, v_rabitq, v_rabitq.quantized)) FROM t_lwu_compact PREWHERE v_rabitq[1] > -100)
    = (SELECT sum(cityHash64(id, v_rabitq, v_rabitq.quantized)) FROM t_lwu_ref);

SELECT countIf(explain ILIKE '%quantized shortlist%') > 0
FROM (EXPLAIN actions = 1 SELECT id FROM t_lwu_compact ORDER BY cosineDistance(v_rabitq, [1, 1, 1, 1, 1, 1, 1, 1]::Array(Float32)) LIMIT 1
      SETTINGS vector_search_use_quantized_codes = 1, vector_search_index_fetch_multiplier = 5);
SELECT 'lwu compact', id FROM t_lwu_compact ORDER BY cosineDistance(v_rabitq, [1, 1, 1, 1, 1, 1, 1, 1]::Array(Float32)) LIMIT 1
SETTINGS vector_search_use_quantized_codes = 1, vector_search_index_fetch_multiplier = 5;
SELECT 'lwu wide', id FROM t_lwu_wide ORDER BY cosineDistance(v_rabitq, [1, 1, 1, 1, 1, 1, 1, 1]::Array(Float32)) LIMIT 1
SETTINGS vector_search_use_quantized_codes = 1, vector_search_index_fetch_multiplier = 5;

-- The legacy patch format, applied in the Merge mode and, once the patched parts are merged, in the Join mode.
CREATE TABLE t_lwu_v1_merge (id UInt64, v Array(Float32) CODEC(Quantized('rabitq', 8)))
ENGINE = MergeTree ORDER BY id
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1, patch_parts_version = 'v1';
CREATE TABLE t_lwu_v1_join AS t_lwu_v1_merge ENGINE = MergeTree ORDER BY id
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1, patch_parts_version = 'v1', apply_patches_on_merge = 0;

INSERT INTO t_lwu_v1_merge SELECT number, arrayMap(j -> toFloat32(sipHash64(number, j) % 2000 / 1000.0 - 1.0), range(8)) FROM numbers(100);
INSERT INTO t_lwu_v1_join SELECT * FROM t_lwu_v1_merge WHERE id < 50;
INSERT INTO t_lwu_v1_join SELECT * FROM t_lwu_v1_merge WHERE id >= 50;
UPDATE t_lwu_v1_merge SET v = [1, 1, 1, 1, 1, 1, 1, 1] WHERE id = 50;
UPDATE t_lwu_v1_join SET v = [1, 1, 1, 1, 1, 1, 1, 1] WHERE id = 50;
OPTIMIZE TABLE t_lwu_v1_join FINAL;

SELECT 'lwu v1', table, countIf(name LIKE 'patch-%'), countIf(name NOT LIKE 'patch-%') FROM system.parts
WHERE database = currentDatabase() AND table IN ('t_lwu_v1_join', 't_lwu_v1_merge') AND active GROUP BY table ORDER BY table;
SELECT 'lwu v1 join', (SELECT sum(cityHash64(id, v.quantized)) FROM t_lwu_v1_join) = (SELECT sum(cityHash64(id, v_rabitq.quantized)) FROM t_lwu_ref);
SELECT 'lwu v1 merge', (SELECT sum(cityHash64(id, v.quantized)) FROM t_lwu_v1_merge) = (SELECT sum(cityHash64(id, v_rabitq.quantized)) FROM t_lwu_ref);
SELECT 'lwu v1 join', id FROM t_lwu_v1_join ORDER BY cosineDistance(v, [1, 1, 1, 1, 1, 1, 1, 1]::Array(Float32)) LIMIT 1
SETTINGS vector_search_use_quantized_codes = 1, vector_search_index_fetch_multiplier = 5;
SELECT 'lwu v1 merge', id FROM t_lwu_v1_merge ORDER BY cosineDistance(v, [1, 1, 1, 1, 1, 1, 1, 1]::Array(Float32)) LIMIT 1
SETTINGS vector_search_use_quantized_codes = 1, vector_search_index_fetch_multiplier = 5;

-- `product` (patch parts are Wide too): its codes need the codebook of the part, so they cannot be computed from the patch.
CREATE TABLE t_lwu_product (id UInt64, v Array(Float32) CODEC(Quantized('product', 8, 2, 2)))
ENGINE = MergeTree ORDER BY id
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1, patch_parts_version = 'v2',
    min_bytes_for_wide_part = '1G', min_rows_for_wide_part = 1000000000;
INSERT INTO t_lwu_product SELECT number, arrayMap(j -> toFloat32(sipHash64(number, j) % 2000 / 1000.0 - 1.0), range(8)) FROM numbers(100);
UPDATE t_lwu_product SET v = arrayMap(x -> -x, v) WHERE id % 3 = 0;

SELECT 'lwu product', part_type FROM system.parts
WHERE database = currentDatabase() AND table = 't_lwu_product' AND active AND name LIKE 'patch-%';
SELECT count(), sum(length(v.quantized)), countIf(length(v.product_quantization_codebook) = 128) FROM t_lwu_product;
SELECT count() FROM (SELECT id FROM t_lwu_product ORDER BY L2Distance(v, [1., 1., 1., 1., 1., 1., 1., 1.]::Array(Float32)) LIMIT 5)
SETTINGS vector_search_use_quantized_codes = 1;

-- A vector of the wrong length written by an UPDATE and replaced by a newer UPDATE before the patches are applied: the codes
-- are computed from the newest vector only, also when the two patches update different sets of the read columns.
CREATE TABLE t_lwu_superseded (id UInt64, v Array(Float32) CODEC(Quantized('rabitq', 8)), w UInt64)
ENGINE = MergeTree ORDER BY id
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1, patch_parts_version = 'v2',
    min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;
CREATE TABLE t_lwu_superseded_v1 AS t_lwu_superseded ENGINE = MergeTree ORDER BY id
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1, patch_parts_version = 'v1';
CREATE TABLE t_lwu_superseded_ref AS t_lwu_superseded ENGINE = MergeTree ORDER BY id;

INSERT INTO t_lwu_superseded SELECT number, arrayMap(j -> toFloat32(sipHash64(number, j) % 2000 / 1000.0 - 1.0), range(8)), 0 FROM numbers(100);
INSERT INTO t_lwu_superseded_v1 SELECT * FROM t_lwu_superseded;
INSERT INTO t_lwu_superseded_ref SELECT id, if(id = 50, [8, 7, 6, 5, 4, 3, 2, 1]::Array(Float32), v), if(id = 50, 1, 0) FROM t_lwu_superseded;

SYSTEM STOP MERGES t_lwu_superseded;
SYSTEM STOP MERGES t_lwu_superseded_v1;
UPDATE t_lwu_superseded SET v = [1] WHERE id = 50;
UPDATE t_lwu_superseded SET v = [8, 7, 6, 5, 4, 3, 2, 1], w = 1 WHERE id = 50;
UPDATE t_lwu_superseded_v1 SET v = [1] WHERE id = 50;
UPDATE t_lwu_superseded_v1 SET v = [8, 7, 6, 5, 4, 3, 2, 1], w = 1 WHERE id = 50;

SELECT 'lwu superseded', table, count() FROM system.parts
WHERE database = currentDatabase() AND table IN ('t_lwu_superseded', 't_lwu_superseded_v1') AND active AND name LIKE 'patch-%'
GROUP BY table ORDER BY table;
SELECT 'lwu superseded',
    (SELECT sum(cityHash64(id, v.quantized)) FROM t_lwu_superseded) = (SELECT sum(cityHash64(id, v.quantized)) FROM t_lwu_superseded_ref),
    (SELECT sum(cityHash64(id, v.quantized, w)) FROM t_lwu_superseded) = (SELECT sum(cityHash64(id, v.quantized, w)) FROM t_lwu_superseded_ref),
    (SELECT sum(cityHash64(id, v.quantized)) FROM t_lwu_superseded_v1) = (SELECT sum(cityHash64(id, v.quantized)) FROM t_lwu_superseded_ref),
    (SELECT sum(cityHash64(id, v.quantized, w)) FROM t_lwu_superseded_v1) = (SELECT sum(cityHash64(id, v.quantized, w)) FROM t_lwu_superseded_ref);

DROP TABLE t_product;
DROP TABLE t_rabitq;
DROP TABLE t_rabitq_ref;
DROP TABLE t_materialized;
DROP TABLE t_materialized_ref;
DROP TABLE t_dependency;
DROP TABLE t_dependency_ref;
DROP TABLE t_block_sizes;
DROP TABLE t_lwu_compact;
DROP TABLE t_lwu_wide;
DROP TABLE t_lwu_ref;
DROP TABLE t_lwu_v1_merge;
DROP TABLE t_lwu_v1_join;
DROP TABLE t_lwu_product;
DROP TABLE t_lwu_superseded;
DROP TABLE t_lwu_superseded_v1;
DROP TABLE t_lwu_superseded_ref;
