-- Tags: no-replicated-database
-- Tag no-replicated-database: a Replicated database rejects a DELETE and a RENAME COLUMN in one ALTER.

-- The `product` method of the `Quantized(...)` codec trains one codebook per part. On a table sorted by a column that
-- groups similar vectors (here a cluster id `c`), the first granule of a part holds one cluster only. An INSERT trains
-- on rows spread over the whole inserted block. A merge reuses the codebook of its largest source part if that part has
-- at least 16384 rows (the training sample) and at least half of the merged rows, otherwise it trains on granules spread
-- over all source parts. A mutation reuses the codebook of its source part.

SET enable_quantized_codec = 1;
SET mutations_sync = 2;
-- One part per INSERT.
SET max_insert_threads = 1, min_insert_block_size_rows = 1000000, min_insert_block_size_bytes = 0, max_insert_block_size = 1000000, max_block_size = 1000000;

-- The coordinates of a vector of cluster 0 are in [-101, -100), of cluster 1 in [0, 1), of cluster 2 in [100, 101).
-- A codebook covers a cluster if a centroid of its first subspace (16 bytes each, 16 centroids) starts in that range.

DROP TABLE IF EXISTS pq_insert;
CREATE TABLE pq_insert (c UInt8, id UInt32, vec Array(Float32) CODEC(Quantized('product', 16, 4, 4)))
ENGINE = MergeTree ORDER BY (c, id) SETTINGS index_granularity = 256, index_granularity_bytes = 0, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

-- One part of 1024 rows of cluster 1 and 1024 rows of cluster 2; its first granule holds only cluster 1.
INSERT INTO pq_insert
SELECT c, id, arrayMap(j -> toFloat32([-101., 0., 100.][c + 1] + (sipHash64(id, j) % 1000) / 1000.), range(16))
FROM (SELECT 1 + intDiv(number, 1024) AS c, number AS id FROM numbers(2048));

WITH (SELECT any(vec.product_quantization_codebook) FROM pq_insert) AS cb
SELECT 'insert',
    arrayExists(k -> abs(reinterpretAsFloat32(substring(cb, k * 16 + 1, 4))) < 50, range(16)),
    arrayExists(k -> reinterpretAsFloat32(substring(cb, k * 16 + 1, 4)) > 50, range(16));

-- A part of 34000 rows, more than the training sample (16384) but less than the maximum number of training vectors
-- (100000): the INSERT trains on a strided sample, and a merge with a smaller part reuses its codebook. Each cluster has
-- more rows than the sample, so the first 16384 rows in either sorting direction hold one cluster only.
DROP TABLE IF EXISTS pq_inherit;
CREATE TABLE pq_inherit (c UInt8, id UInt32, vec Array(Float32) CODEC(Quantized('product', 16, 4, 4)))
ENGINE = MergeTree ORDER BY (c, id)
SETTINGS index_granularity = 256, index_granularity_bytes = 0, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0,
    enable_vertical_merge_algorithm = 1, vertical_merge_algorithm_min_rows_to_activate = 1, vertical_merge_algorithm_min_columns_to_activate = 1;

INSERT INTO pq_inherit
SELECT c, id, arrayMap(j -> toFloat32([-101., 0., 100.][c + 1] + (sipHash64(id, j) % 1000) / 1000.), range(16))
FROM (SELECT 1 + intDiv(number, 17000) AS c, number AS id FROM numbers(34000));

WITH (SELECT any(vec.product_quantization_codebook) FROM pq_inherit) AS cb
SELECT 'insert_strided',
    arrayExists(k -> abs(reinterpretAsFloat32(substring(cb, k * 16 + 1, 4))) < 50, range(16)),
    arrayExists(k -> reinterpretAsFloat32(substring(cb, k * 16 + 1, 4)) > 50, range(16));

DROP TABLE IF EXISTS pq_inherit_codebook;
CREATE TABLE pq_inherit_codebook ENGINE = Memory AS SELECT hex(any(vec.product_quantization_codebook)) AS cb FROM pq_inherit;

-- 256 rows of cluster 0 and 256 rows of a cluster 3 in [200, 201): the merged part starts with one of them in either
-- sorting direction.
INSERT INTO pq_inherit
SELECT c, id, arrayMap(j -> toFloat32([-101., 0., 100., 200.][c + 1] + (sipHash64(id, j) % 1000) / 1000.), range(16))
FROM (SELECT 3 * intDiv(number, 256) AS c, 1000000 + number AS id FROM numbers(512));

OPTIMIZE TABLE pq_inherit FINAL;

SELECT 'merge_inherit', count(), uniqExact(_part), hex(any(vec.product_quantization_codebook)) = (SELECT cb FROM pq_inherit_codebook)
FROM pq_inherit;

-- A part of 10000 rows, fewer than the training sample: a merge with a smaller part trains a new codebook.
DROP TABLE IF EXISTS pq_below_sample;
CREATE TABLE pq_below_sample (c UInt8, id UInt32, vec Array(Float32) CODEC(Quantized('product', 16, 4, 4)))
ENGINE = MergeTree ORDER BY (c, id) SETTINGS index_granularity = 256, index_granularity_bytes = 0, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

INSERT INTO pq_below_sample
SELECT c, id, arrayMap(j -> toFloat32([-101., 0., 100.][c + 1] + (sipHash64(id, j) % 1000) / 1000.), range(16))
FROM (SELECT 1 + intDiv(number, 5000) AS c, number AS id FROM numbers(10000));

DROP TABLE IF EXISTS pq_below_sample_codebook;
CREATE TABLE pq_below_sample_codebook ENGINE = Memory AS SELECT hex(any(vec.product_quantization_codebook)) AS cb FROM pq_below_sample;

INSERT INTO pq_below_sample
SELECT c, id, arrayMap(j -> toFloat32([-101., 0., 100., 200.][c + 1] + (sipHash64(id, j) % 1000) / 1000.), range(16))
FROM (SELECT 3 * intDiv(number, 256) AS c, 1000000 + number AS id FROM numbers(512));

OPTIMIZE TABLE pq_below_sample FINAL;

SELECT 'merge_below_sample', count(), uniqExact(_part), hex(any(vec.product_quantization_codebook)) = (SELECT cb FROM pq_below_sample_codebook)
FROM pq_below_sample;

-- Two parts of 12000 rows, fewer than the training sample, merged horizontally in blocks of 8192 rows: the codebook is
-- trained on both, not on the first block of the merged part (cluster 1 only).
DROP TABLE IF EXISTS pq_merge_horizontal;
CREATE TABLE pq_merge_horizontal (c UInt8, id UInt32, vec Array(Float32) CODEC(Quantized('product', 16, 4, 4)))
ENGINE = MergeTree ORDER BY (c, id)
SETTINGS index_granularity = 256, index_granularity_bytes = 0, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, enable_vertical_merge_algorithm = 0,
    merge_max_block_size = 8192;

INSERT INTO pq_merge_horizontal
SELECT c, id, arrayMap(j -> toFloat32([-101., 0., 100.][c + 1] + (sipHash64(id, j) % 1000) / 1000.), range(16))
FROM (SELECT 2 AS c, number AS id FROM numbers(12000));
INSERT INTO pq_merge_horizontal
SELECT c, id, arrayMap(j -> toFloat32([-101., 0., 100.][c + 1] + (sipHash64(id, j) % 1000) / 1000.), range(16))
FROM (SELECT 1 AS c, 100000 + number AS id FROM numbers(12000));

OPTIMIZE TABLE pq_merge_horizontal FINAL;

WITH (SELECT any(vec.product_quantization_codebook) FROM pq_merge_horizontal) AS cb
SELECT 'merge_sample_horizontal',
    (SELECT uniqExact(_part) FROM pq_merge_horizontal),
    arrayExists(k -> abs(reinterpretAsFloat32(substring(cb, k * 16 + 1, 4))) < 50, range(16)),
    arrayExists(k -> reinterpretAsFloat32(substring(cb, k * 16 + 1, 4)) > 50, range(16));

-- Three parts of 40000 rows, one cluster each, merged vertically: each has more rows than the training sample but less
-- than half of the merged rows, so the codebook is trained on granules spread over all of them. Only OPTIMIZE merges
-- them: a merge of two would leave a part with two thirds of the rows.
DROP TABLE IF EXISTS pq_merge_vertical;
CREATE TABLE pq_merge_vertical (c UInt8, id UInt32, vec Array(Float32) CODEC(Quantized('product', 16, 4, 4)))
ENGINE = MergeTree ORDER BY (c, id)
SETTINGS index_granularity = 256, index_granularity_bytes = 0, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0,
    enable_vertical_merge_algorithm = 1, vertical_merge_algorithm_min_rows_to_activate = 1, vertical_merge_algorithm_min_columns_to_activate = 1,
    max_bytes_to_merge_at_max_space_in_pool = 1;

INSERT INTO pq_merge_vertical
SELECT c, id, arrayMap(j -> toFloat32([-101., 0., 100.][c + 1] + (sipHash64(id, j) % 1000) / 1000.), range(16))
FROM (SELECT 0 AS c, number AS id FROM numbers(40000));
INSERT INTO pq_merge_vertical
SELECT c, id, arrayMap(j -> toFloat32([-101., 0., 100.][c + 1] + (sipHash64(id, j) % 1000) / 1000.), range(16))
FROM (SELECT 1 AS c, 100000 + number AS id FROM numbers(40000));
INSERT INTO pq_merge_vertical
SELECT c, id, arrayMap(j -> toFloat32([-101., 0., 100.][c + 1] + (sipHash64(id, j) % 1000) / 1000.), range(16))
FROM (SELECT 2 AS c, 200000 + number AS id FROM numbers(40000));

OPTIMIZE TABLE pq_merge_vertical FINAL;

WITH (SELECT any(vec.product_quantization_codebook) FROM pq_merge_vertical) AS cb
SELECT 'merge_sample_vertical',
    (SELECT uniqExact(_part) FROM pq_merge_vertical),
    arrayExists(k -> reinterpretAsFloat32(substring(cb, k * 16 + 1, 4)) < -50, range(16)),
    arrayExists(k -> abs(reinterpretAsFloat32(substring(cb, k * 16 + 1, 4))) < 50, range(16)),
    arrayExists(k -> reinterpretAsFloat32(substring(cb, k * 16 + 1, 4)) > 50, range(16));

-- Four parts of 50000 rows, each with two clusters in two granules: the merge trains on granules spread over all of
-- them, at different offsets in each part, not on the first granule of each.
DROP TABLE IF EXISTS pq_merge_equal_parts;
CREATE TABLE pq_merge_equal_parts (c UInt8, id UInt32, vec Array(Float32) CODEC(Quantized('product', 16, 4, 4)))
ENGINE = MergeTree ORDER BY (c, id)
SETTINGS index_granularity = 25000, index_granularity_bytes = 0, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0,
    max_bytes_to_merge_at_max_space_in_pool = 1;

INSERT INTO pq_merge_equal_parts
SELECT c, id, arrayMap(j -> toFloat32([-101., 0., 100.][c + 1] + (sipHash64(id, j) % 1000) / 1000.), range(16))
FROM (SELECT 1 + intDiv(number % 50000, 25000) AS c, number AS id FROM numbers(50000));
INSERT INTO pq_merge_equal_parts
SELECT c, id, arrayMap(j -> toFloat32([-101., 0., 100.][c + 1] + (sipHash64(id, j) % 1000) / 1000.), range(16))
FROM (SELECT 1 + intDiv(number % 50000, 25000) AS c, 100000 + number AS id FROM numbers(50000));
INSERT INTO pq_merge_equal_parts
SELECT c, id, arrayMap(j -> toFloat32([-101., 0., 100.][c + 1] + (sipHash64(id, j) % 1000) / 1000.), range(16))
FROM (SELECT 1 + intDiv(number % 50000, 25000) AS c, 200000 + number AS id FROM numbers(50000));
INSERT INTO pq_merge_equal_parts
SELECT c, id, arrayMap(j -> toFloat32([-101., 0., 100.][c + 1] + (sipHash64(id, j) % 1000) / 1000.), range(16))
FROM (SELECT 1 + intDiv(number % 50000, 25000) AS c, 300000 + number AS id FROM numbers(50000));

OPTIMIZE TABLE pq_merge_equal_parts FINAL;

WITH (SELECT any(vec.product_quantization_codebook) FROM pq_merge_equal_parts) AS cb
SELECT 'merge_sample_equal_parts',
    (SELECT uniqExact(_part) FROM pq_merge_equal_parts),
    arrayExists(k -> abs(reinterpretAsFloat32(substring(cb, k * 16 + 1, 4))) < 50, range(16)),
    arrayExists(k -> reinterpretAsFloat32(substring(cb, k * 16 + 1, 4)) > 50, range(16));

SYSTEM FLUSH LOGS part_log;
SELECT 'merge_algorithm', table, argMax(merge_algorithm, event_time_microseconds) FROM system.part_log
WHERE database = currentDatabase() AND table IN ('pq_inherit', 'pq_merge_horizontal', 'pq_merge_vertical') AND event_type = 'MergeParts'
GROUP BY table ORDER BY table;

-- A mutation that rewrites the vectors (some columns of the part) keeps the codebook of its source part.
DROP TABLE IF EXISTS pq_mutate;
CREATE TABLE pq_mutate (c UInt8, id UInt32, vec Array(Float32) CODEC(Quantized('product', 16, 4, 4)))
ENGINE = MergeTree ORDER BY (c, id) SETTINGS index_granularity = 256, index_granularity_bytes = 0, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

INSERT INTO pq_mutate
SELECT c, id, arrayMap(j -> toFloat32([-101., 0., 100.][c + 1] + (sipHash64(id, j) % 1000) / 1000.), range(16))
FROM (SELECT 1 + intDiv(number, 1024) AS c, number AS id FROM numbers(2048));

DROP TABLE IF EXISTS pq_mutate_codebook;
CREATE TABLE pq_mutate_codebook ENGINE = Memory AS SELECT hex(any(vec.product_quantization_codebook)) AS cb FROM pq_mutate;

ALTER TABLE pq_mutate UPDATE vec = arrayMap(x -> x + 0.5, vec) WHERE id % 2 = 0;

WITH (SELECT any(vec.product_quantization_codebook) FROM pq_mutate) AS cb
SELECT 'mutate',
    hex(cb) = (SELECT cb FROM pq_mutate_codebook),
    arrayExists(k -> abs(reinterpretAsFloat32(substring(cb, k * 16 + 1, 4))) < 50, range(16)),
    arrayExists(k -> reinterpretAsFloat32(substring(cb, k * 16 + 1, 4)) > 50, range(16));

-- A mutation that rewrites all columns of the part and renames the vectors keeps the codebook too.
DROP TABLE IF EXISTS pq_mutate_rename;
CREATE TABLE pq_mutate_rename (c UInt8, id UInt32, vec Array(Float32) CODEC(Quantized('product', 16, 4, 4)))
ENGINE = MergeTree ORDER BY (c, id) SETTINGS index_granularity = 256, index_granularity_bytes = 0, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

INSERT INTO pq_mutate_rename
SELECT c, id, arrayMap(j -> toFloat32([-101., 0., 100.][c + 1] + (sipHash64(id, j) % 1000) / 1000.), range(16))
FROM (SELECT 1 + intDiv(number, 1024) AS c, number AS id FROM numbers(2048));

DROP TABLE IF EXISTS pq_mutate_rename_codebook;
CREATE TABLE pq_mutate_rename_codebook ENGINE = Memory AS SELECT hex(any(vec.product_quantization_codebook)) AS cb FROM pq_mutate_rename;

ALTER TABLE pq_mutate_rename DELETE WHERE id % 7 = 0, RENAME COLUMN vec TO vec2;

SELECT 'mutate_rename', count(), hex(any(vec2.product_quantization_codebook)) = (SELECT cb FROM pq_mutate_rename_codebook)
FROM pq_mutate_rename;

-- After CLEAR COLUMN the part has no vectors: a mutation gets no codebook and evaluates no default for training, the
-- UPDATE trains on what it writes. Neither default below can be trained on: one is not a vector of the codec's
-- dimensions, the other throws for the row.
DROP TABLE IF EXISTS pq_update_cleared;
CREATE TABLE pq_update_cleared (id UInt32, vec Array(Float32) DEFAULT [] CODEC(Quantized('product', 4, 2, 1)))
ENGINE = MergeTree ORDER BY id SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

INSERT INTO pq_update_cleared VALUES (1, [1, 1, 1, 1]);
ALTER TABLE pq_update_cleared CLEAR COLUMN vec;
ALTER TABLE pq_update_cleared UPDATE vec = [2., 2., 2., 2.] WHERE 1;

SELECT 'mutate_update_cleared', id, vec FROM pq_update_cleared;

DROP TABLE IF EXISTS pq_update_cleared_throwing_default;
CREATE TABLE pq_update_cleared_throwing_default
(
    id UInt32,
    vec Array(Float32) DEFAULT arrayWithConstant(4, toFloat32(intDiv(100, id))) CODEC(Quantized('product', 4, 2, 1))
)
ENGINE = MergeTree ORDER BY id SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

INSERT INTO pq_update_cleared_throwing_default VALUES (0, [1, 1, 1, 1]);
ALTER TABLE pq_update_cleared_throwing_default CLEAR COLUMN vec;
ALTER TABLE pq_update_cleared_throwing_default UPDATE vec = [2., 2., 2., 2.] WHERE 1;

SELECT 'mutate_update_cleared_throwing_default', id, vec FROM pq_update_cleared_throwing_default;

-- A merge skips a source part without the column: with a cleared part it keeps the codebook of the only part that has
-- vectors, and evaluates no default for training. The cleared part holds clusters 0 and 2, so the merged part starts with
-- its default rows in either sorting direction.
DROP TABLE IF EXISTS pq_merge_default;
CREATE TABLE pq_merge_default
(
    c UInt8,
    id UInt32,
    vec Array(Float32) DEFAULT arrayMap(j -> toFloat32([-101., 0., 100.][c + 1] + (sipHash64(id, j) % 1000) / 1000.), range(16))
        CODEC(Quantized('product', 16, 4, 4))
)
ENGINE = MergeTree ORDER BY (c, id)
SETTINGS index_granularity = 256, index_granularity_bytes = 0, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

INSERT INTO pq_merge_default (c, id) SELECT 2 * intDiv(number, 20000), number FROM numbers(40000);
ALTER TABLE pq_merge_default CLEAR COLUMN vec;
SYSTEM STOP MERGES pq_merge_default;
INSERT INTO pq_merge_default (c, id) SELECT 1, 100000 + number FROM numbers(20000);

-- Read the codebook only from the part with vectors, so that no subcolumn is read from the cleared part.
DROP TABLE IF EXISTS pq_merge_default_codebook;
CREATE TABLE pq_merge_default_codebook ENGINE = Memory AS
SELECT hex(any(vec.product_quantization_codebook)) AS cb FROM pq_merge_default
WHERE _part = (SELECT name FROM system.parts WHERE database = currentDatabase() AND table = 'pq_merge_default' AND active AND rows = 20000);

SYSTEM START MERGES pq_merge_default;
OPTIMIZE TABLE pq_merge_default FINAL;

SELECT 'merge_default', count(), uniqExact(_part), hex(any(vec.product_quantization_codebook)) = (SELECT cb FROM pq_merge_default_codebook)
FROM pq_merge_default;

DROP TABLE pq_insert;
DROP TABLE pq_inherit;
DROP TABLE pq_inherit_codebook;
DROP TABLE pq_below_sample;
DROP TABLE pq_below_sample_codebook;
DROP TABLE pq_merge_horizontal;
DROP TABLE pq_merge_vertical;
DROP TABLE pq_merge_equal_parts;
DROP TABLE pq_mutate;
DROP TABLE pq_mutate_codebook;
DROP TABLE pq_mutate_rename;
DROP TABLE pq_mutate_rename_codebook;
DROP TABLE pq_update_cleared;
DROP TABLE pq_update_cleared_throwing_default;
DROP TABLE pq_merge_default;
DROP TABLE pq_merge_default_codebook;
