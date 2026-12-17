-- The working memory of the `MinLZ` codec is pooled: a block is compressed and decompressed in the memory that
-- the blocks before it left, whatever their level and size were. Here the blocks of one part alternate between
-- all the levels (the columns of a wide part are written in turns), small and large blocks follow each other,
-- and several threads write and read at the same time. Everything reads back as it was written.

SET enable_minlz_codec = 1;

DROP TABLE IF EXISTS t_minlz_reuse_src;
DROP TABLE IF EXISTS t_minlz_reuse_large;
DROP TABLE IF EXISTS t_minlz_reuse_small;

-- Four parts, so that several threads read it.
CREATE TABLE t_minlz_reuse_src (id UInt64, a String, b String, c String, d String, e String, f String, g Array(UInt32))
ENGINE = MergeTree ORDER BY id PARTITION BY id % 4;

INSERT INTO t_minlz_reuse_src
    WITH concat('key', toString(number % 997), ' ', repeat('ab', number % 23), ' ', hex(cityHash64(number % 4099)), ' ', toString(number)) AS s
    SELECT number, s, concat(s, s), substring(s, 1, 20), reverse(s), upper(s), toString(number * 7), range(number % 13)
    FROM numbers(20000);

CREATE TABLE t_minlz_reuse_large
(
    id UInt64 CODEC(MinLZ(4)),
    a String CODEC(MinLZ(6)),
    b String CODEC(MinLZ(-1)),
    c String CODEC(MinLZ(7)),
    d String CODEC(MinLZ(2)),
    e String CODEC(MinLZ(5)),
    f String CODEC(MinLZ(1)),
    g Array(UInt32) CODEC(MinLZ(6))
)
ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, min_compress_block_size = 65536, max_compress_block_size = 1048576;

CREATE TABLE t_minlz_reuse_small AS t_minlz_reuse_large
ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, min_compress_block_size = 512, max_compress_block_size = 4096;

-- Large blocks, then small ones, then a few rows, and so on.
INSERT INTO t_minlz_reuse_large SELECT * FROM t_minlz_reuse_src WHERE id % 3 = 0;
INSERT INTO t_minlz_reuse_small SELECT * FROM t_minlz_reuse_src WHERE id % 3 = 0;
INSERT INTO t_minlz_reuse_large SELECT * FROM t_minlz_reuse_src WHERE id % 3 = 1 AND id < 100;
INSERT INTO t_minlz_reuse_small SELECT * FROM t_minlz_reuse_src WHERE id % 3 = 1 AND id < 100;
INSERT INTO t_minlz_reuse_large SELECT * FROM t_minlz_reuse_src WHERE id % 3 = 1 AND id >= 100;
INSERT INTO t_minlz_reuse_small SELECT * FROM t_minlz_reuse_src WHERE id % 3 = 1 AND id >= 100;

-- Several threads compress at the same time.
INSERT INTO t_minlz_reuse_large SELECT * FROM t_minlz_reuse_src WHERE id % 3 = 2 SETTINGS max_threads = 4, max_insert_threads = 4;
INSERT INTO t_minlz_reuse_small SELECT * FROM t_minlz_reuse_src WHERE id % 3 = 2 SETTINGS max_threads = 4, max_insert_threads = 4;

SELECT 'large', count(), sum(cityHash64(*)) = (SELECT sum(cityHash64(*)) FROM t_minlz_reuse_src)
FROM t_minlz_reuse_large SETTINGS max_threads = 4;
SELECT 'small', count(), sum(cityHash64(*)) = (SELECT sum(cityHash64(*)) FROM t_minlz_reuse_src)
FROM t_minlz_reuse_small SETTINGS max_threads = 4;

-- A merge decompresses and compresses in turns.
OPTIMIZE TABLE t_minlz_reuse_large FINAL;
OPTIMIZE TABLE t_minlz_reuse_small FINAL;

SELECT 'large merged', count(), sum(cityHash64(*)) = (SELECT sum(cityHash64(*)) FROM t_minlz_reuse_src)
FROM t_minlz_reuse_large SETTINGS max_threads = 4;
SELECT 'small merged', count(), sum(cityHash64(*)) = (SELECT sum(cityHash64(*)) FROM t_minlz_reuse_src)
FROM t_minlz_reuse_small SETTINGS max_threads = 4;

DROP TABLE t_minlz_reuse_src;
DROP TABLE t_minlz_reuse_large;
DROP TABLE t_minlz_reuse_small;
