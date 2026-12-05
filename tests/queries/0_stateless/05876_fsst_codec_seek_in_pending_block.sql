-- The reads of a column compressed by `FSST` start in the middle of a compressed block (by a mark), and the block is
-- filtered without decoding until the string filter disables itself (most values match), after which the rest of
-- the block is decoded and read as usual. The data skipped by the seek must not be subtracted from the counter
-- of the read bytes. Several ranges in one block also seek forward within a block that is not decoded.

SET enable_fsst_codec = 1;
SET use_columns_cache = 0;
SET use_uncompressed_cache = 0;
SET apply_string_filters_during_scan = 1;
SET max_threads = 1;

DROP TABLE IF EXISTS t_fsst_seek_plain;
DROP TABLE IF EXISTS t_fsst_seek;

CREATE TABLE t_fsst_seek_plain (id UInt32, s String)
ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, ratio_of_defaults_for_sparse_serialization = 1.0, index_granularity = 1000, index_granularity_bytes = '10M';

CREATE TABLE t_fsst_seek (id UInt32, s String CODEC(FSST))
ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, ratio_of_defaults_for_sparse_serialization = 1.0, index_granularity = 1000, index_granularity_bytes = '10M',
    string_serialization_version = 'with_size_stream', serialization_info_version = 'with_types', min_compress_block_size = '10M', max_compress_block_size = '10M';

-- One compressed block of the column, with many marks in it.
INSERT INTO t_fsst_seek_plain SELECT number, 'value number ' || toString(number) || if(number % 10 = 0, ' other', ' with a needle') FROM numbers(100000);
INSERT INTO t_fsst_seek SELECT * FROM t_fsst_seek_plain;

SELECT 'range in the middle of a block';
SELECT count(), sum(cityHash64(s)) FROM t_fsst_seek_plain PREWHERE s LIKE '%needle%' WHERE id >= 1500;
SELECT count(), sum(cityHash64(s)) FROM t_fsst_seek PREWHERE s LIKE '%needle%' WHERE id >= 1500;
SELECT count(), sum(cityHash64(s)) FROM t_fsst_seek PREWHERE s LIKE '%needle%' WHERE id >= 1500 SETTINGS max_block_size = 1000;

SELECT 'several ranges in a block';
SELECT count(), sum(cityHash64(s)) FROM t_fsst_seek_plain PREWHERE s LIKE '%needle%' WHERE id BETWEEN 1500 AND 3500 OR id BETWEEN 6500 AND 8500 OR id >= 30500;
SELECT count(), sum(cityHash64(s)) FROM t_fsst_seek PREWHERE s LIKE '%needle%' WHERE id BETWEEN 1500 AND 3500 OR id BETWEEN 6500 AND 8500 OR id >= 30500;
SELECT count(), sum(cityHash64(s)) FROM t_fsst_seek PREWHERE s LIKE '%needle%' WHERE id BETWEEN 1500 AND 3500 OR id BETWEEN 6500 AND 8500 OR id >= 30500 SETTINGS max_block_size = 1000;

DROP TABLE t_fsst_seek_plain;
DROP TABLE t_fsst_seek;
