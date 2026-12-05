-- The setting `merge_tree_read_at_least_one_granule`: a block smaller than a granule is extended to the end of the granule.

DROP TABLE IF EXISTS t_granule_floor;

CREATE TABLE t_granule_floor (x UInt64, s String)
ENGINE = MergeTree ORDER BY x
SETTINGS index_granularity = 100, index_granularity_bytes = '10Mi', min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

INSERT INTO t_granule_floor SELECT number, toString(number) FROM numbers(1000);

SET max_threads = 1, optimize_read_in_order = 0;
SET merge_tree_read_split_ranges_into_intersecting_and_non_intersecting_injection_probability = 0;

SELECT 'disabled';
SELECT max(blockSize()) FROM t_granule_floor SETTINGS max_block_size = 30, merge_tree_read_at_least_one_granule = 0;

SELECT 'enabled';
SELECT min(blockSize()), max(blockSize()), count(), sum(x), sum(length(s)) FROM t_granule_floor
SETTINGS max_block_size = 30, merge_tree_read_at_least_one_granule = 1;

SELECT 'a block of at least one granule is not changed';
SELECT
    (SELECT groupArray(blockSize()) FROM t_granule_floor SETTINGS max_block_size = 250, merge_tree_read_at_least_one_granule = 0)
    = (SELECT groupArray(blockSize()) FROM t_granule_floor SETTINGS max_block_size = 250, merge_tree_read_at_least_one_granule = 1);

SELECT 'a block size lowered by LIMIT is kept';
SELECT blockSize() FROM t_granule_floor LIMIT 1 SETTINGS max_block_size = 30, merge_tree_read_at_least_one_granule = 1;

SELECT 'the estimate by bytes bounds the block';
SELECT max(blockSize()) < 100 FROM t_granule_floor
SETTINGS max_block_size = 30, merge_tree_read_at_least_one_granule = 1, preferred_block_size_bytes = 1000, preferred_max_column_in_block_size_bytes = 100;

DROP TABLE t_granule_floor;
