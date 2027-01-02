SET use_query_condition_cache = 0, use_skip_indexes_on_data_read = 0, use_skip_indexes_for_disjunctions = 0;
CREATE TABLE bloom_filter_bulk (id UInt64, k UInt64, INDEX bf k TYPE bloom_filter(0.01) GRANULARITY 3)
ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 16, index_granularity_bytes = 0;

INSERT INTO bloom_filter_bulk SELECT number, if(number = 65536, 999999, number % 1021) FROM numbers(65537);

SET force_data_skipping_indices = 'bf', max_block_size = 127;
SELECT count(), sum(id) FROM bloom_filter_bulk WHERE k = 37 SETTINGS secondary_indexes_enable_bulk_filtering = 0;
SELECT count(), sum(id) FROM bloom_filter_bulk WHERE k = 37 SETTINGS secondary_indexes_enable_bulk_filtering = 1;
SELECT id FROM bloom_filter_bulk WHERE k = 999999 SETTINGS secondary_indexes_enable_bulk_filtering = 1;
SELECT count() FROM bloom_filter_bulk WHERE k = 1023 SETTINGS secondary_indexes_enable_bulk_filtering = 1;
DROP TABLE bloom_filter_bulk;
