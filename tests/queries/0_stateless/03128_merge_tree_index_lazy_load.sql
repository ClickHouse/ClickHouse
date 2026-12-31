-- Disable force_primary_key_reverse_order: Tests data skipping index behavior sensitive to sort order
SET force_primary_key_reverse_order = 0;

DROP TABLE IF EXISTS t_index_lazy_load;

CREATE TABLE t_index_lazy_load (a UInt64, b UInt64)
ENGINE = MergeTree ORDER BY (a, b)
SETTINGS index_granularity = 4, primary_key_ratio_of_unique_prefix_values_to_skip_suffix_columns = 0.5, primary_key_max_suffix_bytes_to_keep_in_memory = 0;

INSERT INTO t_index_lazy_load SELECT number, number FROM numbers(10);

SELECT mark_number, a, b FROM mergeTreeIndex(currentDatabase(), t_index_lazy_load) ORDER BY mark_number;

DETACH TABLE t_index_lazy_load;
ATTACH TABLE t_index_lazy_load;

SELECT mark_number, a, b FROM mergeTreeIndex(currentDatabase(), t_index_lazy_load) ORDER BY mark_number;

DROP TABLE t_index_lazy_load;
