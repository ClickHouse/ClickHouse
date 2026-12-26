-- Tags: atomic-database
-- An incremental refreshable materialized view with `timeout_overflow_mode = 'break'` is rejected: a time limit would stop
-- the query before the read of the source comes to its end, and the view would have no position to continue from.

CREATE TABLE src (x UInt64)
ENGINE = MergeTree ORDER BY x
SETTINGS
    enable_block_number_column = 1,
    enable_block_offset_column = 1,
    add_minmax_index_for_block_number_column = 1,
    add_minmax_index_for_block_offset_column = 1,
    part_minmax_index_columns = 'with_block_number_offset';

CREATE TABLE tgt (x UInt64) ENGINE = MergeTree ORDER BY x;

CREATE MATERIALIZED VIEW mv
    REFRESH EVERY 10 YEAR SETTINGS refresh_retries = 0 APPEND INCREMENTAL
    TO tgt EMPTY
    AS SELECT x FROM src SETTINGS max_execution_time = 0.000001, timeout_overflow_mode = 'break'; -- { serverError NOT_IMPLEMENTED }
