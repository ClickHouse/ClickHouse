-- Tags: atomic-database
-- A `LIMIT` would stop the read of the source of an incremental refreshable materialized view before its end, and
-- the view would have no position to continue from: such a definition is rejected.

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
    AS SELECT x FROM src LIMIT 1 SETTINGS max_block_size = 10, max_threads = 1; -- { serverError NOT_IMPLEMENTED }
