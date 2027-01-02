-- Tags: atomic-database
-- An incremental refreshable materialized view cannot have a `LIMIT`: it stops the read of the source before its end,
-- while the rest of the rows still belongs to the result, so they would never be appended. It is rejected on creation.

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
