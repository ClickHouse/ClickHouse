-- Tags: atomic-database, no-random-detach
-- no-random-detach: a background refresh of a refreshable materialized view fails while its target table is reattached
-- A materialized view that depends on the target of an incremental refreshable materialized view can read a
-- bounded stream itself. Its read does not take part in the refresh: the refresh succeeds and both views get their rows.

SET enable_analyzer = 1; -- streaming queries require the analyzer (CI randomizes this setting)
SET enable_streaming_queries = 1;

CREATE TABLE src (x UInt64)
ENGINE = MergeTree ORDER BY x
SETTINGS
    enable_block_number_column = 1,
    enable_block_offset_column = 1,
    add_minmax_index_for_block_number_column = 1,
    add_minmax_index_for_block_offset_column = 1,
    part_minmax_index_columns = 'with_block_number_offset';

CREATE TABLE lookup (x UInt64)
ENGINE = MergeTree ORDER BY x
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;

CREATE TABLE tgt (x UInt64) ENGINE = MergeTree ORDER BY x;
CREATE TABLE dep (x UInt64) ENGINE = MergeTree ORDER BY x;

INSERT INTO lookup VALUES (0);

CREATE MATERIALIZED VIEW dep_mv TO dep
    AS SELECT x FROM tgt WHERE x IN (SELECT x FROM lookup STREAM BOUNDED);

-- The source is read in blocks of one row, so the dependent view runs many times while the source is still read.
CREATE MATERIALIZED VIEW mv
    REFRESH EVERY 10 YEAR SETTINGS refresh_retries = 0 APPEND INCREMENTAL
    TO tgt EMPTY
    AS SELECT x FROM src
    SETTINGS max_threads = 1, max_insert_threads = 1, max_block_size = 1,
        min_insert_block_size_rows = 1, min_insert_block_size_bytes = 1, optimize_trivial_insert_select = 0;

INSERT INTO src SELECT number FROM numbers(100);

SYSTEM REFRESH VIEW mv;
SYSTEM WAIT VIEW mv;

SELECT 'target', count() FROM tgt;
SELECT 'dependent', count() FROM dep;
