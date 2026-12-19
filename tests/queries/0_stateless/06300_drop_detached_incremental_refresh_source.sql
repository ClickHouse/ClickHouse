-- Tags: atomic-database
SET allow_experimental_drop_detached_table = 1;
SET check_table_dependencies = 0;
SET check_referential_table_dependencies = 0;

CREATE TABLE detached_refresh_src (k UInt64) ENGINE = MergeTree ORDER BY k
SETTINGS
    enable_block_number_column = 1,
    enable_block_offset_column = 1,
    add_minmax_index_for_block_number_column = 1,
    add_minmax_index_for_block_offset_column = 1,
    part_minmax_index_columns = 'with_block_number_offset';

CREATE TABLE detached_refresh_dst (k UInt64) ENGINE = MergeTree ORDER BY k;
CREATE MATERIALIZED VIEW detached_refresh_mv
    REFRESH EVERY 10 YEAR APPEND INCREMENTAL
    TO detached_refresh_dst EMPTY
    AS SELECT k FROM detached_refresh_src;

INSERT INTO detached_refresh_src VALUES (1);
SYSTEM REFRESH VIEW detached_refresh_mv;
SYSTEM WAIT VIEW detached_refresh_mv;

DETACH TABLE detached_refresh_src;
DROP DETACHED TABLE detached_refresh_src SYNC; -- { serverError HAVE_DEPENDENT_OBJECTS }

ATTACH TABLE detached_refresh_src;
INSERT INTO detached_refresh_src VALUES (2);
SYSTEM REFRESH VIEW detached_refresh_mv;
SYSTEM WAIT VIEW detached_refresh_mv;
SELECT k FROM detached_refresh_dst ORDER BY k;

DROP TABLE detached_refresh_mv;
DROP TABLE detached_refresh_dst;
DROP TABLE detached_refresh_src;
