-- Tags: atomic-database
-- A bounded read in a materialized view that depends on the target of an incremental refreshable materialized view
-- must not replace the cursor of the refresh: the next refresh appends the new rows of the source.

SET enable_analyzer = 1; -- streaming queries require the analyzer (CI randomizes this setting)
SET enable_streaming_queries = 1;

CREATE TABLE src (x UInt64) ENGINE = MergeTree ORDER BY x
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;
CREATE TABLE lookup (x UInt64) ENGINE = MergeTree ORDER BY x
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;
CREATE TABLE tgt (x UInt64) ENGINE = MergeTree ORDER BY x;
CREATE TABLE dep (x UInt64) ENGINE = MergeTree ORDER BY x;

-- Two blocks in `lookup`, so its position is ahead of the position of `src` after the first refresh.
INSERT INTO lookup VALUES (0);
INSERT INTO lookup VALUES (1);

CREATE MATERIALIZED VIEW dep_mv TO dep
    AS SELECT x FROM tgt WHERE x IN (SELECT x FROM lookup STREAM BOUNDED);

CREATE MATERIALIZED VIEW mv
    REFRESH EVERY 10 YEAR SETTINGS refresh_retries = 0 APPEND INCREMENTAL TO tgt EMPTY
    AS SELECT x FROM src
    SETTINGS max_threads = 1, max_insert_threads = 1, max_block_size = 1,
        min_insert_block_size_rows = 1, min_insert_block_size_bytes = 1, optimize_trivial_insert_select = 0;

INSERT INTO src VALUES (0);
SYSTEM REFRESH VIEW mv;
SYSTEM WAIT VIEW mv;
SELECT arraySort(groupArray(x)) FROM tgt;

INSERT INTO src VALUES (1);
SYSTEM REFRESH VIEW mv;
SYSTEM WAIT VIEW mv;
SELECT arraySort(groupArray(x)) FROM tgt;
SELECT arraySort(groupArray(x)) FROM dep;

DROP TABLE mv;
DROP TABLE dep_mv;
DROP TABLE tgt;
DROP TABLE dep;
DROP TABLE src;
DROP TABLE lookup;
