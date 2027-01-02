-- Tags: atomic-database
-- A materialized view that depends on the target of an incremental refreshable materialized view reads a bounded stream
-- of another table through a view (`STREAM` directly in the query of a materialized view that is filled by inserts is
-- rejected). Its cursor must not get into the cursor of the refresh: the next refresh would resume the source at the
-- position of the other table and skip (or read again) the rows of the source.

SET enable_analyzer = 1; -- streaming queries require the analyzer (CI randomizes this setting)
SET enable_streaming_queries = 1;

CREATE TABLE src (x UInt64) ENGINE = MergeTree ORDER BY x
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;
CREATE TABLE lookup (x UInt64) ENGINE = MergeTree ORDER BY x
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;
CREATE TABLE tgt (x UInt64) ENGINE = MergeTree ORDER BY x;
CREATE TABLE dep (x UInt64) ENGINE = MergeTree ORDER BY x;

-- The lookup table is ahead of the source.
INSERT INTO lookup VALUES (0);
INSERT INTO lookup VALUES (1);
INSERT INTO lookup VALUES (2);

CREATE VIEW lookup_stream AS SELECT x FROM lookup STREAM BOUNDED;

CREATE MATERIALIZED VIEW dep_mv TO dep
    AS SELECT x FROM tgt WHERE x IN (SELECT x FROM lookup_stream);

CREATE MATERIALIZED VIEW mv
    REFRESH EVERY 10 YEAR SETTINGS refresh_retries = 0 APPEND INCREMENTAL
    TO tgt EMPTY
    AS SELECT x FROM src
    SETTINGS max_threads = 1, max_insert_threads = 1, max_block_size = 1,
        min_insert_block_size_rows = 1, min_insert_block_size_bytes = 1, optimize_trivial_insert_select = 0;

SYSTEM STOP MERGES src;

INSERT INTO src VALUES (0);
SYSTEM REFRESH VIEW mv;
SYSTEM WAIT VIEW mv;
SELECT 'first', count(), uniqExact(x) FROM tgt;

INSERT INTO src VALUES (1);
SYSTEM REFRESH VIEW mv;
SYSTEM WAIT VIEW mv;
SELECT 'second', count(), uniqExact(x) FROM tgt;

-- An idle refresh appends nothing.
SYSTEM REFRESH VIEW mv;
SYSTEM WAIT VIEW mv;
SELECT 'idle', count(), uniqExact(x) FROM tgt;

SELECT 'dependent', count() FROM dep;

DROP TABLE mv;
DROP TABLE dep_mv;
DROP TABLE dep;
DROP TABLE lookup_stream;
DROP TABLE tgt;
DROP TABLE lookup;
DROP TABLE src;
