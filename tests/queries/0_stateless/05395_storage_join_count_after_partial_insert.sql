-- After an insert into a `Join` table fails, the row count that a trivial `count` reads must still match a scan, also
-- after a later insert. The insert can fail before any key goes in, or partway, after some keys are in.
-- Only a non-persistent table inserts blocks directly into the live state: a persistent insert
-- stages its blocks in a backup file and is rolled back as a whole when it fails.

DROP TABLE IF EXISTS join_partial_insert;
CREATE TABLE join_partial_insert (k UInt64) ENGINE = Join(ANY, LEFT, k) SETTINGS persistent = 0;

-- The tables of the round do not fit in memory, so no key goes in.
INSERT INTO join_partial_insert SELECT number FROM numbers(4000000)
SETTINGS max_block_size = 4000000, min_insert_block_size_rows = 4000000, min_insert_block_size_bytes = 0, max_memory_usage = '80Mi', max_untracked_memory = 0; -- { serverError MEMORY_LIMIT_EXCEEDED }

SELECT trivial = scan, scan
FROM
(
    SELECT
        (SELECT count() FROM join_partial_insert) AS trivial,
        (SELECT count() FROM join_partial_insert SETTINGS optimize_trivial_count_query = 0) AS scan
);

INSERT INTO join_partial_insert SELECT number + 10000000 FROM numbers(10);

SELECT trivial = scan, scan
FROM
(
    SELECT
        (SELECT count() FROM join_partial_insert) AS trivial,
        (SELECT count() FROM join_partial_insert SETTINGS optimize_trivial_count_query = 0) AS scan
);

DROP TABLE join_partial_insert;

DROP TABLE IF EXISTS join_partial_insert_limit;
CREATE TABLE join_partial_insert_limit (k UInt64) ENGINE = Join(ANY, LEFT, k)
    SETTINGS max_rows_in_join = 5, join_overflow_mode = 'throw', persistent = 0;

-- One row per block. The block that takes the table over 5 keys throws after its key is in, and the blocks after it are
-- not inserted.
INSERT INTO join_partial_insert_limit SELECT number FROM numbers(10)
SETTINGS max_block_size = 1, min_insert_block_size_rows = 1, min_insert_block_size_bytes = 0; -- { serverError SET_SIZE_LIMIT_EXCEEDED }

SELECT trivial = scan, scan > 0 AND scan < 10
FROM
(
    SELECT
        (SELECT count() FROM join_partial_insert_limit) AS trivial,
        (SELECT count() FROM join_partial_insert_limit SETTINGS optimize_trivial_count_query = 0) AS scan
);

-- The table is over its limit, so a later insert also throws after its keys are in.
INSERT INTO join_partial_insert_limit SELECT number + 10000000 FROM numbers(10); -- { serverError SET_SIZE_LIMIT_EXCEEDED }

SELECT trivial = scan
FROM
(
    SELECT
        (SELECT count() FROM join_partial_insert_limit) AS trivial,
        (SELECT count() FROM join_partial_insert_limit SETTINGS optimize_trivial_count_query = 0) AS scan
);

DROP TABLE join_partial_insert_limit;
