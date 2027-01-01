-- Tags: no-random-settings
-- Dense fixed-size columns are copied as fixed size and take no state of copying from a sparse column: with ten
-- thousand one-row blocks the sort fits what the base does.
CREATE TABLE dense_sort_input ENGINE = Memory AS
SELECT
    toUInt8(number + 0) AS c0,
    toUInt8(number + 1) AS c1,
    toUInt8(number + 2) AS c2,
    toUInt8(number + 3) AS c3,
    toUInt8(number + 4) AS c4,
    toUInt8(number + 5) AS c5,
    toUInt8(number + 6) AS c6,
    toUInt8(number + 7) AS c7,
    toUInt8(number + 8) AS c8,
    toUInt8(number + 9) AS c9,
    toUInt8(number + 10) AS c10,
    toUInt8(number + 11) AS c11,
    toUInt8(number + 12) AS c12,
    toUInt8(number + 13) AS c13,
    toUInt8(number + 14) AS c14,
    toUInt8(number + 15) AS c15
FROM numbers(10000)
SETTINGS max_threads = 1, max_block_size = 1, min_insert_block_size_rows = 0, min_insert_block_size_bytes = 0;

SELECT * FROM dense_sort_input ORDER BY c0, c1
SETTINGS max_threads = 1, max_block_size = 8192, max_bytes_before_external_sort = 0, max_bytes_ratio_before_external_sort = 0,
    max_bytes_before_remerge_sort = 0, max_untracked_memory = 1, max_memory_usage = '28Mi'
FORMAT Null;

DROP TABLE dense_sort_input;
