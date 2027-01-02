-- Tags: no-random-settings
-- A column that no chunk holds sparse is copied without a source, fixed size or not: twenty thousand one-row blocks
-- of nullable columns fit what the base does, without a LIMIT.
CREATE TABLE dense_nullable_input ENGINE = Memory AS
SELECT
    toNullable(toUInt8(number + 0)) AS c0,
    toNullable(toUInt8(number + 1)) AS c1,
    toNullable(toUInt8(number + 2)) AS c2,
    toNullable(toUInt8(number + 3)) AS c3,
    toNullable(toUInt8(number + 4)) AS c4,
    toNullable(toUInt8(number + 5)) AS c5,
    toNullable(toUInt8(number + 6)) AS c6,
    toNullable(toUInt8(number + 7)) AS c7,
    toNullable(toUInt8(number + 8)) AS c8,
    toNullable(toUInt8(number + 9)) AS c9,
    toNullable(toUInt8(number + 10)) AS c10,
    toNullable(toUInt8(number + 11)) AS c11,
    toNullable(toUInt8(number + 12)) AS c12,
    toNullable(toUInt8(number + 13)) AS c13,
    toNullable(toUInt8(number + 14)) AS c14,
    toNullable(toUInt8(number + 15)) AS c15
FROM numbers(20000)
SETTINGS max_threads = 1, max_block_size = 1, min_insert_block_size_rows = 0, min_insert_block_size_bytes = 0;

SELECT * FROM dense_nullable_input ORDER BY c0, c1
SETTINGS max_threads = 1, max_block_size = 8192, max_bytes_before_external_sort = 0, max_bytes_ratio_before_external_sort = 0,
    max_bytes_before_remerge_sort = 0, max_untracked_memory = 1, max_memory_usage = '26Mi'
FORMAT Null;

DROP TABLE dense_nullable_input;
