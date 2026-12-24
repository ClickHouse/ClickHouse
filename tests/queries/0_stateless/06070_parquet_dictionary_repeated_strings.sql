-- Tags: no-fasttest
-- Random settings limits: output_format_parquet_max_dictionary_size=(1048576, None)
-- A run of one value in a dictionary-encoded string column of a Parquet file is appended to the column as a
-- whole. Every row read must be the row that was written.

SET engine_file_truncate_on_insert = 1;

INSERT INTO FUNCTION file(currentDatabase() || '_06070.parquet', Parquet,
    'n UInt64, short String, empty String, long String, mixed String, rare String, nullable Nullable(String)')
SELECT
    number,
    toString(intDiv(number, 1000)),                               -- long runs of short strings
    if(intDiv(number, 3000) % 2 = 0, '', 'x'),                    -- runs of the empty string
    repeat(toString(intDiv(number, 700)), 50),                    -- runs of strings longer than 16 bytes
    if(intDiv(number, 500) % 2 = 0, toString(number % 7), 'run'), -- runs between rows that are not in runs
    if(number % 10000 < 9990, 'common', toString(number)),        -- runs cut by single other values
    if(intDiv(number, 1000) % 3 = 0, NULL, toString(intDiv(number, 100)))
FROM numbers(300000);

SELECT
    count(),
    countIf(short != toString(intDiv(n, 1000))),
    countIf(empty != if(intDiv(n, 3000) % 2 = 0, '', 'x')),
    countIf(long != repeat(toString(intDiv(n, 700)), 50)),
    countIf(mixed != if(intDiv(n, 500) % 2 = 0, toString(n % 7), 'run')),
    countIf(rare != if(n % 10000 < 9990, 'common', toString(n))),
    countIf(NOT isNotDistinctFrom(nullable, if(intDiv(n, 1000) % 3 = 0, NULL, toString(intDiv(n, 100)))))
FROM file(currentDatabase() || '_06070.parquet');

-- Runs that are split between blocks.
SELECT
    count(),
    countIf(short != toString(intDiv(n, 1000))),
    countIf(empty != if(intDiv(n, 3000) % 2 = 0, '', 'x')),
    countIf(long != repeat(toString(intDiv(n, 700)), 50)),
    countIf(mixed != if(intDiv(n, 500) % 2 = 0, toString(n % 7), 'run')),
    countIf(rare != if(n % 10000 < 9990, 'common', toString(n))),
    countIf(NOT isNotDistinctFrom(nullable, if(intDiv(n, 1000) % 3 = 0, NULL, toString(intDiv(n, 100)))))
FROM file(currentDatabase() || '_06070.parquet')
SETTINGS input_format_parquet_max_block_size = 777;

-- Runs of which only a part of the rows is read.
SELECT
    count(),
    countIf(short != toString(intDiv(n, 1000))),
    countIf(empty != if(intDiv(n, 3000) % 2 = 0, '', 'x')),
    countIf(long != repeat(toString(intDiv(n, 700)), 50)),
    countIf(mixed != if(intDiv(n, 500) % 2 = 0, toString(n % 7), 'run')),
    countIf(rare != if(n % 10000 < 9990, 'common', toString(n))),
    countIf(NOT isNotDistinctFrom(nullable, if(intDiv(n, 1000) % 3 = 0, NULL, toString(intDiv(n, 100)))))
FROM file(currentDatabase() || '_06070.parquet')
PREWHERE n % 3 = 0;

-- Strings about as long as the block that a long run is copied in, and longer.
INSERT INTO FUNCTION file(currentDatabase() || '_06070_long.parquet', Parquet, 'n UInt64, s String')
SELECT number, repeat(toString(intDiv(number, 30)), 3000) FROM numbers(3000);

SELECT count(), countIf(s != repeat(toString(intDiv(n, 30)), 3000)), min(length(s)), max(length(s))
FROM file(currentDatabase() || '_06070_long.parquet');
