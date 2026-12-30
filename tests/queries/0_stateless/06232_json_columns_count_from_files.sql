-- `optimize_count_from_files` "enables or disables the optimization of counting number of rows
-- from files in different input formats. It applies to table functions/engines `file`/..."
-- (src/Core/Settings.cpp). The count is a user-visible result that the optimization must not
-- change. For the JSONColumns family (docs/reference/formats/JSON/JSONColumns.mdx and
-- docs/reference/formats/JSON/JSONCompactColumns.mdx: one JSON object per block, one array of
-- values per column) the fast path counts the values of the first column of a block and skips
-- the remaining columns. Every count below is therefore taken twice: once on the fast path and
-- once from a full read of the same file.

SET engine_file_truncate_on_insert = 1;
-- The counts must come from the files, not from the count cache of an earlier query.
SET use_cache_for_count_from_files = 0;

-- The counted first column holds an array per row, a skipped column holds an object per row, and
-- the strings carry `]`, `{` and `"a": [` so that skipping which ignored JSON string quoting
-- would lose the structure of the block.
INSERT INTO FUNCTION file(currentDatabase() || '_06232_nested.jsoncolumns', JSONColumns, 'a Array(String), b UInt64, c Map(String, UInt64)')
SELECT ['], "a": [9', '{"b":'], number, map('k}', number) FROM numbers(5);

SELECT 'nested, count only', count()
FROM file(currentDatabase() || '_06232_nested.jsoncolumns', JSONColumns, 'a Array(String), b UInt64, c Map(String, UInt64)')
SETTINGS optimize_count_from_files = 1;

SELECT 'nested, full read', count(), sum(b)
FROM file(currentDatabase() || '_06232_nested.jsoncolumns', JSONColumns, 'a Array(String), b UInt64, c Map(String, UInt64)')
SETTINGS optimize_count_from_files = 0;

-- A block of empty columns: the first column has no value to count.
INSERT INTO FUNCTION file(currentDatabase() || '_06232_empty.jsoncolumns', JSONColumns, 'a UInt64, b String')
SELECT number, 'x' FROM numbers(0);

SELECT 'empty, count only', count()
FROM file(currentDatabase() || '_06232_empty.jsoncolumns', JSONColumns, 'a UInt64, b String')
SETTINGS optimize_count_from_files = 1;

SELECT 'empty, full read', count()
FROM file(currentDatabase() || '_06232_empty.jsoncolumns', JSONColumns, 'a UInt64, b String')
SETTINGS optimize_count_from_files = 0;

-- Two appended blocks of different length: the counts of all blocks of a file add up.
INSERT INTO FUNCTION file(currentDatabase() || '_06232_appended.jsoncolumns', JSONColumns, 'a UInt64, b String')
SELECT number, 'p' FROM numbers(3);
INSERT INTO FUNCTION file(currentDatabase() || '_06232_appended.jsoncolumns', JSONColumns, 'a UInt64, b String')
SELECT number, 'q' FROM numbers(4)
SETTINGS engine_file_truncate_on_insert = 0;

SELECT 'appended blocks, count only', count()
FROM file(currentDatabase() || '_06232_appended.jsoncolumns', JSONColumns, 'a UInt64, b String')
SETTINGS optimize_count_from_files = 1;

SELECT 'appended blocks, full read', count(), sum(a)
FROM file(currentDatabase() || '_06232_appended.jsoncolumns', JSONColumns, 'a UInt64, b String')
SETTINGS optimize_count_from_files = 0;

-- The same block layout without column names.
INSERT INTO FUNCTION file(currentDatabase() || '_06232_compact.jsoncompactcolumns', JSONCompactColumns, 'a UInt64, b String, c Int8')
SELECT number, 'z', -1 FROM numbers(4);

SELECT 'compact, count only', count()
FROM file(currentDatabase() || '_06232_compact.jsoncompactcolumns', JSONCompactColumns, 'a UInt64, b String, c Int8')
SETTINGS optimize_count_from_files = 1;

SELECT 'compact, full read', count(), sum(a)
FROM file(currentDatabase() || '_06232_compact.jsoncompactcolumns', JSONCompactColumns, 'a UInt64, b String, c Int8')
SETTINGS optimize_count_from_files = 0;
