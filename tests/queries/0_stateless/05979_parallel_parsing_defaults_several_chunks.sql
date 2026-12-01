-- `ParallelParsingInputFormat` keeps one missing values mask for each chunk of a segment.
-- A default expression is applied only to the rows that the mask of the same chunk marks.
-- Each query is one case: the comment gives the description, the reference file gives the expected rows.

SET input_format_defaults_for_omitted_fields = 1;
SET max_threads = 2, max_parsing_threads = 2;

-- positive: parallel parsing, one segment, one chunk
SELECT 'one chunk in one segment';
SELECT a, b FROM format(JSONEachRow, 'a UInt32, b UInt32 DEFAULT a + 100',
'{"a":1}
{"a":2,"b":7}
{"a":3}
{"a":4,"b":8}
{"a":5}
') ORDER BY a
SETTINGS input_format_parallel_parsing = 1, min_chunk_bytes_for_parallel_parsing = 1000000, max_block_size = 1000;

-- boundary: one segment, three chunks (2 + 2 + 1 rows), omitted fields in every chunk
SELECT 'several chunks in one segment';
SELECT a, b FROM format(JSONEachRow, 'a UInt32, b UInt32 DEFAULT a + 100',
'{"a":1}
{"a":2,"b":7}
{"a":3}
{"a":4,"b":8}
{"a":5}
') ORDER BY a
SETTINGS input_format_parallel_parsing = 1, min_chunk_bytes_for_parallel_parsing = 1000000, max_block_size = 2;

-- boundary: one row in each chunk
SELECT 'one row in each chunk';
SELECT a, b FROM format(JSONEachRow, 'a UInt32, b UInt32 DEFAULT a + 100',
'{"a":1}
{"a":2,"b":7}
{"a":3}
{"a":4,"b":8}
{"a":5}
') ORDER BY a
SETTINGS input_format_parallel_parsing = 1, min_chunk_bytes_for_parallel_parsing = 1000000, max_block_size = 1;

-- corner: several segments, one row in each segment
SELECT 'several segments';
SELECT a, b FROM format(JSONEachRow, 'a UInt32, b UInt32 DEFAULT a + 100',
'{"a":1}
{"a":2,"b":7}
{"a":3}
{"a":4,"b":8}
{"a":5}
') ORDER BY a
SETTINGS input_format_parallel_parsing = 1, min_chunk_bytes_for_parallel_parsing = 1, max_block_size = 2;

-- corner: only the last chunk of the segment has an omitted field
SELECT 'omitted field only in the last chunk';
SELECT a, b FROM format(JSONEachRow, 'a UInt32, b UInt32 DEFAULT a + 100',
'{"a":1,"b":6}
{"a":2,"b":7}
{"a":3,"b":8}
{"a":4,"b":9}
{"a":5}
') ORDER BY a
SETTINGS input_format_parallel_parsing = 1, min_chunk_bytes_for_parallel_parsing = 1000000, max_block_size = 2;

-- negative: no omitted field, every mask is empty, no default is applied
SELECT 'no omitted field';
SELECT a, b FROM format(JSONEachRow, 'a UInt32, b UInt32 DEFAULT a + 100',
'{"a":1,"b":6}
{"a":2,"b":7}
{"a":3,"b":8}
') ORDER BY a
SETTINGS input_format_parallel_parsing = 1, min_chunk_bytes_for_parallel_parsing = 1000000, max_block_size = 2;

-- negative: parallel parsing is off, the result is the same
SELECT 'parallel parsing off';
SELECT a, b FROM format(JSONEachRow, 'a UInt32, b UInt32 DEFAULT a + 100',
'{"a":1}
{"a":2,"b":7}
{"a":3}
{"a":4,"b":8}
{"a":5}
') ORDER BY a
SETTINGS input_format_parallel_parsing = 0, max_block_size = 2;
