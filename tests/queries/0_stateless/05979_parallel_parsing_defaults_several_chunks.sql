-- `ParallelParsingInputFormat` keeps one missing values mask for each chunk of a segment.
-- A default expression is applied only to the rows that the mask of the same chunk marks.
-- Each query is one case: the comment gives the description, the reference file gives the expected rows.

SET input_format_defaults_for_omitted_fields = 1;
SET input_format_parallel_parsing = 1;
SET max_threads = 2, max_parsing_threads = 2;

-- `max_block_size` limits the rows of a chunk and also the rows of a segment.
-- Keep it above the number of rows, so only the byte limits below split the data.
SET max_block_size = 1000;

-- positive: one segment, one chunk of 5 rows
SELECT 'one chunk in one segment';
SELECT a, b FROM format(JSONEachRow, 'a UInt32, b UInt32 DEFAULT a + 100',
'{"a":1}
{"a":2,"b":7}
{"a":3,"b":8}
{"a":4,"b":9}
{"a":5}
') ORDER BY a
SETTINGS min_chunk_bytes_for_parallel_parsing = 1000000, input_format_max_block_size_bytes = 0;

-- boundary: one segment, three chunks of 2 + 2 + 1 rows. A row of two `UInt32` columns takes 8 bytes,
-- so a chunk is full at 16 bytes. The first and the last chunk have an omitted field, the middle chunk has none:
-- a mask that goes to the wrong chunk changes the result.
SELECT 'several chunks in one segment';
SELECT a, b FROM format(JSONEachRow, 'a UInt32, b UInt32 DEFAULT a + 100',
'{"a":1}
{"a":2,"b":7}
{"a":3,"b":8}
{"a":4,"b":9}
{"a":5}
') ORDER BY a
SETTINGS min_chunk_bytes_for_parallel_parsing = 1000000, input_format_max_block_size_bytes = 16;

-- corner: one row in each segment, so one chunk in each segment
SELECT 'several segments';
SELECT a, b FROM format(JSONEachRow, 'a UInt32, b UInt32 DEFAULT a + 100',
'{"a":1}
{"a":2,"b":7}
{"a":3,"b":8}
{"a":4,"b":9}
{"a":5}
') ORDER BY a
SETTINGS min_chunk_bytes_for_parallel_parsing = 1, input_format_max_block_size_bytes = 0;

-- negative: parallel parsing is off, the result is the same
SELECT 'parallel parsing off';
SELECT a, b FROM format(JSONEachRow, 'a UInt32, b UInt32 DEFAULT a + 100',
'{"a":1}
{"a":2,"b":7}
{"a":3,"b":8}
{"a":4,"b":9}
{"a":5}
') ORDER BY a
SETTINGS input_format_parallel_parsing = 0, input_format_max_block_size_bytes = 16;
