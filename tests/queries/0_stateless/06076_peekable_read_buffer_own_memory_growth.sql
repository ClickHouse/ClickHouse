-- Tags: no-fasttest
-- no-fasttest: the MsgPack format is not built in the fast test

-- Input values that do not fit into the read buffer are collected in the own memory of
-- PeekableReadBuffer (src/IO/PeekableReadBuffer.cpp, resizeOwnMemoryIfNecessary). Growing that
-- memory must not lose the unread data, the checkpoint or the current position, so every row
-- must still decode to exactly what was written.
-- Formats: MsgPack and Values, see docs/reference/formats/MsgPack.mdx and
-- docs/reference/formats/Values.mdx.
-- The read buffer size and the read method are pinned because the growth depends on the size of
-- the sub-buffer: with storage_file_read_method = 'mmap' (the default of clickhouse-local) the
-- whole file is a single buffer and nothing is ever peeked.

-- 1. MsgPack, read buffer of 64 KiB: every object (1.1, 0.95, 0.9 and 1.3 MB) is much larger than
--    the read buffer, so it is assembled in own memory across many reads. The third object starts
--    close to the end of the own memory, so the already read prefix is dropped and the small unread
--    tail is moved to the front instead of enlarging the buffer; the fourth one starts in the first
--    half of the own memory, which is too much unread data to move, so the buffer is enlarged.
INSERT INTO FUNCTION file(concat(currentDatabase(), '_peekable_growth.msgpack'), 'MsgPack')
SELECT repeat(repeat('x', 100), arrayJoin([11000, 9500, 9000, 13000])) AS s
SETTINGS engine_file_truncate_on_insert = 1;

SELECT length(s) AS n, s = repeat(repeat('x', 100), intDiv(n, 100))
FROM file(concat(currentDatabase(), '_peekable_growth.msgpack'), 'MsgPack', 's String')
ORDER BY n
SETTINGS max_read_buffer_size = 65536, storage_file_read_method = 'pread', input_format_parallel_parsing = 0;

-- 2. Values, read buffer of 2 MiB: the Values format sets its checkpoint at the start of every
--    value and drops it when the value is read, so the own memory is released between values. The
--    second value (0.9 MB) crosses the end of the first read buffer and allocates the own memory,
--    the third one (2 MB) crosses the end of the second read buffer more than 1 MiB after its own
--    start, which needs more room than that allocation, so the empty own memory is enlarged.
INSERT INTO FUNCTION file(concat(currentDatabase(), '_peekable_growth.values'), 'Values')
SELECT repeat(repeat('x', 100), arrayJoin([14000, 9000, 20000])) AS s
SETTINGS engine_file_truncate_on_insert = 1;

SELECT length(s) AS n, s = repeat(repeat('x', 100), intDiv(n, 100))
FROM file(concat(currentDatabase(), '_peekable_growth.values'), 'Values', 's String')
ORDER BY n
SETTINGS max_read_buffer_size = 2097152, storage_file_read_method = 'pread', input_format_parallel_parsing = 0;
