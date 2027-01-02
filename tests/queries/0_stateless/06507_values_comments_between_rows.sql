-- https://github.com/ClickHouse/ClickHouse/issues/104447

DROP TABLE IF EXISTS t;
CREATE TABLE t (x UInt64) ENGINE = Memory;

-- A closed comment is the last thing before the end of the data.
INSERT INTO t VALUES (1) /* c */;

-- A comment before the comma. The client must also find the end of the data: the comments have an unpaired bracket.
SET send_table_structure_on_insert_with_inline_data = 0;
INSERT INTO t VALUES (2) /* c */, (1 + 2) -- c
, (4) /* ( /* c */ */, /* ( */ (5);
SELECT x FROM t ORDER BY x;

-- The same with an inferred structure.
SELECT * FROM format(Values, '(1) // c\n, (2) # c\n, (3) #! c\n, (4) /* c */');

-- A comment that is not closed.
SELECT * FROM format(Values, 'x UInt64', '(1) /* c'); -- { serverError SYNTAX_ERROR }
SELECT * FROM format(Values, 'x UInt64', '(1) /* c *'); -- { serverError SYNTAX_ERROR }
SELECT * FROM format(Values, 'x UInt64', '(1) /* c /* c */'); -- { serverError SYNTAX_ERROR }

-- With a read buffer of 6 bytes, the starts of both comments are split between two buffers.
INSERT INTO FUNCTION file(currentDatabase() || '_values_comments.txt', 'RawBLOB')
SELECT '(1), /* c */(20) -- c\n, (3)' SETTINGS engine_file_truncate_on_insert = 1;
SELECT * FROM file(currentDatabase() || '_values_comments.txt', 'Values', 'x UInt64')
SETTINGS max_read_buffer_size = 6, storage_file_read_method = 'pread';
SELECT count() FROM file(currentDatabase() || '_values_comments.txt', 'Values', 'x UInt64')
SETTINGS max_read_buffer_size = 6, storage_file_read_method = 'pread', use_cache_for_count_from_files = 0, optimize_count_from_files = 1, optimize_trivial_count_query = 1;

-- A long comment after an expression is not kept in memory.
INSERT INTO FUNCTION file(currentDatabase() || '_values_comments.txt', 'RawBLOB')
SELECT '(1 + 1) -- ' || repeat(repeat('x', 1024), 16384) || '\n, (3)' SETTINGS engine_file_truncate_on_insert = 1;
SELECT * FROM file(currentDatabase() || '_values_comments.txt', 'Values', 'x UInt64')
SETTINGS max_read_buffer_size = 65536, storage_file_read_method = 'pread', max_memory_usage = 20000000;

DROP TABLE t;
