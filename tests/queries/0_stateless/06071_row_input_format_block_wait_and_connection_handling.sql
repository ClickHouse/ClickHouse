-- The row-reading loop of a row-based input format: the `input_format_max_block_wait_ms`
-- break and the error path of `input_format_connection_handling`.
-- Expected behaviour: the documentation of `input_format_max_block_wait_ms` and of
-- `input_format_connection_handling` in src/Core/FormatFactorySettings.h. The wait
-- bounds only how long the format collects rows before it emits a block, so it never
-- changes the parsed data; connection handling absorbs a closed connection, not a
-- malformed row.

-- The same input everywhere: one row that parses, then rows that do not.
-- 1. With an error budget the rows that do not parse are skipped, so the single row
--    that parses is the whole result.
SELECT x FROM format(CSV, 'x UInt8', concat('1\n', repeat('a\n', 20000)))
SETTINGS input_format_allow_errors_num = 100000, input_format_allow_errors_ratio = 0,
         input_format_parallel_parsing = 0, max_block_size = 65505;

-- 2. The same with a 1 ms block wait, which may end a block while the rows that are
--    skipped are still being read. The result must not depend on where a block ends.
SELECT x FROM format(CSV, 'x UInt8', concat('1\n', repeat('a\n', 20000)))
SETTINGS input_format_max_block_wait_ms = 1, input_format_connection_handling = 1,
         input_format_allow_errors_num = 100000, input_format_allow_errors_ratio = 0,
         max_block_size = 65505;

-- 3. Without an error budget the malformed row fails the query: connection handling is
--    enabled, but a parse error is not a connection error and is not absorbed.
SELECT x FROM format(CSV, 'x UInt8', 'a\n')
SETTINGS input_format_connection_handling = 1; -- { serverError INCORRECT_DATA }

-- 4. The wait needs connection handling, as the documentation of the setting states.
SELECT x FROM format(CSV, 'x UInt8', '1\n')
SETTINGS input_format_max_block_wait_ms = 1; -- { serverError BAD_ARGUMENTS }
