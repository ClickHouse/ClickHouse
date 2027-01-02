-- A `STREAM CURSOR` position below -1 (e.g. `Int64::min`, which the parser accepts so that a formatted cursor can be
-- parsed back) is rejected: a read with an exhausted budget must not compute the block number minus 1 from it.

DROP TABLE IF EXISTS cursor_bounds;
CREATE TABLE cursor_bounds (a UInt64)
ENGINE = MergeTree ORDER BY a
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;
INSERT INTO cursor_bounds SELECT number FROM numbers(10);

SET enable_streaming_queries = 1, max_threads = 1;

SELECT count() FROM cursor_bounds STREAM BOUNDED
CURSOR {'all': {'block_number': -9223372036854775808, 'block_offset': -1}}
SETTINGS max_rows_to_read = 1, read_overflow_mode = 'break'; -- { serverError INVALID_CURSOR_LOOKUP }

SELECT count() FROM cursor_bounds STREAM BOUNDED
CURSOR {'all': {'block_number': -2}}; -- { serverError INVALID_CURSOR_LOOKUP }

SELECT count() FROM cursor_bounds STREAM BOUNDED
CURSOR {'all': {'block_number': 0, 'block_offset': -2}}; -- { serverError INVALID_CURSOR_LOOKUP }

-- -1 is "before the first block" and is valid.
SELECT count() FROM cursor_bounds STREAM BOUNDED
CURSOR {'all': {'block_number': -1, 'block_offset': -1}};

DROP TABLE cursor_bounds;
