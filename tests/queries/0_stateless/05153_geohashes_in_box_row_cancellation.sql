-- geohashesInBox expands one input row into up to 10,000,000 geohashes inside a single call, and that
-- call used to hold no cancellation checkpoint: the only one was in the caller, before the row it
-- charged for, so a single row ignored max_execution_time for the whole of its expansion. A row is now
-- charged its size before its output is allocated, then once per geohash and once per offset it
-- writes, with a check at least once per 65,536 units.
--
-- The box below holds more than one such interval, and less than the 100,000 items the caller's own
-- accumulator needed before it looked at the clock, which is exactly the window in which one row was
-- uninterruptible. Every argument is a constant, so the function runs while the query is being
-- analysed rather than inside a pipeline; there the timeout reaches the client, while a pipeline turns
-- it into a cancelled query that reports nothing.

SELECT length(geohashesInBox(toFloat64(0), toFloat64(0),
    toFloat64(300 * 360 / pow(2, 30)), toFloat64(300 * 180 / pow(2, 30)), toUInt8(12)));

SELECT length(geohashesInBox(toFloat64(0), toFloat64(0),
    toFloat64(300 * 360 / pow(2, 30)), toFloat64(300 * 180 / pow(2, 30)), toUInt8(12)))
SETTINGS max_execution_time = 0.00001, timeout_overflow_mode = 'break'; -- { serverError TIMEOUT_EXCEEDED }

-- The box below holds 22,500 geohashes, about a third of an interval, so it reaches a checkpoint only
-- once its size, its encodes and its offsets are all charged.

SELECT length(geohashesInBox(toFloat64(0), toFloat64(0),
    toFloat64(150 * 360 / pow(2, 30)), toFloat64(150 * 180 / pow(2, 30)), toUInt8(12)));

SELECT length(geohashesInBox(toFloat64(0), toFloat64(0),
    toFloat64(150 * 360 / pow(2, 30)), toFloat64(150 * 180 / pow(2, 30)), toUInt8(12)))
SETTINGS max_execution_time = 0.00001, timeout_overflow_mode = 'break'; -- { serverError TIMEOUT_EXCEEDED }

-- The output of the box below does not fit in the memory limit, and a deadline that has already
-- passed is seen before that output is allocated.

SELECT length(geohashesInBox(toFloat64(0), toFloat64(0), toFloat64(0.001), toFloat64(0.0005), toUInt8(12)))
SETTINGS max_memory_usage = 20000000; -- { serverError MEMORY_LIMIT_EXCEEDED }

SELECT length(geohashesInBox(toFloat64(0), toFloat64(0), toFloat64(0.001), toFloat64(0.0005), toUInt8(12)))
SETTINGS max_execution_time = 0.00001, timeout_overflow_mode = 'break', max_memory_usage = 20000000; -- { serverError TIMEOUT_EXCEEDED }
