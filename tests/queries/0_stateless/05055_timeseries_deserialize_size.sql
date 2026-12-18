-- Element counts stored in the states of the time series aggregate functions come from untrusted data,
-- so deserialization must not allocate memory for the claimed number of elements.

SET allow_experimental_time_series_aggregate_functions = 1;

-- A valid state of `timeSeriesGroupArray`: format version, number of samples, then a timestamp and a value for every sample.
SELECT finalizeAggregation(CAST(unhex('0200' || '0200000000000000' || 'E803000000000000' || '000000000000F83F' || 'D007000000000000' || '0000000000000440') AS AggregateFunction(timeSeriesGroupArray, DateTime64(3, 'UTC'), Float64)));

-- The number of samples is so big that its size in bytes overflows.
SELECT finalizeAggregation(CAST(unhex('0200' || '0000000000000010') AS AggregateFunction(timeSeriesGroupArray, DateTime64(3, 'UTC'), Float64))); -- { serverError CANNOT_READ_ALL_DATA }
SELECT finalizeAggregation(CAST(unhex('0200' || 'FFFFFFFFFFFFFFFF') AS AggregateFunction(timeSeriesGroupArray, DateTime64(3, 'UTC'), Float64))); -- { serverError CANNOT_READ_ALL_DATA }

-- A state with more samples than one chunk holds, so it is read as several chunks.
SELECT length(finalizeAggregation(CAST(CAST(state AS String) AS AggregateFunction(timeSeriesGroupArray, DateTime64(3, 'UTC'), Float64))))
FROM (SELECT timeSeriesGroupArrayState(toDateTime64(number, 3, 'UTC'), number::Float64) AS state FROM numbers(10000));

-- The functions that keep raw samples, such as `timeSeriesChangesToGrid`, store the number of samples too.
SELECT length(finalizeAggregation(CAST(state AS AggregateFunction(timeSeriesChangesToGrid(10, 120, 10, 70), UInt32, Float64))))
FROM (SELECT CAST(timeSeriesChangesToGridState(10, 120, 10, 70)(toUInt32(55), toFloat64(1)) AS String) AS state);

-- The same state with its number of samples (the 8 bytes after the format version and the bucket count) replaced with a huge value.
SELECT length(finalizeAggregation(CAST(substring(state, 1, 10) || unhex('FFFFFFFFFFFFFFFF') || substring(state, 19) AS AggregateFunction(timeSeriesChangesToGrid(10, 120, 10, 70), UInt32, Float64))))
FROM (SELECT CAST(timeSeriesChangesToGridState(10, 120, 10, 70)(toUInt32(55), toFloat64(1)) AS String) AS state); -- { serverError CANNOT_READ_ALL_DATA }

-- The functions that keep a map of buckets, such as `timeSeriesLastToGrid`, store the number of buckets. It is only checked
-- against the bucket count derived from the function parameters, and a huge window makes that count enormous, so the buckets
-- must not be reserved before they are read. The memory limit keeps a state claiming all of them from silently allocating gigabytes.
SELECT length(finalizeAggregation(CAST(substring(state, 1, 10) || substring(state, 3, 8) AS AggregateFunction(timeSeriesLastToGrid(2147483648, 2147483649, 1, 2147483647), UInt32, Float64))))
FROM (SELECT CAST(timeSeriesLastToGridState(2147483648, 2147483649, 1, 2147483647)(toUInt32(2147483648), toFloat64(1)) AS String) AS state)
SETTINGS max_memory_usage = 1073741824; -- { serverError CANNOT_READ_ALL_DATA }
