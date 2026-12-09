-- Every documented timestamp type of timeSeriesLastTwoSamples keeps the two most recent samples,
-- and an undocumented timestamp type is rejected.
--
-- createWithValueType (src/AggregateFunctions/TimeSeries/AggregateFunctionLast2Samples.cpp:36-77)
-- chooses the timestamp specialization of the aggregate function from the declared SQL type of its
-- first argument with a chain of type predicates, and throws ILLEGAL_TYPE_OF_ARGUMENT when none of
-- them matches. In CI only the DateTime64 and the Int16 arm of that chain are ever taken (for
-- example by 03254_last_2_samples_aggregate_function.sql), so for the eight other documented types
-- nothing checked that the chosen specialization reads the timestamp column and returns the right
-- samples, and nothing checked the rejection of a type the function does not support.
--
-- Expected behaviour: the documentation of the function (the FunctionDocumentation block in the
-- same file, published as docs/reference/functions/aggregate-functions/timeSeriesLastTwoSamples.mdx)
-- lists DateTime, DateTime64 and (U)Int* as the timestamp types, and says that the function "stores
-- only at most 2 recent samples" and returns the timestamps of those samples in the first array and
-- their values in the second one. Every statement below feeds the same three samples, timestamps
-- 1, 2 and 3 with the values 10, 20 and 30, so for every type the two most recent samples are the
-- timestamps 3 and 2 with the values 30 and 20. The two arrays are read with `.1` and `.2`, the way
-- the example of that documentation page reads them. The statements follow the order of the chain.

SET enable_time_series_aggregate_functions = 1; -- the function is in private preview

SELECT 'DateTime64', s.1, s.2 FROM (SELECT timeSeriesLastTwoSamples(toDateTime64(number, 3, 'UTC'), number * 10.0) AS s FROM numbers(1, 3));
SELECT 'UInt64', s.1, s.2 FROM (SELECT timeSeriesLastTwoSamples(number::UInt64, number * 10.0) AS s FROM numbers(1, 3));
SELECT 'Int64', s.1, s.2 FROM (SELECT timeSeriesLastTwoSamples(number::Int64, number * 10.0) AS s FROM numbers(1, 3));
SELECT 'DateTime', s.1, s.2 FROM (SELECT timeSeriesLastTwoSamples(toDateTime(number, 'UTC'), number * 10.0) AS s FROM numbers(1, 3));
SELECT 'UInt32', s.1, s.2 FROM (SELECT timeSeriesLastTwoSamples(number::UInt32, number * 10.0) AS s FROM numbers(1, 3));
SELECT 'Int32', s.1, s.2 FROM (SELECT timeSeriesLastTwoSamples(number::Int32, number * 10.0) AS s FROM numbers(1, 3));
SELECT 'UInt16', s.1, s.2 FROM (SELECT timeSeriesLastTwoSamples(number::UInt16, number * 10.0) AS s FROM numbers(1, 3));
SELECT 'Int16', s.1, s.2 FROM (SELECT timeSeriesLastTwoSamples(number::Int16, number * 10.0) AS s FROM numbers(1, 3));
SELECT 'UInt8', s.1, s.2 FROM (SELECT timeSeriesLastTwoSamples(number::UInt8, number * 10.0) AS s FROM numbers(1, 3));
SELECT 'Int8', s.1, s.2 FROM (SELECT timeSeriesLastTwoSamples(number::Int8, number * 10.0) AS s FROM numbers(1, 3));

-- A String timestamp matches no arm of the chain: the function is not created and the query fails.
SELECT timeSeriesLastTwoSamples(number::String, number * 10.0) FROM numbers(1, 3); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
