-- `initializeAggregation` creates no states for an empty input, so a state that is too large fails only with rows.
SELECT initializeAggregation('countResampleIfResample(0, 1048576, 1, 0, 131073, 1)', number, toUInt8(1), number) FROM numbers(0);
SELECT initializeAggregation('countResampleIfResample(0, 1048576, 1, 0, 131073, 1)', number, toUInt8(1), number) FROM numbers(1); -- { serverError ARGUMENT_OUT_OF_BOUND }
SELECT finalizeAggregation(initializeAggregation('sumState', number)) FROM numbers(3);
