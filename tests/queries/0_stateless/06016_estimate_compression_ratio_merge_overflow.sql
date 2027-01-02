-- Merging `estimateCompressionRatio` states must throw when a size does not fit into UInt64, instead of wrapping it.

-- Sizes scaled by 2^40 still fit, and the ratio does not change.
SELECT finalizeAggregation(multiply(s, toUInt64(1099511627776))) = finalizeAggregation(multiply(s, toUInt64(1))) FROM (SELECT estimateCompressionRatioState(number) AS s FROM numbers(10));

-- Crafted states with the uncompressed sizes 2^63 and 2^63 - 1 merge to exactly 2^64 - 1.
SELECT hex(CAST(estimateCompressionRatioMergeState(CAST(h, 'AggregateFunction(estimateCompressionRatio, UInt64)')) AS String)) FROM (SELECT arrayJoin([unhex('8080808080808080800101'), unhex('FFFFFFFFFFFFFFFF7F01')]) AS h);

-- Sizes past 2^64.
SELECT finalizeAggregation(multiply(s, toUInt64(9223372036854775808))) FROM (SELECT estimateCompressionRatioState(number) AS s FROM numbers(10)); -- { serverError ARGUMENT_OUT_OF_BOUND }
SELECT finalizeAggregation(multiply(s, toUInt64(18446744073709551615))) FROM (SELECT estimateCompressionRatioState(number) AS s FROM numbers(10)); -- { serverError ARGUMENT_OUT_OF_BOUND }

-- Crafted states where only the uncompressed or only the compressed size overflows.
SELECT estimateCompressionRatioMerge(CAST(h, 'AggregateFunction(estimateCompressionRatio, UInt64)')) FROM (SELECT arrayJoin([unhex('8080808080808080800101'), unhex('8080808080808080800101')]) AS h); -- { serverError ARGUMENT_OUT_OF_BOUND }
SELECT finalizeAggregation(multiply(CAST(unhex('0180808080808080808001'), 'AggregateFunction(estimateCompressionRatio, UInt64)'), toUInt64(2))); -- { serverError ARGUMENT_OUT_OF_BOUND }
