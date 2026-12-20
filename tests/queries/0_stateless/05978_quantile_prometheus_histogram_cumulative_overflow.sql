-- Cumulative values of rows with the same bucket bound are summed; a UInt64 sum that does not fit is rejected
-- instead of wrapping around.

SELECT quantilePrometheusHistogram(b, c) FROM values('b Float64, c UInt64', (0, 3), (0, 3), (0.5, 5), (0.5, 6), (1, 7), (1, 7), (inf, 9), (inf, 10));
SELECT quantilePrometheusHistogram(b, c) FROM values('b Float64, c UInt64', (1, 9223372036854775808), (1, 9223372036854775807), (inf, 9223372036854775808), (inf, 9223372036854775807));
SELECT quantilePrometheusHistogram(b, c) FROM values('b Float64, c Float64', (1, 9223372036854775808), (1, 9223372036854775808), (inf, 9223372036854775808), (inf, 9223372036854775808));

SELECT quantilePrometheusHistogram(b, c) FROM values('b Float64, c UInt64', (1, 9223372036854775808), (1, 9223372036854775808), (inf, 9223372036854775808), (inf, 9223372036854775808)); -- { serverError ARGUMENT_OUT_OF_BOUND }
SELECT quantilesPrometheusHistogram(0.25, 0.5)(b, c) FROM values('b Float32, c UInt64', (1, 9223372036854775808), (1, 9223372036854775808), (inf, 9223372036854775808), (inf, 9223372036854775808)); -- { serverError ARGUMENT_OUT_OF_BOUND }
SELECT quantilePrometheusHistogramMerge(s) FROM
(
    SELECT quantilePrometheusHistogramState(b, c) AS s FROM values('b Float64, c UInt64', (1, 9223372036854775808), (inf, 9223372036854775808))
    UNION ALL
    SELECT quantilePrometheusHistogramState(b, c) AS s FROM values('b Float64, c UInt64', (1, 9223372036854775808), (inf, 9223372036854775808))
); -- { serverError ARGUMENT_OUT_OF_BOUND }
