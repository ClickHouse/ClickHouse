#pragma once

#include <Core/TimeSeries/TimeSeriesHistogramAccumulator.h>

#include <optional>


namespace DB
{

class ReadBuffer;
class WriteBuffer;

/// A sum of native histograms with Kahan-Babuska-Neumaier summation, as PromQL sums them: the sum and the compensation terms of its
/// rounding errors (see `timeSeriesKahanAdd`). The summed histograms must all have custom buckets or all exponential buckets.
class TimeSeriesFloatHistogramKahanSum
{
public:
    using View = TimeSeriesHistogramPayloadColumnsView;

    /// The sum of sample `row` of `view` alone. The samples must be float histograms (see TimeSeriesHistogramAccumulator::assign).
    TimeSeriesFloatHistogramKahanSum(const View & view, size_t row);

    /// Adds sample `row` of `view`, or the sum `other` with its compensation terms.
    void add(const View & view, size_t row);
    void add(const TimeSeriesFloatHistogramKahanSum & other);

    /// Multiplies or divides the sum and its compensation terms.
    void multiply(Float64 factor);
    void divide(Float64 divisor);

    [[nodiscard]] bool usesCustomBuckets() const;
    [[nodiscard]] bool hasOverflow() const;

    /// Writes the sum with its compensation terms added to `result`.
    void getResult(TimeSeriesHistogramAccumulator & result) const;

    void serialize(WriteBuffer & buf) const;
    [[nodiscard]] static TimeSeriesFloatHistogramKahanSum deserialize(ReadBuffer & buf);

private:
    using Compensation = TimeSeriesHistogramAccumulator::Compensation;

    TimeSeriesFloatHistogramKahanSum() = default;

    /// The compensation terms of the sum, created by the first call.
    Compensation & compensationForAddition();

    /// The sum without its compensation terms.
    TimeSeriesHistogramAccumulator value;
    /// Created by the first addition: a single histogram gets no terms added, which would turn its `-0` count or sum into `+0`.
    std::optional<Compensation> compensation;
};

}
