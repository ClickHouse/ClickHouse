#pragma once

#include <Core/TimeSeries/TimeSeriesHistogramsColumnsView.h>

#include <span>
#include <utility>


namespace DB
{

struct TimeSeriesHistogramBucket
{
    Float64 lower = 0;
    Float64 upper = 0;
    bool lower_inclusive = false;
    bool upper_inclusive = false;
    Float64 count = 0;
};


/// The schemas and the bucket boundaries of Prometheus native histograms.
namespace TimeSeriesHistogramBuckets
{
    /// The schemas Prometheus accepts: exponential buckets of a resolution from `MIN_EXPONENTIAL_SCHEMA` to `MAX_EXPONENTIAL_SCHEMA`,
    /// or custom buckets whose upper bounds are in `custom_values`.
    inline constexpr Int8 MIN_EXPONENTIAL_SCHEMA = -4;
    inline constexpr Int8 MAX_EXPONENTIAL_SCHEMA = 8;
    inline constexpr Int8 CUSTOM_BUCKETS_SCHEMA = -53;

    constexpr bool isCustomBuckets(Int8 schema) { return schema == CUSTOM_BUCKETS_SCHEMA; }
    constexpr bool isExponential(Int8 schema) { return (schema >= MIN_EXPONENTIAL_SCHEMA) && (schema <= MAX_EXPONENTIAL_SCHEMA); }

    /// The upper bound of the positive bucket `index` of an exponential `schema`: 2^(index * 2^-schema), bit-identical to Prometheus.
    /// The lower bound of the bucket is the upper bound of `index - 1`; the negative bucket `index` mirrors them. Throws INCORRECT_DATA
    /// unless `schema` is exponential.
    Float64 getExponentialBound(Int64 index, Int8 schema);

    /// The upper bound of the custom bucket `index`: `custom_values[index]`, +Inf for the last bucket (`index` = the size of
    /// `custom_values`) and -Inf for `index` = -1, the lower bound of the first bucket, as in Prometheus. Throws
    /// INCORRECT_DATA for other indexes.
    Float64 getCustomBound(Int64 index, std::span<const Float64> custom_values);

    /// The buckets of sample `row` of `histograms` in the order Prometheus goes through all the buckets of a histogram: the negative
    /// buckets from the most negative one, the zero bucket if its count is above 0, then the positive buckets. Empty buckets are included.
    class BucketsView
    {
    public:
        BucketsView(const TimeSeriesHistogramPayloadColumnsView & histograms, size_t row);

        [[nodiscard]] size_t size() const { return num_buckets; }

        /// The count of bucket `position`, without the bounds `bucketAt` computes.
        [[nodiscard]] Float64 countAt(size_t position) const;
        [[nodiscard]] TimeSeriesHistogramBucket bucketAt(size_t position) const;

        /// The number of the stored buckets of a side, empty ones included.
        [[nodiscard]] size_t numNegativeBuckets() const { return num_negative; }
        [[nodiscard]] size_t numPositiveBuckets() const { return num_buckets - num_negative - has_zero_bucket; }

    private:
        using View = TimeSeriesHistogramPayloadColumnsView;

        /// The buckets of one side, of either flavour: the arrays of the other flavour are empty.
        struct Side
        {
            View::IntPairs int_pairs;
            View::FloatPairs float_pairs;
        };

        /// The side of bucket `position`, which is not the zero bucket, and the number of its pair in the side.
        [[nodiscard]] std::pair<const Side &, size_t> sideAndPair(size_t position) const;

        const Int8 schema;
        const Float64 zero_threshold;
        const Float64 zero_count;
        const std::span<const Float64> custom_values;
        const bool is_float;
        const Side negative;
        const Side positive;
        const size_t num_negative;
        const bool has_zero_bucket;
        const size_t num_buckets;
    };

    /// Calls `callback(const TimeSeriesHistogramBucket &)` for every bucket of sample `row` of `histograms` in the order of `BucketsView`.
    template <typename Callback>
    void forEachBucket(const TimeSeriesHistogramPayloadColumnsView & histograms, size_t row, Callback && callback)
    {
        const BucketsView buckets{histograms, row};
        for (size_t position = 0; position != buckets.size(); ++position)
            callback(buckets.bucketAt(position));
    }
}

}
