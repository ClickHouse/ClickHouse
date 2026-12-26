#include <AggregateFunctions/AggregateFunctionQuantile.h>
#include <base/arithmeticOverflow.h>
#include <AggregateFunctions/AggregateFunctionFactory.h>
#include <AggregateFunctions/Helpers.h>
#include <DataTypes/DataTypeDate.h>
#include <DataTypes/DataTypeDateTime.h>
#include <Core/Field.h>
#include <cmath>
#include <Common/NaNUtils.h>
#include <Common/RadixSort.h>
#include <IO/WriteBuffer.h>
#include <IO/ReadBuffer.h>
#include <IO/WriteHelpers.h>
#include <IO/ReadHelpers.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
    extern const int ILLEGAL_TYPE_OF_ARGUMENT;
    extern const int INCORRECT_DATA;
    extern const int LOGICAL_ERROR;
    extern const int NOT_IMPLEMENTED;
    extern const int TOO_LARGE_ARRAY_SIZE;
}

namespace
{

template <typename T>
class ApproxSampler
{
public:
    struct Stats
    {
        T value{};     // The sampled value
        Int64 g{};     // The minimum rank jump from the previous value's minimum rank
        Int64 delta{}; // The maximum span of the rank

        Stats() = default;
        Stats(T value_, Int64 g_, Int64 delta_) : value(value_), g(g_), delta(delta_) { }
    };

    struct QueryResult
    {
        size_t index;
        Int64 rank;
        T value;

        QueryResult(size_t index_, Int64 rank_, T value_) : index(index_), rank(rank_), value(value_) { }
    };

    ApproxSampler() = default;

    ApproxSampler(const ApproxSampler & other)
        : relative_error(other.relative_error)
        , compress_threshold(other.compress_threshold)
        , count(other.count)
        , compressed(other.compressed)
        , sampled(other.sampled.begin(), other.sampled.end())
        , backup_sampled(other.backup_sampled.begin(), other.backup_sampled.end())
        , head_sampled(other.head_sampled.begin(), other.head_sampled.end())
    {
    }

    explicit ApproxSampler(double relative_error_)
        : relative_error(relative_error_), compress_threshold(default_compress_threshold), count(0), compressed(false)
    {
    }

    [[nodiscard]] bool isCompressed() const { return compressed; }
    void setCompressed() { compressed = true; }

    void insert(T x)
    {
        head_sampled.push_back(x);
        compressed = false;
        if (head_sampled.size() >= default_head_size)
        {
            withHeadBufferInserted();
            if (sampled.size() >= compress_threshold)
                compress();
        }
    }

    void query(const Float64 * percentiles, const size_t * indices, size_t size, T * result) const
    {
        if (!head_sampled.empty())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot operate on an uncompressed summary, call compress() first");

        if (sampled.empty())
        {
            for (size_t i = 0; i < size; ++i)
                result[i] = T();
            return;
        }

        Int64 current_max = std::numeric_limits<Int64>::min();
        for (const auto & stats : sampled)
            current_max = std::max(stats.delta + stats.g, current_max);
        Int64 target_error = current_max / 2;

        size_t index = 0;
        auto min_rank = sampled[0].g;
        for (size_t i = 0; i < size; ++i)
        {
            double percentile = percentiles[indices[i]];
            if (percentile <= relative_error)
            {
                result[indices[i]] = sampled.front().value;
            }
            else if (percentile >= 1 - relative_error)
            {
                result[indices[i]] = sampled.back().value;
            }
            else
            {
                QueryResult res = findApproxQuantile(index, min_rank, static_cast<double>(target_error), percentile);
                index = res.index;
                min_rank = res.rank;
                result[indices[i]] = res.value;
            }
        }
    }

    void compress()
    {
        if (compressed)
            return;

        withHeadBufferInserted();

        doCompress(2 * relative_error * static_cast<double>(count));
        compressed = true;
    }


    void merge(const ApproxSampler & other)
    {
        if (other.count == 0)
            return;

        /// Only deserialized states can come close to the bound, see `read`.
        if (count + other.count > max_count)
            throw Exception(ErrorCodes::INCORRECT_DATA, "Too large count {} of merged quantileGK states", count + other.count);

        /// NOLINTBEGIN(readability-else-after-return)
        if (count == 0)
        {
            compress_threshold = other.compress_threshold;
            relative_error = other.relative_error;
            count = other.count;
            compressed = other.compressed;

            sampled.resize_exact(other.sampled.size());
            memcpy(sampled.data(), other.sampled.data(), sizeof(Stats) * other.sampled.size());
            return;
        }
        else
        {
            // Merge the two buffers.
            // The GK algorithm is a bit unclear about it, but we need to adjust the statistics during the
            // merging. The main idea is that samples that come from one side will suffer from the lack of
            // precision of the other.
            // As a concrete example, take two QuantileSummaries whose samples (value, g, delta) are:
            // `a = [(0, 1, 0), (20, 99, 0)]` and `b = [(10, 1, 0), (30, 49, 0)]`
            // This means `a` has 100 values, whose minimum is 0 and maximum is 20,
            // while `b` has 50 values, between 10 and 30.
            // The resulting samples of the merge will be:
            // a+b = [(0, 1, 0), (10, 1, ??), (20, 99, ??), (30, 49, 0)]
            // The values of `g` do not change, as they represent the minimum number of values between two
            // consecutive samples. The values of `delta` should be adjusted, however.
            // Take the case of the sample `10` from `b`. In the original stream, it could have appeared
            // right after `0` (as expressed by `g=1`) or right before `20`, so `delta=99+0-1=98`.
            // In the GK algorithm's style of working in terms of maximum bounds, one can observe that the
            // maximum additional uncertainty over samples coming from `b` is `max(g_a + delta_a) =
            // floor(2 * eps_a * n_a)`. Likewise, additional uncertainty over samples from `a` is
            // `floor(2 * eps_b * n_b)`.
            // Only samples that interleave the other side are affected. That means that samples from
            // one side that are lesser (or greater) than all samples from the other side are just copied
            // unmodified.
            // If the merging instances have different `relativeError`, the resulting instance will carry
            // the largest one: `eps_ab = max(eps_a, eps_b)`.
            // The main invariant of the GK algorithm is kept:
            // `max(g_ab + delta_ab) <= floor(2 * eps_ab * (n_a + n_b))` since
            // `max(g_ab + delta_ab) <= floor(2 * eps_a * n_a) + floor(2 * eps_b * n_b)`
            // Finally, one can see how the `insert(x)` operation can be expressed as `merge([(x, 1, 0])`
            compress();

            backup_sampled.clear();
            backup_sampled.reserve_exact(sampled.size() + other.sampled.size());
            double merged_relative_error = std::max(relative_error, other.relative_error);
            size_t merged_count = count + other.count;
            Int64 additional_self_delta = static_cast<Int64>(std::floor(2 * other.relative_error * static_cast<double>(other.count)));
            Int64 additional_other_delta = static_cast<Int64>(std::floor(2 * relative_error * static_cast<double>(count)));

            // Do a merge of two sorted lists until one of the lists is fully consumed
            size_t self_idx = 0;
            size_t other_idx = 0;
            while (self_idx < sampled.size() && other_idx < other.sampled.size())
            {
                const Stats & self_sample = sampled[self_idx];
                const Stats & other_sample = other.sampled[other_idx];

                // Detect next sample
                Stats next_sample{};
                Int64 additional_delta = 0;
                if (self_sample.value < other_sample.value)
                {
                    ++self_idx;
                    next_sample = self_sample;
                    additional_delta = other_idx > 0 ? additional_self_delta : 0;
                }
                else
                {
                    ++other_idx;
                    next_sample = other_sample;
                    additional_delta = self_idx > 0 ? additional_other_delta : 0;
                }

                // Insert it
                next_sample.delta += additional_delta;
                backup_sampled.emplace_back(std::move(next_sample));
            }

            // Copy the remaining samples from the other list
            // (by construction, at most one `while` loop will run)
            while (self_idx < sampled.size())
            {
                backup_sampled.emplace_back(sampled[self_idx]);
                ++self_idx;
            }
            while (other_idx < other.sampled.size())
            {
                backup_sampled.emplace_back(other.sampled[other_idx]);
                ++other_idx;
            }

            std::swap(sampled, backup_sampled);
            relative_error = merged_relative_error;
            count = merged_count;
            compress_threshold = other.compress_threshold;

            doCompress(2 * merged_relative_error * static_cast<double>(merged_count));
            compressed = true;
        }
        /// NOLINTEND(readability-else-after-return)
    }

    void write(WriteBuffer & buf) const
    {
        writeBinaryLittleEndian(compress_threshold, buf);
        writeBinaryLittleEndian(relative_error, buf);
        writeBinaryLittleEndian(count, buf);
        writeBinaryLittleEndian(sampled.size(), buf);

        for (const auto & stats : sampled)
        {
            writeBinaryLittleEndian(stats.value, buf);
            writeBinaryLittleEndian(stats.g, buf);
            writeBinaryLittleEndian(stats.delta, buf);
        }
    }

    /// No real data comes close to this count, which bounds every rank by a small multiple of it.
    static constexpr size_t max_count = size_t(1) << 60;

    void read(ReadBuffer & buf)
    {
        readBinaryLittleEndian(compress_threshold, buf);
        if (compress_threshold != default_compress_threshold)
            throw Exception(
                ErrorCodes::INCORRECT_DATA,
                "The compress threshold {} isn't the expected one {}",
                compress_threshold,
                default_compress_threshold);

        readBinaryLittleEndian(relative_error, buf);
        readBinaryLittleEndian(count, buf);
        /// The relative error is `1 / accuracy` for a positive accuracy, and the ranks below are sums of counts: keeping
        /// them in these bounds keeps the rank arithmetic of `merge`, `compress` and `query` within `Int64`.
        if (!(relative_error > 0 && relative_error <= 1))
            throw Exception(ErrorCodes::INCORRECT_DATA, "Invalid relative error {} in quantileGK deserialization", relative_error);
        if (count > max_count)
            throw Exception(ErrorCodes::INCORRECT_DATA, "Too large count {} in quantileGK deserialization", count);

        size_t sampled_len = 0;
        readBinaryLittleEndian(sampled_len, buf);
        /// The constant is arbitrary (matches `windowFunnel`).
        if (sampled_len > 100'000'000)
            throw Exception(ErrorCodes::TOO_LARGE_ARRAY_SIZE,
                "Too large array size ({}) in quantileGK deserialization", sampled_len);

        static constexpr size_t serialized_stats_size = sizeof(T) + sizeof(Int64) + sizeof(Int64);
        sampled.clear();
        /// The loop appends, so reserving is only an optimization: derive it from payload that arrived.
        sampled.reserve_exact(std::min(sampled_len, buf.available() / serialized_stats_size));

        UInt64 sum_of_g = 0;
        UInt64 nan_g = 0;
        for (size_t i = 0; i < sampled_len; ++i)
        {
            Stats stats;
            readBinaryLittleEndian(stats.value, buf);
            readBinaryLittleEndian(stats.g, buf);
            readBinaryLittleEndian(stats.delta, buf);
            /// `g` of the samples sum to the count, and `delta` is at most `2 * relative_error` times the count.
            if (stats.g < 0 || stats.delta < 0 || static_cast<UInt64>(stats.delta) > 2 * count
                || common::addOverflow(sum_of_g, static_cast<UInt64>(stats.g), sum_of_g) || sum_of_g > count)
                throw Exception(ErrorCodes::INCORRECT_DATA, "Invalid ranks of a sample in quantileGK deserialization");
            /// States of older versions can hold NaN samples, which break the order `merge` and `query` rely on.
            if (isNaN(stats.value))
            {
                nan_g += stats.g;
                continue;
            }
            if (sampled.size() == sampled.capacity())
                sampled.reserve_exact(std::min(sampled_len, std::max<size_t>(2 * sampled.capacity(), 1)));
            sampled.push_back(stats);
        }
        /// Older versions could write a state with NaN whose other samples are unsorted and whose `g` sum to less than the count.
        /// `delta` is kept within the bound checked above for the corrected count, so that the state reads back.
        count = sum_of_g - nan_g;
        for (auto & stats : sampled)
            stats.delta = std::min(stats.delta, static_cast<Int64>(2 * count));
        auto by_value = [](const Stats & lhs, const Stats & rhs) { return lhs.value < rhs.value; };
        if (!std::is_sorted(sampled.begin(), sampled.end(), by_value))
            ::stableSort(sampled.begin(), sampled.end(), by_value);
        /// A valid state holds the capacity it serialized, whatever the payload arrived in.
        chassert(sampled.capacity() <= sampled_len);
    }

private:
    [[nodiscard]] QueryResult findApproxQuantile(size_t index, Int64 min_rank_at_index, double target_error, double percentile) const
    {
        Stats curr_sample = sampled[index];
        Int64 rank = static_cast<Int64>(std::ceil(percentile * static_cast<Float64>(count)));
        size_t i = index;
        Int64 min_rank = min_rank_at_index;
        while (i < sampled.size() - 1)
        {
            Int64 max_rank = min_rank + curr_sample.delta;
            if (static_cast<double>(max_rank) - target_error <= static_cast<double>(rank)
                && static_cast<double>(rank) <= static_cast<double>(min_rank) + target_error)
                return {i, min_rank, curr_sample.value};

            ++i;
            curr_sample = sampled[i];
            min_rank += curr_sample.g;
        }
        return {sampled.size() - 1, 0, sampled.back().value};
    }

    void withHeadBufferInserted()
    {
        if (head_sampled.empty())
            return;

        bool use_radix_sort = head_sampled.size() >= 256 && (is_arithmetic_v<T> && !is_big_int_v<T>);
        if (use_radix_sort)
            RadixSort<RadixSortNumTraits<T>>::executeLSD(head_sampled.data(), head_sampled.size());
        else if constexpr (std::is_floating_point_v<T>)
        {
            /// `-0` and `0` are equal under `<` but are written differently: order them as the radix sort does.
            ::sort(head_sampled.begin(), head_sampled.end(),
                [](T l, T r) { return l < r || (l == r && std::signbit(l) && !std::signbit(r)); });
        }
        else
            ::sort(head_sampled.begin(), head_sampled.end());

        backup_sampled.clear();
        backup_sampled.reserve_exact(sampled.size() + head_sampled.size());

        size_t sample_idx = 0;
        size_t ops_idx = 0;
        size_t current_count = count;
        for (; ops_idx < head_sampled.size(); ++ops_idx)
        {
            T current_sample = head_sampled[ops_idx];

            // Add all the samples before the next observation.
            while (sample_idx < sampled.size() && sampled[sample_idx].value <= current_sample)
            {
                backup_sampled.emplace_back(sampled[sample_idx]);
                ++sample_idx;
            }

            // If it is the first one to insert, of if it is the last one
            ++current_count;
            Int64 delta = 0;
            if (backup_sampled.empty() || (sample_idx == sampled.size() && ops_idx == (head_sampled.size() - 1)))
                delta = 0;
            else
                delta = static_cast<Int64>(std::floor(2 * relative_error * static_cast<double>(current_count)));

            backup_sampled.emplace_back(current_sample, 1, delta);
        }

        // Add all the remaining existing samples
        for (; sample_idx < sampled.size(); ++sample_idx)
            backup_sampled.emplace_back(sampled[sample_idx]);

        std::swap(sampled, backup_sampled);
        head_sampled.clear();
        count = current_count;
    }


    void doCompress(double merge_threshold)
    {
        if (sampled.empty())
            return;

        backup_sampled.clear();
        // Start for the last element, which is always part of the set.
        // The head contains the current new head, that may be merged with the current element.
        Stats head = sampled.back();
        ssize_t i = static_cast<ssize_t>(sampled.size()) - 2;

        // Do not compress the last element
        while (i >= 1)
        {
            // The current sample:
            const auto & sample1 = sampled[i];
            // Do we need to compress?
            if (static_cast<double>(sample1.g + head.g + head.delta) < merge_threshold)
            {
                // Do not insert yet, just merge the current element into the head.
                head.g += sample1.g;
            }
            else
            {
                // Prepend the current head, and keep the current sample as target for merging.
                backup_sampled.push_back(head);
                head = sample1;
            }
            --i;
        }

        backup_sampled.push_back(head);
        // If necessary, add the minimum element:
        auto curr_head = sampled.front();

        // don't add the minimum element if `currentSamples` has only one element (both `currHead` and
        // `head` point to the same element)
        if (curr_head.value <= head.value && sampled.size() > 1)
            backup_sampled.emplace_back(sampled.front());

        std::reverse(backup_sampled.begin(), backup_sampled.end());
        std::swap(sampled, backup_sampled);
    }

    double relative_error{};
    size_t compress_threshold{};
    size_t count{};
    bool compressed{};

    PaddedPODArray<Stats> sampled;
    PaddedPODArray<Stats> backup_sampled;
    PaddedPODArray<T> head_sampled;

    static constexpr size_t default_compress_threshold = 10000;
    static constexpr size_t default_head_size = 50000;
};

template <typename Value>
class QuantileGK
{
private:
    using Data = ApproxSampler<Value>;
    Data data;

public:
    QuantileGK() = default;

    explicit QuantileGK(size_t accuracy) : data(1.0 / static_cast<double>(accuracy)) { }

    void add(const Value & x)
    {
        /// We must skip NaNs as they are not compatible with comparison sorting.
        if (!isNaN(x))
            data.insert(x);
    }

    template <typename Weight>
    void add(const Value &, const Weight &)
    {
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Method add with weight is not implemented for GKSampler");
    }

    void merge(const QuantileGK & rhs)
    {
        if (!data.isCompressed())
            data.compress();

        if (rhs.data.isCompressed())
            data.merge(rhs.data);
        else
        {
            /// We can't modify rhs, so copy it and compress
            Data rhs_data_copy(rhs.data);
            rhs_data_copy.compress();
            data.merge(rhs_data_copy);
        }
    }

    void serialize(WriteBuffer & buf) const
    {
        if (data.isCompressed())
            data.write(buf);
        else
        {
            /// We can't modify rhs, so copy it and compress
            Data data_copy(data);
            data_copy.compress();
            data_copy.write(buf);
        }
    }

    void deserialize(ReadBuffer & buf)
    {
        data.read(buf);
        /// Serialized data is always compressed
        data.setCompressed();
    }

    /// Get the value of the `level` quantile. The level must be between 0 and 1.
    Value get(Float64 level)
    {
        if (!data.isCompressed())
            data.compress();

        Value res{};
        size_t indice = 0;
        data.query(&level, &indice, 1, &res);
        return res;
    }

    /// Get the `size` values of `levels` quantiles. Write `size` results starting with `result` address.
    /// indices - an array of index levels such that the corresponding elements will go in ascending order.
    void getMany(const Float64 * levels, const size_t * indices, size_t size, Value * result)
    {
        if (!data.isCompressed())
            data.compress();

        data.query(levels, indices, size, result);
    }

    Float64 getFloat64(Float64 /*level*/)
    {
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Method getFloat64 is not implemented for GKSampler");
    }

    void getManyFloat(const Float64 * /*levels*/, const size_t * /*indices*/, size_t /*size*/, Float64 * /*result*/)
    {
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Method getManyFloat is not implemented for GKSampler");
    }
};

template <typename Value, bool _> using FuncQuantileGK = AggregateFunctionQuantileCreator<Value, QuantileGK<Value>, NameQuantileGK, void, void, false, true>;
template <typename Value, bool _> using FuncQuantilesGK = AggregateFunctionQuantileCreator<Value, QuantileGK<Value>, NameQuantilesGK, void, void, true, true>;

template <template <typename, bool> class Function>
AggregateFunctionPtr createAggregateFunctionQuantile(
    const std::string & name, const DataTypes & argument_types, const Array & params, const Settings *)
{
    if (argument_types.empty())
        throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH, "Aggregate function {} requires at least one argument", name);

    const DataTypePtr & argument_type = argument_types[0];
    WhichDataType which(argument_type);

#define DISPATCH(TYPE) \
    if (which.idx == TypeIndex::TYPE) \
        return Function<TYPE, true>::create(argument_types, params);
    FOR_BASIC_NUMERIC_TYPES(DISPATCH)
#undef DISPATCH

    if (which.idx == TypeIndex::Date) return Function<DataTypeDate::FieldType, false>::create(argument_types, params);
    if (which.idx == TypeIndex::DateTime) return Function<DataTypeDateTime::FieldType, false>::create(argument_types, params);

    if (which.idx == TypeIndex::Decimal32) return Function<Decimal32, false>::create(argument_types, params);
    if (which.idx == TypeIndex::Decimal64) return Function<Decimal64, false>::create(argument_types, params);
    if (which.idx == TypeIndex::Decimal128) return Function<Decimal128, false>::create(argument_types, params);
    if (which.idx == TypeIndex::Decimal256) return Function<Decimal256, false>::create(argument_types, params);
    if (which.idx == TypeIndex::Decimal512) return Function<Decimal512, false>::create(argument_types, params);
    if (which.idx == TypeIndex::DateTime64) return Function<DateTime64, false>::create(argument_types, params);

    if (which.idx == TypeIndex::Int128) return Function<Int128, true>::create(argument_types, params);
    if (which.idx == TypeIndex::UInt128) return Function<UInt128, true>::create(argument_types, params);
    if (which.idx == TypeIndex::Int256) return Function<Int256, true>::create(argument_types, params);
    if (which.idx == TypeIndex::UInt256) return Function<UInt256, true>::create(argument_types, params);
    if (which.idx == TypeIndex::Int512) return Function<Int512, true>::create(argument_types, params);
    if (which.idx == TypeIndex::UInt512) return Function<UInt512, true>::create(argument_types, params);

    throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "Illegal type {} of argument for aggregate function {}",
                    argument_type->getName(), name);
}

}

void registerAggregateFunctionsQuantileApprox(AggregateFunctionFactory & factory);
void registerAggregateFunctionsQuantileApprox(AggregateFunctionFactory & factory)
{
    /// For aggregate functions returning array we cannot return NULL on empty set.
    AggregateFunctionProperties properties = { .returns_default_when_only_null = true, .is_order_dependent = true, .variant_arguments_conversion = VariantArgumentsConversion::All };

    /// The Greenwald-Khanna sketch compresses its tuple list while values arrive, so the rank bounds
    /// it retains depend on the order they arrive in.
    AggregateFunctionProperties properties_single = { .is_order_dependent = true, .variant_arguments_conversion = VariantArgumentsConversion::All };

    FunctionDocumentation::Description description = R"(
Computes the [`quantile`](https://en.wikipedia.org/wiki/Quantile) of a numeric data sequence using the [Greenwald-Khanna](http://infolab.stanford.edu/~datar/courses/cs361a/papers/quantiles.pdf) algorithm.

The Greenwald-Khanna algorithm is an algorithm used to compute quantiles on a stream of data in a highly efficient manner.
It was introduced by Michael Greenwald and Sanjeev Khanna in 2001.
It is widely used in databases and big data systems where computing accurate quantiles on a large stream of data in real-time is necessary.
The algorithm is highly efficient, taking only O(log n) space and O(log log n) time per item (where n is the size of the input).
It is also highly accurate, providing an approximate quantile value with high probability.

`quantileGK` is different from other quantile functions in ClickHouse, because it enables user to control the accuracy of the approximate quantile result.
    )";
    FunctionDocumentation::Syntax syntax = R"(
quantileGK(accuracy, level)(expr)
    )";
    FunctionDocumentation::Arguments arguments = {
        {"expr", "Expression over the column values resulting in numeric data types, `Date`, `DateTime` or `DateTime64`.", {"(U)Int*", "Int128", "UInt128", "Int256", "UInt256", "Float*", "Decimal*", "Date", "DateTime", "DateTime64"}}
    };
    FunctionDocumentation::Parameters parameters = {
        {"accuracy", "Accuracy of quantile. Constant positive integer. Larger accuracy value means less error. For example, if the accuracy argument is set to 100, the computed quantile will have an error no greater than 1% with high probability. There is a trade-off between the accuracy of the computed quantiles and the computational complexity of the algorithm. A larger accuracy requires more memory and computational resources to compute the quantile accurately, while a smaller accuracy argument allows for a faster and more memory-efficient computation but with a slightly lower accuracy.", {"UInt*"}},
        {"level", "Optional. Level of quantile. Constant floating-point number from 0 to 1. Default value: 0.5. At `level=0.5` the function calculates median.", {"Float*"}}
    };
    FunctionDocumentation::ReturnedValue returned_value = {"Returns the quantile of the specified level and accuracy. For numeric data types the output format matches the input format.", {"(U)Int*", "Int128", "UInt128", "Int256", "UInt256", "Float*", "Decimal*", "Date", "DateTime", "DateTime64"}};
    FunctionDocumentation::Examples examples = {
    {
        "Computing quantile with different accuracy levels",
        R"(
SELECT quantileGK(1, 0.25)(number + 1) FROM numbers(1000);
        )",
        R"(
┌─quantileGK(1, 0.25)(plus(number, 1))─┐
│                                    1 │
└──────────────────────────────────────┘
        )"
    },
    {
        "Higher accuracy quantile",
        R"(
SELECT quantileGK(100, 0.25)(number + 1) FROM numbers(1000);
        )",
        R"(
┌─quantileGK(100, 0.25)(plus(number, 1))─┐
│                                    251 │
└────────────────────────────────────────┘
        )"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in = {23, 4};
    FunctionDocumentation::Category category = FunctionDocumentation::Category::AggregateFunction;
    FunctionDocumentation documentation = {description, syntax, arguments, parameters, returned_value, examples, introduced_in, category};

    factory.registerFunction(NameQuantileGK::name, {createAggregateFunctionQuantile<FuncQuantileGK>, documentation, properties_single});

    FunctionDocumentation::Description description_quantiles = R"(
Computes multiple [quantiles](https://en.wikipedia.org/wiki/Quantile) of a numeric data sequence at different levels simultaneously using the [Greenwald-Khanna](http://infolab.stanford.edu/~datar/courses/cs361a/papers/quantiles.pdf) algorithm.

This function works similarly with [`quantileGK`](/reference/functions/aggregate-functions/quantileGK) but allows computing multiple quantile levels in a single pass, which is more efficient than calling individual quantile functions.

The Greenwald-Khanna algorithm is an algorithm used to compute quantiles on a stream of data in a highly efficient manner.
It was introduced by Michael Greenwald and Sanjeev Khanna in 2001.
The algorithm is highly efficient, taking only O(log n) space and O(log log n) time per item (where n is the size of the input).
It is also highly accurate, providing approximate quantile values with controllable accuracy.
    )";
    FunctionDocumentation::Syntax syntax_quantiles = R"(
quantilesGK(accuracy, level1, level2, ...)(expr)
    )";
    FunctionDocumentation::Arguments arguments_quantiles = {
        {"expr", "Expression over the column values resulting in numeric data types, `Date`, `DateTime` or `DateTime64`.", {"(U)Int*", "Int128", "UInt128", "Int256", "UInt256", "Float*", "Decimal*", "Date", "DateTime", "DateTime64"}}
    };
    FunctionDocumentation::Parameters parameters_quantiles = {
        {"accuracy", "Accuracy of quantiles. Constant positive integer. Larger accuracy value means less error. For example, if the accuracy argument is set to 100, the computed quantiles will have an error no greater than 1% with high probability. There is a trade-off between the accuracy of the computed quantiles and the computational complexity of the algorithm.", {"UInt*"}},
        {"level", "Levels of quantiles. One or more constant floating-point numbers from 0 to 1.", {"Float*"}}
    };
    FunctionDocumentation::ReturnedValue returned_value_quantiles = {"Array of quantiles of the specified levels in the same order as the levels were specified. For numeric data types the output format matches the input format.", {"Array((U)Int*)", "Array(Int128)", "Array(UInt128)", "Array(Int256)", "Array(UInt256)", "Array(Float*)", "Array(Decimal*)", "Array(Date)", "Array(DateTime)", "Array(DateTime64)"}};
    FunctionDocumentation::Examples examples_quantiles = {
    {
        "Computing multiple quantiles with GK algorithm",
        R"(
SELECT quantilesGK(1, 0.25, 0.5, 0.75)(number + 1) FROM numbers(1000);
        )",
        R"(
┌─quantilesGK(1, 0.25, 0.5, 0.75)(plus(number, 1))─┐
│ [1,1,1]                                          │
└──────────────────────────────────────────────────┘
        )"
    },
    {
        "Higher accuracy quantiles",
        R"(
SELECT quantilesGK(100, 0.25, 0.5, 0.75)(number + 1) FROM numbers(1000);
        )",
        R"(
┌─quantilesGK(100, 0.25, 0.5, 0.75)(plus(number, 1))─┐
│ [251,498,741]                                      │
└────────────────────────────────────────────────────┘
        )"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in_quantiles = {23, 4};
    FunctionDocumentation::Category category_quantiles = FunctionDocumentation::Category::AggregateFunction;
    FunctionDocumentation documentation_quantiles = {description_quantiles, syntax_quantiles, arguments_quantiles, parameters_quantiles, returned_value_quantiles, examples_quantiles, introduced_in_quantiles, category_quantiles};

    factory.registerFunction(NameQuantilesGK::name, {createAggregateFunctionQuantile<FuncQuantilesGK>, documentation_quantiles, properties});

    /// 'median' is an alias for 'quantile'
    factory.registerAlias("medianGK", NameQuantileGK::name);
}

}
