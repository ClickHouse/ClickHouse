#pragma once

#include <numeric>
#include <algorithm>
#include <utility>

#include <base/arithmeticOverflow.h>
#include <base/sort.h>

#include <Columns/IColumn.h>
#include <Common/ArenaAllocator.h>
#include <Common/Exception.h>
#include <Common/FieldVisitorConvertToNumber.h>
#include <Common/iota.h>
#include <Core/Field.h>
#include <DataTypes/IDataType.h>

#include <IO/ReadHelpers.h>
#include <Common/VectorWithMemoryTracking.h>


namespace DB
{
struct Settings;

namespace ErrorCodes
{
    extern const int TOO_LARGE_ARRAY_SIZE;
    extern const int CANNOT_READ_ALL_DATA;
    extern const int INCORRECT_DATA;
    extern const int BAD_ARGUMENTS;
}

/// Test all bits of integer indices while preserving the existing conversion for fractional indices.
class SampleIndexReader
{
    const bool is_integer;

public:
    explicit SampleIndexReader(const DataTypePtr & type) : is_integer(isInteger(type))
    {
    }

    bool isSecondSample(const IColumn & column, size_t row) const
    {
        return is_integer ? column.getBool(row) : column.getUInt(row) != 0;
    }
};

/// Reads a numeric parameter of a statistical test, such as a population variance or a confidence level.
/// Integer and decimal literals are converted, so `meanZTest(1, 1, 0.95)` works like `meanZTest(1., 1., 0.95)`.
inline Float64 getStatisticalTestParameter(
    const Array & params, size_t index, std::string_view function_name, std::string_view parameter_name)
{
    const Field & param = params.at(index);
    switch (param.getType())
    {
        case Field::Types::UInt64:
        case Field::Types::Int64:
        case Field::Types::UInt128:
        case Field::Types::Int128:
        case Field::Types::UInt256:
        case Field::Types::Int256:
        case Field::Types::UInt512:
        case Field::Types::Int512:
        case Field::Types::Float64:
        case Field::Types::Decimal32:
        case Field::Types::Decimal64:
        case Field::Types::Decimal128:
        case Field::Types::Decimal256:
        case Field::Types::Decimal512:
            return applyVisitor(FieldVisitorConvertToNumber<Float64>(), param);
        default:
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Parameter {} of aggregate function {} must be a number, got {}", parameter_name, function_name, param.getTypeName());
    }
}

/// Matches the `largestTriangleThreeBuckets` contract (its `MAX_ARRAY_SIZE`), so no state readable today is rejected.
static constexpr size_t MAX_STATISTICS_STATE_SIZE = 1ULL << 30;

/// Because ranks are adjusted, we have to store each of them in Float type.
using RanksArray = VectorWithMemoryTracking<Float64>;

template <typename Values>
std::pair<RanksArray, Float64> computeRanksAndTieCorrection(const Values & values)
{
    const size_t size = values.size();
    /// Save initial positions, than sort indices according to the values.
    VectorWithMemoryTracking<size_t> indexes(size);
    iota(indexes.data(), indexes.size(), size_t(0));
    std::sort(indexes.begin(), indexes.end(),
        [&] (size_t lhs, size_t rhs) { return values[lhs] < values[rhs]; });

    size_t left = 0;
    Float64 tie_numenator = 0;
    RanksArray out(size);
    while (left < size)
    {
        size_t right = left;
        while (right < size && values[indexes[left]] == values[indexes[right]])
            ++right;
        auto adjusted = (static_cast<Float64>(left) + static_cast<Float64>(right) + 1.) / 2.;
        auto count_equal = right - left;

        tie_numenator += std::pow(count_equal, 3) - static_cast<Float64>(count_equal);
        for (size_t iter = left; iter < right; ++iter)
            out[indexes[iter]] = adjusted;
        left = right;
    }

    // Protect against division by zero if all values are identical
    Float64 tie_correction = 1.0;
    if (size > 1)
    {
        tie_correction = 1 - (tie_numenator / (std::pow(size, 3) - static_cast<Float64>(size)));
    }

    return {out, tie_correction};
}


template <typename X, typename Y>
struct StatisticalSample
{
    using AllocatorXSample = MixedAlignedArenaAllocator<alignof(X), 4096>;
    using SampleX = PODArray<X, 32, AllocatorXSample>;

    using AllocatorYSample = MixedAlignedArenaAllocator<alignof(Y), 4096>;
    using SampleY = PODArray<Y, 32, AllocatorYSample>;

    SampleX x{};
    SampleY y{};
    size_t size_x{0};
    size_t size_y{0};

    void addX(X value, Arena * arena)
    {
        if (isNaN(value))
            return;

        ++size_x;
        x.push_back(value, arena);
    }

    void addY(Y value, Arena * arena)
    {
        if (isNaN(value))
            return;

        ++size_y;
        y.push_back(value, arena);
    }

    void merge(const StatisticalSample & rhs, Arena * arena)
    {
        size_x += rhs.size_x;
        size_y += rhs.size_y;
        x.insert(rhs.x.begin(), rhs.x.end(), arena);
        y.insert(rhs.y.begin(), rhs.y.end(), arena);
    }

    void write(WriteBuffer & buf) const
    {
        writeVarUInt(size_x, buf);
        writeVarUInt(size_y, buf);
        buf.write(reinterpret_cast<const char *>(x.data()), size_x * sizeof(x[0]));
        buf.write(reinterpret_cast<const char *>(y.data()), size_y * sizeof(y[0]));
    }

    /// Grows `sample` by what the buffer already holds; `MixedAlignedArenaAllocator` reallocates and frees for real at these sizes.
    template <typename Sample>
    static void readSample(Sample & sample, size_t count, ReadBuffer & buf, Arena * arena)
    {
        using Element = typename Sample::value_type;

        size_t bytes = 0;
        if (common::mulOverflow(count, sizeof(Element), bytes))
            throw Exception(ErrorCodes::TOO_LARGE_ARRAY_SIZE,
                "Too large array size in aggregate function state (maximum: {})", MAX_STATISTICS_STATE_SIZE);

        sample.clear();
        while (sample.size() < count)
        {
            if (buf.eof())
                throw Exception(ErrorCodes::CANNOT_READ_ALL_DATA,
                    "Cannot read all data. Bytes read: {}. Bytes expected: {}.", sample.size() * sizeof(Element), bytes);

            const size_t done = sample.size();
            const size_t batch = std::min(count - done, std::max<size_t>(1, buf.available() / sizeof(Element)));
            sample.resize(done + batch, arena);
            buf.readStrict(reinterpret_cast<char *>(sample.data() + done), batch * sizeof(Element));
        }
    }

    void read(ReadBuffer & buf, Arena * arena)
    {
        readVarUInt(size_x, buf);
        readVarUInt(size_y, buf);
        if (size_x > MAX_STATISTICS_STATE_SIZE || size_y > MAX_STATISTICS_STATE_SIZE)
            throw Exception(ErrorCodes::TOO_LARGE_ARRAY_SIZE,
                "Too large array size in aggregate function state (maximum: {})", MAX_STATISTICS_STATE_SIZE);
        readSample(x, size_x, buf, arena);
        readSample(y, size_y, buf, arena);

        /// `addX` and `addY` never store NaN, and the ranks rely on it: a NaN is not equal to itself.
        auto is_nan = [](auto value) { return isNaN(value); };
        if (std::any_of(x.begin(), x.end(), is_nan) || std::any_of(y.begin(), y.end(), is_nan))
            throw Exception(ErrorCodes::INCORRECT_DATA, "NaN in a statistical aggregate function state, which aggregation never stores");
    }
};

}
