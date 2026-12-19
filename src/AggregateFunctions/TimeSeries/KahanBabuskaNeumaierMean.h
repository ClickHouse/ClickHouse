#pragma once

#include <cmath>
#include <limits>

#include <base/defines.h>
#include <base/types.h>

#include <IO/WriteHelpers.h>
#include <IO/ReadHelpers.h>

#include <AggregateFunctions/TimeSeries/KahanBabuskaNeumaierSum.h>
#include <Common/Exception.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int INCORRECT_DATA;
}

/// The class calculates the mean of floating-point values whose sum may not fit into `Float64`. It keeps a compensated
/// sum while the sum is finite, and from the first addition that would make it infinite it keeps the mean instead,
/// so the mean of large values is not lost to an overflow. Prometheus calculates a mean the same way.
class KahanBabuskaNeumaierMean
{
    enum class State : UInt8
    {
        /// `accumulated` is the sum of the values.
        Sum = 0,
        /// `accumulated` is the mean of the values.
        Mean = 1,
    };

    /// The sum of the values at first, and their mean after an addition that would overflow the sum.
    KahanBabuskaNeumaierSum accumulated;

    /// The number of the values added.
    UInt64 count = 0;

    State state = State::Sum;

    /// Turns the sum of the values into their mean, together with the rounding errors it has collected.
    inline void convertToMean()
    {
        if (state == State::Mean)
            return;
        /// Divided, like in Prometheus, and not multiplied by `1 / count`, which rounds twice.
        const Float64 values_count = static_cast<Float64>(count);
        accumulated.sum /= values_count;
        accumulated.compensation /= values_count;
        state = State::Mean;
    }

    /// Adds a value to the mean: the mean of the earlier values is weighted by their share of the new count.
    inline void addToMean(Float64 value)
    {
        chassert(state == State::Mean);
        ++count;
        const Float64 new_count = static_cast<Float64>(count);
        accumulated.scale((new_count - 1) / new_count);
        accumulated.add(value / new_count);
    }

    /// The mean corrected by the rounding errors it has collected. The mean of finite values is never beyond the largest
    /// `Float64`, but the correction can push a mean at that limit over it: the result is then the largest number of
    /// the same sign. Prometheus returns an infinite value in this case.
    [[nodiscard]] Float64 getCompensatedMean() const
    {
        chassert(state == State::Mean);
        const Float64 compensated_mean = accumulated.get();
        if (std::isinf(compensated_mean) && std::isfinite(accumulated.sum)) [[unlikely]]
            return std::copysign(std::numeric_limits<Float64>::max(), compensated_mean);
        else
            return compensated_mean;
    }

public:
    /// Adds a value. The first value is always taken as the sum, also an infinite one.
    void add(Float64 value)
    {
        if (state == State::Mean)
            addToMean(value);
        else if (count == 0 || !std::isinf(accumulated.sum + value)) [[likely]]
        {
            /// Checked before the addition, because an infinite sum cannot be turned back into the mean of the values.
            accumulated.add(value);
            ++count;
        }
        else
        {
            convertToMean();
            addToMean(value);
        }
    }

    /// Merges the values of another accumulator. Prometheus only adds values one by one, so this rule is ours: it is
    /// needed where partial results are combined, such as the states of an aggregate function. When the sum of all
    /// values does not fit, the last digits of the result can depend on the order of the two accumulators.
    void merge(const KahanBabuskaNeumaierMean & rhs)
    {
        if (rhs.count == 0)
            return;

        if (count == 0)
        {
            *this = rhs;
            return;
        }

        if (state == State::Sum && rhs.state == State::Sum && !std::isinf(accumulated.sum + rhs.accumulated.sum)) [[likely]]
        {
            accumulated.add(rhs.accumulated);
            count += rhs.count;
            return;
        }

        /// The sum of all values may not fit, so the two means are combined, each weighted by its share of the values.
        KahanBabuskaNeumaierMean added_mean = rhs;
        added_mean.convertToMean();
        convertToMean();

        const Float64 total_count = static_cast<Float64>(count + rhs.count);
        accumulated.scale(static_cast<Float64>(count) / total_count);
        added_mean.accumulated.scale(static_cast<Float64>(rhs.count) / total_count);
        accumulated.add(added_mean.accumulated);
        count += rhs.count;
    }

    /// The number of the values added.
    [[nodiscard]] UInt64 getCount() const { return count; }

    /// The mean of the values added. It is NaN when there are none, like the SQL function `avg` over no rows.
    [[nodiscard]] Float64 get() const
    {
        if (count == 0)
            return std::numeric_limits<Float64>::quiet_NaN();
        else if (state == State::Mean)
            return getCompensatedMean();
        else
        {
            const Float64 values_count = static_cast<Float64>(count);
            const Float64 compensated_sum = accumulated.get();

            /// The sum is divided as a whole, so that the result does not depend on how the values were grouped.
            if (std::isfinite(compensated_sum)) [[likely]]
                return compensated_sum / values_count;
            else
            {
                /// The sum plus its compensation can be infinite where the mean is not, so each part is divided on its own.
                return accumulated.sum / values_count + accumulated.compensation / values_count;
            }
        }
    }

    /// Writes the accumulator, so that `deserialize` restores it exactly.
    void serialize(WriteBuffer & buf) const
    {
        accumulated.serialize(buf);
        writeBinaryLittleEndian(count, buf);
        writeBinaryLittleEndian(static_cast<UInt8>(state), buf);
    }

    /// Replaces the accumulator with the one written by `serialize`. Throws if the data cannot come from `serialize`.
    void deserialize(ReadBuffer & buf)
    {
        accumulated.deserialize(buf);
        readBinaryLittleEndian(count, buf);

        UInt8 state_value = 0;
        readBinaryLittleEndian(state_value, buf);

        if (state_value != static_cast<UInt8>(State::Sum) && state_value != static_cast<UInt8>(State::Mean))
            throw Exception(ErrorCodes::INCORRECT_DATA,
                "Cannot deserialize a mean: unknown state {}", static_cast<UInt32>(state_value));

        state = static_cast<State>(state_value);

        /// A mean of no values is not possible.
        if (state == State::Mean && count == 0)
            throw Exception(ErrorCodes::INCORRECT_DATA, "Cannot deserialize a mean: it holds no values");
    }
};

}
