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
        Mean,
    };

    /// The sum of the values at first, and their mean after an addition that would overflow the sum.
    KahanBabuskaNeumaierSum accumulated;

    /// The number of the values added.
    UInt64 count = 0;

    State state = State::Sum;

    /// Turns the sum of the values into their mean, together with the rounding errors it has collected.
    void convertToMean()
    {
        if (state == State::Mean)
            return;
        accumulated.scale(1.0 / static_cast<Float64>(count));
        state = State::Mean;
    }

    /// Adds a value to the mean: the mean of the earlier values is weighted by their share of the new count.
    void addToMean(Float64 value)
    {
        chassert(state == State::Mean);
        ++count;
        const Float64 new_count = static_cast<Float64>(count);
        accumulated.scale((new_count - 1) / new_count);
        accumulated.add(value / new_count);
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

    /// Adds the values of another accumulator. Prometheus only adds values one by one, so this rule is ours: it is
    /// needed where partial results are combined, such as the states of an aggregate function.
    void add(const KahanBabuskaNeumaierMean & added)
    {
        if (added.count == 0)
            return;

        if (count == 0)
        {
            *this = added;
            return;
        }

        if (state == State::Sum && added.state == State::Sum && !std::isinf(accumulated.sum + added.accumulated.sum)) [[likely]]
        {
            accumulated.add(added.accumulated);
            count += added.count;
            return;
        }

        /// The sum of all values may not fit, so the two means are combined, each weighted by its share of the values.
        KahanBabuskaNeumaierMean added_mean = added;
        added_mean.convertToMean();
        convertToMean();

        const Float64 total_count = static_cast<Float64>(count + added.count);
        accumulated.scale(static_cast<Float64>(count) / total_count);
        added_mean.accumulated.scale(static_cast<Float64>(added.count) / total_count);
        accumulated.add(added_mean.accumulated);
        count += added.count;
    }

    /// The number of the values added.
    [[nodiscard]] UInt64 getCount() const { return count; }

    /// The mean of the values added. It is NaN when there are none, like the SQL function `avg` over no rows.
    [[nodiscard]] Float64 get() const
    {
        if (count == 0)
            return std::numeric_limits<Float64>::quiet_NaN();
        else if (state == State::Mean)
            return accumulated.get();
        else
            return accumulated.get() / static_cast<Float64>(count);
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
