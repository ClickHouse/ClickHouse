#pragma once

#include <cmath>

#include <base/types.h>

#include <IO/WriteHelpers.h>
#include <IO/ReadHelpers.h>

namespace DB
{

/// A floating-point sum with Kahan-Babuska-Neumaier compensation, for the time series functions: the rounding errors
/// of the additions are summed apart and added back at the end, so small values next to a large one are not lost.
struct KahanBabuskaNeumaierSum
{
    Float64 sum = 0;
    Float64 compensation = 0;

    /// Adds a value and keeps the rounding error of this addition in the compensation.
    void add(Float64 value)
    {
        const Float64 t = sum + value;
        /// A non-finite sum keeps no compensation: `Inf - Inf` is NaN, and Prometheus returns such a sum as is.
        if (!std::isfinite(t))
            compensation = 0;
        else if (std::abs(sum) >= std::abs(value))
            compensation += (sum - t) + value;
        else
            compensation += (value - t) + sum;
        sum = t;
    }

    /// Adds another sum together with the rounding errors it has collected.
    void add(const KahanBabuskaNeumaierSum & added)
    {
        add(added.sum);
        compensation = std::isfinite(sum) ? compensation + added.compensation : 0;
    }

    /// Multiplies the sum and the rounding errors it has collected by a factor.
    void scale(Float64 factor)
    {
        sum *= factor;
        compensation *= factor;
    }

    /// The result: the sum corrected by the collected rounding errors.
    [[nodiscard]] Float64 get() const { return sum + compensation; }

    /// Writes the sum and its rounding errors, so that `deserialize` restores them exactly.
    void serialize(WriteBuffer & buf) const
    {
        writeBinaryLittleEndian(sum, buf);
        writeBinaryLittleEndian(compensation, buf);
    }

    /// Replaces the sum with the one written by `serialize`.
    void deserialize(ReadBuffer & buf)
    {
        readBinaryLittleEndian(sum, buf);
        readBinaryLittleEndian(compensation, buf);
    }
};

}
