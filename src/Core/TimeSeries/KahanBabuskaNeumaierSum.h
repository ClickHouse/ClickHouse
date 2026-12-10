#pragma once

#include <cmath>

#include <base/types.h>


namespace DB
{

/// One step of the Kahan-Babuska-Neumaier summation: returns `sum + value` and adds the rounding error of this addition
/// to `compensation`. For a sum whose compensation is kept apart from it, e.g. the counts of a native histogram.
[[nodiscard]] inline Float64 timeSeriesKahanAdd(Float64 value, Float64 sum, Float64 & compensation)
{
    const Float64 new_sum = sum + value;
    /// A non-finite sum keeps no compensation: `Inf - Inf` is NaN, and Prometheus returns such a sum as is.
    if (!std::isfinite(new_sum))
        compensation = 0;
    else if (std::abs(sum) >= std::abs(value))
        compensation += (sum - new_sum) + value;
    else
        compensation += (value - new_sum) + sum;
    return new_sum;
}

/// A floating-point sum with Kahan-Babuska-Neumaier compensation, for the time series functions: the rounding errors
/// of the additions are summed apart and added back at the end, so small values next to a large one are not lost.
struct KahanBabuskaNeumaierSum
{
    Float64 sum = 0;
    Float64 compensation = 0;

    /// Adds a value and keeps the rounding error of this addition in the compensation.
    void add(Float64 value)
    {
        sum = timeSeriesKahanAdd(value, sum, compensation);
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
};

}
