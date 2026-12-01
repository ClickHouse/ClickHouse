#pragma once

#include <base/types.h>

#include <algorithm>
#include <cmath>
#include <limits>

/// Comparisons of floating-point numbers with a tolerance, with the same results as `boost::geometry::math`:
/// the algorithms decide with them whether points coincide and whether points are collinear,
/// so the results of the algorithms depend on every bit of these functions.

namespace DB::Geo::Math
{

/// The largest of the absolute values of four numbers and of 1: the scale of the tolerance in `equalsByFactor`.
/// The order of the comparisons matters when there are NaNs.
inline Float64 toleranceFactor(Float64 v0, Float64 v1, Float64 v2, Float64 v3)
{
    return std::max(std::max(std::max(std::max(std::fabs(v0), std::fabs(v1)), std::fabs(v2)), std::fabs(v3)), 1.0);
}

/// `a` and `b` differ by at most the machine epsilon multiplied by `factor`.
inline bool equalsByFactor(Float64 a, Float64 b, Float64 factor)
{
    if (a == b)
        return true;
    if (std::isfinite(a) && std::isfinite(b))
        return std::fabs(a - b) <= std::numeric_limits<Float64>::epsilon() * factor;
    return false;
}

/// `a` and `b` differ by at most the machine epsilon relative to the largest of their magnitudes and of 1.
inline bool equals(Float64 a, Float64 b)
{
    if (a == b)
        return true;
    if (std::isfinite(a) && std::isfinite(b))
        return std::fabs(a - b) <= std::numeric_limits<Float64>::epsilon() * std::max(std::max(std::fabs(a), std::fabs(b)), 1.0);
    return false;
}

/// `a < b` and they are not equal within the tolerance.
inline bool smaller(Float64 a, Float64 b)
{
    if (!(a < b))
        return false;
    return !equals(b, a);
}

inline bool larger(Float64 a, Float64 b)
{
    return smaller(b, a);
}

/// `a <= b` or they are equal within the tolerance.
inline bool smallerOrEquals(Float64 a, Float64 b)
{
    if (a <= b)
        return true;
    return equals(a, b);
}

inline bool largerOrEquals(Float64 a, Float64 b)
{
    return smallerOrEquals(b, a);
}

/// -1, 0 or 1.
inline int sign(Float64 value)
{
    return value > 0 ? 1 : (value < 0 ? -1 : 0);
}

}
