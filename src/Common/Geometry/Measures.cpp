#include <Common/Geometry/Measures.h>
#include <Common/Geometry/Math.h>
#include <base/defines.h>

#include <algorithm>
#include <bit>
#include <cmath>
#include <limits>
#include <numbers>
#include <type_traits>

namespace DB::Geo
{

namespace
{

constexpr Float64 pi = std::numbers::pi;
constexpr Float64 two_pi = 2 * std::numbers::pi;

/// Boost.Geometry converts degrees to radians by one multiplication by this (rounded) coefficient.
constexpr Float64 degrees_to_radians = std::numbers::pi / 180.0;

/// A closed ring of less points has no area in Boost.Geometry.
constexpr size_t min_ring_size = 4;

inline bool sameBits(Float64 a, Float64 b)
{
    return std::bit_cast<UInt64>(a) == std::bit_cast<UInt64>(b);
}


/// Whether two points are the same for `boost::geometry::correct`, which closes a ring if its first and last points are not.

inline bool samePoint(const Point & a, const Point & b, Cartesian)
{
    return Math::equals(a.x, b.x) && Math::equals(a.y, b.y);
}

/// The longitude of a point in the form Boost.Geometry compares points on a sphere in: brought to (-180, 180]
/// (with the tolerance of the single precision epsilon at the antimeridian), and 0 at the poles.
/// The latitude is compared as is.
inline Float64 comparableLongitude(const Point & point)
{
    constexpr Float64 tolerance = static_cast<Float64>(std::numeric_limits<Float32>::epsilon());

    Float64 lon = point.x;
    if (std::fabs(std::fabs(lon) - 180.0) <= tolerance)
    {
        lon = 180.0;
    }
    else if (lon > 180.0)
    {
        lon = std::fmod(lon + 180.0, 360.0) - 180.0;
        if (std::fabs(lon + 180.0) <= tolerance)
            lon = 180.0;
    }
    else if (lon < -180.0)
    {
        lon = std::fmod(lon - 180.0, 360.0) + 180.0;
    }

    if (Math::equals(std::fabs(point.y), 90.0))
        lon = 0;

    return lon;
}

inline bool samePoint(const Point & a, const Point & b, Spherical)
{
    return Math::equals(comparableLongitude(a), comparableLongitude(b)) && Math::equals(a.y, b.y);
}


/// The area of the ring made of the points of `ring` and, if `append_first`, of its first point once more:
/// `boost::geometry::correct` orients a ring by the sign of the area it has after it is closed.

/// The trapezoidal rule: the sum of `(x1 + x2) * (y1 - y2)` over the segments, halved.
Float64 closedRingArea(PointsView ring, bool append_first, Cartesian)
{
    const size_t size = ring.size();
    if (size + append_first < min_ring_size)
        return 0;

    const Point * points = ring.data();

    /// The additions must be done in this order, one by one, so the loop is bound by the latency of an addition.
    Float64 sum = 0;
    for (size_t i = 1; i < size; ++i)
        sum += (points[i - 1].x + points[i].x) * (points[i - 1].y - points[i].y);

    if (append_first)
        sum += (points[size - 1].x + points[0].x) * (points[size - 1].y - points[0].y);

    return sum / 2;
}

/// The difference of two longitudes in radians brought to (-pi, pi], as `boost::geometry::math::normalize_longitude` does.
inline Float64 normalizedLongitudeDifference(Float64 lon)
{
    if (Math::equals(std::fabs(lon), pi))
        return pi;

    if (lon > pi)
    {
        lon = std::fmod(lon + pi, two_pi) - pi;
        if (Math::equals(lon, -pi))
            lon = pi;
    }
    else if (lon < -pi)
    {
        lon = std::fmod(lon - pi, two_pi) + pi;
    }
    return lon;
}

inline Float64 tanOfHalfLatitude(Float64 lat_degrees)
{
    return std::tan(lat_degrees * degrees_to_radians / 2);
}

/// A longitude in radians brought to [0, 2 * pi).
inline Float64 wrappedLongitude(Float64 lon)
{
    return lon - std::floor(lon / two_pi) * two_pi;
}

/// The sum of the spherical excesses of the trapezoids between the segments and the equator.
///
/// If the ring encircles a pole, the sum is not the area: it is the area minus a multiple of `2 * pi`.
/// Boost.Geometry detects this by counting the segments that cross the prime meridian: the number is odd.
///
/// A segment along a meridian has no excess, and Boost.Geometry skips every segment whose ends have
/// equal longitudes (in degrees, up to the machine epsilon, and without wrapping: 180 and -180 differ).
template <bool unsigned_area = false>
Float64 closedRingArea(PointsView ring, bool append_first, Spherical)
{
    const size_t size = ring.size();
    const size_t closed_size = size + append_first;
    if (closed_size < min_ring_size)
        return 0;

    const Point * points = ring.data();

    Float64 sum = 0;
    size_t crossings = 0;

    /// The excess of a segment needs the tangents of the halves of the latitudes of both ends.
    /// A vertex is shared by two segments, so the values calculated for the second end of a segment are reused
    /// for the first end of the next one. They are calculated lazily, as many segments need none: see above.
    Float64 prev_tan = 0;
    Float64 prev_wrapped_lon = 0;
    bool prev_known = false;

    /// A closed ring ends at its first point.
    Float64 first_tan = 0;
    bool first_known = false;

    for (size_t i = 1; i < closed_size; ++i)
    {
        const Point & p1 = points[i - 1];
        const Point & p2 = points[i == size ? 0 : i];

        Float64 cur_tan = 0;
        Float64 cur_wrapped_lon = 0;
        bool cur_known = false;

        if (!Math::equals(p1.x, p2.x))
        {
            Float64 lon1 = p1.x * degrees_to_radians;
            Float64 lon2 = p2.x * degrees_to_radians;
            Float64 lon_diff = normalizedLongitudeDifference(lon2 - lon1);

            if (lon_diff == pi || lon_diff == -pi)
            {
                if constexpr (unsigned_area)
                {
                    /// The sign of the sum of the latitudes selects the pole on the shorter arc.
                    /// Choose the half-turn within [0, 2 * pi) so it does not cross the prime meridian.
                    /// Reversing the edge then negates its excess.
                    const bool north = p1.y + p2.y > 0;
                    const bool eastward = wrappedLongitude(lon2) > wrappedLongitude(lon1);
                    sum += (eastward == north) ? pi : -pi;
                }
                else
                {
                    /// Keep the Boost.Geometry convention for signed areas and ring correction.
                    sum += pi;
                    ++crossings;
                }
            }
            else
            {
                if (!prev_known)
                {
                    prev_tan = tanOfHalfLatitude(p1.y);
                    prev_wrapped_lon = wrappedLongitude(lon1);
                    if (i == 1)
                    {
                        first_tan = prev_tan;
                        first_known = true;
                    }
                }

                /// The same latitude as of the previous point (a segment along a parallel) or of the first one
                /// (the end of a closed ring) gives the same tangent.
                if (sameBits(p2.y, p1.y))
                    cur_tan = prev_tan;
                else if (first_known && sameBits(p2.y, points[0].y))
                    cur_tan = first_tan;
                else
                    cur_tan = tanOfHalfLatitude(p2.y);
                cur_wrapped_lon = wrappedLongitude(lon2);
                cur_known = true;

                sum += 2 * std::atan(((prev_tan + cur_tan) / (1 + prev_tan * cur_tan)) * std::tan(lon_diff / 2));

                if constexpr (unsigned_area)
                {
                    /// The arc crosses the prime meridian if wrapping reverses its direction.
                    /// Comparing the wrapped distance with pi again can round differently near a half-turn.
                    if ((cur_wrapped_lon - prev_wrapped_lon) * lon_diff < 0)
                        ++crossings;
                }
                else
                {
                    Float64 max_lon = std::max(prev_wrapped_lon, cur_wrapped_lon);
                    Float64 min_lon = std::min(prev_wrapped_lon, cur_wrapped_lon);
                    if (max_lon > pi && min_lon < pi && max_lon - min_lon > pi)
                        ++crossings;
                }
            }
        }

        prev_tan = cur_tan;
        prev_wrapped_lon = cur_wrapped_lon;
        prev_known = cur_known;
    }

    if constexpr (unsigned_area)
    {
        /// For a simple ring, pairs of crossings cancel. An odd crossing count needs one hemisphere correction.
        const Float64 excess = std::fabs(sum);
        return crossings % 2 == 1 ? std::fabs(two_pi - excess) : excess;
    }

    if (crossings % 2 == 1)
    {
        size_t turns = 1 + crossings / 2;
        Float64 result = two_pi * static_cast<Float64>(turns) - std::fabs(sum);
        if (sum > 0)
            result = -result;
        return result;
    }

    return sum;
}


/// Boost.Geometry calculates the length of every segment in `Float64` and sums the lengths in `long double`
/// (the lengths of a line; then the lengths of the rings of a polygon as `exterior + (0 + interior_1 + ...)`;
/// then the polygons or the lines of a multi-geometry), and the result is converted to `Float64` at the end.
/// So the result depends on the format of `long double`, which differs between platforms.

/// The lengths of segments are calculated in blocks and then added to a sum in order:
/// the calculation of a block does not wait for the additions, and it can be vectorized.
/// The additions are inlined into the loops over the blocks, so that the sums stay in registers.
constexpr size_t lengths_block_size = 32;

/// The error of the rounded sum `sum` of `a` and `b`: `a + b - sum`, exactly.
inline Float64 errorOfSum(Float64 a, Float64 b, Float64 sum)
{
    Float64 b_virtual = sum - a;
    Float64 a_virtual = sum - b_virtual;
    return (a - a_virtual) + (b - b_virtual);
}

/// Where `long double` is the IEEE quadruple precision format (as on AArch64), its arithmetic is implemented
/// in software and takes most of the time. But its 113 bits are enough to add the lengths without any rounding,
/// unless their magnitudes are very different; and then the result is the exact sum of the lengths rounded
/// to `Float64` once, whatever the order and the grouping of the additions are.
///
/// This is the exact sum of the lengths, as an unevaluated sum of two `Float64` values (double-double arithmetic).
struct ExactSum
{
    Float64 hi = 0;
    /// The sum of the rounding errors of the additions to `hi`.
    Float64 lo = 0;
    /// The smallest non-zero length.
    Float64 min_length = std::numeric_limits<Float64>::infinity();

    /// No more than `lengths_block_size` lengths at once.
    ALWAYS_INLINE void add(const Float64 * lengths, size_t count)
    {
        for (size_t i = 0; i < count; ++i)
        {
            Float64 value = lengths[i];

            Float64 sum = hi + value;
            lo += errorOfSum(hi, value, sum);
            hi = sum;

            /// `std::fmin` is a single instruction on AArch64, so this chain of dependencies is short.
            min_length = std::fmin(min_length, value != 0 ? value : std::numeric_limits<Float64>::infinity());
        }

        /// Normalize: move as much as possible from `lo` to `hi`, so `lo` becomes at most a half of the unit
        /// in the last place of `hi`.
        Float64 sum = hi + lo;
        lo = errorOfSum(hi, lo, sum);
        hi = sum;
    }

    /// Whether the sum of the same lengths in `long double`, in any order and grouping, is exact as well: then it is
    /// equal to this sum, and `result` is what it is after the conversion to `Float64`.
    /// It is so if the sum is not greater than `2^46` times the smallest non-zero length. Proof.
    ///
    /// Every length is a multiple of `u`, the unit in the last place of the smallest non-zero one;
    /// and so are all values here and all partial sums in `long double`, rounded or not.
    ///
    /// `lo` is what the last normalization left in it plus the errors of at most 32 additions: at most 33 halves
    /// of the unit in the last place of `hi`. An addition to `lo` is exact if its result is less than `2^53 * u`,
    /// so the first inexact one requires `hi` greater than `2^48` smallest lengths. From then on `hi + lo` does not
    /// decrease (the lengths are not negative), except for the rounding of `lo`, which is `2^-100` of `hi` at a time.
    /// So if the final `hi + lo` is less than that, every addition to `lo` was exact, and `hi + lo` is the sum.
    ///
    /// A partial sum in `long double` is not greater than the total, and it is a multiple of `u`, which is greater
    /// than `2^-53` of the smallest length: it has no more than 100 significant bits, so it is not rounded.
    ///
    /// A NaN or infinite length and an overflow make the total not finite. A negative length is impossible.
    [[nodiscard]] bool matchesLongDouble() const
    {
        Float64 total = hi + lo;
        return std::isfinite(total) && min_length > 0 && total <= min_length * 0x1p46;
    }

    [[nodiscard]] Float64 result() const { return hi + lo; }

    /// The same sum in `long double`, if it matches: the conversion is exact.
    [[nodiscard]] long double resultInLongDouble() const { return static_cast<long double>(hi) + static_cast<long double>(lo); }
};

constexpr bool long_double_is_quadruple = std::numeric_limits<long double>::digits == 113;

/// The sum of the lengths of the segments of one line in `long double`.
///
/// Where `long double` is the quadruple precision format, it is calculated in `long double` only from the block
/// of lengths with which the exact sum stops matching it. The exact sum of the lengths before that block is what
/// the sum in `long double` is at that point, so the summation continues from it, and no length is calculated twice.
struct LineSum
{
    ExactSum exact;
    bool is_exact = long_double_is_quadruple;
    long double value = 0;

    ALWAYS_INLINE void add(const Float64 * lengths, size_t count)
    {
        if (is_exact)
        {
            ExactSum before = exact;
            exact.add(lengths, count);
            if (exact.matchesLongDouble())
                return;

            value = before.resultInLongDouble();
            is_exact = false;
        }

        for (size_t i = 0; i < count; ++i)
            value += static_cast<long double>(lengths[i]);
    }

    [[nodiscard]] long double result() const { return is_exact ? exact.resultInLongDouble() : value; }
    [[nodiscard]] Float64 resultInFloat64() const { return is_exact ? exact.result() : static_cast<Float64>(value); }
};

/// Adds the lengths of the segments of the line to the sum, in order.

template <typename Sum>
inline void addSegmentLengths(PointsView line, Sum & sum, Cartesian)
{
    const size_t size = line.size();
    const Point * points = line.data();

    Float64 lengths[lengths_block_size];
    for (size_t begin = 1; begin < size; begin += lengths_block_size)
    {
        size_t count = std::min(lengths_block_size, size - begin);
        for (size_t i = 0; i < count; ++i)
        {
            Float64 dx = points[begin + i - 1].x - points[begin + i].x;
            Float64 dy = points[begin + i - 1].y - points[begin + i].y;
            lengths[i] = std::sqrt(dy * dy + dx * dx);
        }
        sum.add(lengths, count);
    }
}

/// `sin` of zero is the same zero: this spares a call for the segments along meridians and parallels.
inline Float64 sinOrZero(Float64 x)
{
    return x == 0 ? x : std::sin(x);
}

/// The haversine formula on the unit sphere.
template <typename Sum>
inline void addSegmentLengths(PointsView line, Sum & sum, Spherical)
{
    const size_t size = line.size();
    if (size < 2)
        return;

    const Point * points = line.data();

    Float64 prev_lon = points[0].x * degrees_to_radians;
    Float64 prev_lat = points[0].y * degrees_to_radians;

    /// The cosine of the latitude of a vertex is used by both segments that share the vertex.
    Float64 first_cos = std::cos(prev_lat);
    Float64 prev_cos = first_cos;

    Float64 lengths[lengths_block_size];
    size_t count = 0;

    for (size_t i = 1; i < size; ++i)
    {
        Float64 lon = points[i].x * degrees_to_radians;
        Float64 lat = points[i].y * degrees_to_radians;

        /// The same latitude as of the previous point (a segment along a parallel) or of the first one
        /// (the end of a closed ring) gives the same cosine.
        Float64 cur_cos = 0;
        if (sameBits(lat, prev_lat))
            cur_cos = prev_cos;
        else if (sameBits(points[i].y, points[0].y))
            cur_cos = first_cos;
        else
            cur_cos = std::cos(lat);

        Float64 sin_half_lat_diff = sinOrZero(0.5 * (lat - prev_lat));
        Float64 sin_half_lon_diff = sinOrZero(0.5 * (lon - prev_lon));

        Float64 a = sin_half_lat_diff * sin_half_lat_diff + prev_cos * cur_cos * (sin_half_lon_diff * sin_half_lon_diff);
        lengths[count] = 2.0 * std::asin(std::sqrt(a));
        ++count;
        if (count == lengths_block_size)
        {
            sum.add(lengths, count);
            count = 0;
        }

        prev_lon = lon;
        prev_lat = lat;
        prev_cos = cur_cos;
    }

    sum.add(lengths, count);
}

template <typename CS>
inline LineSum sumOfLine(PointsView line)
{
    LineSum sum;
    addSegmentLengths(line, sum, CS());
    return sum;
}

template <typename CS>
void correctRing(Ring & ring, bool is_exterior)
{
    RingCorrection correction = ringCorrection<CS>(PointsView(ring.data(), ring.size()), is_exterior);

    if (correction.append_first)
    {
        /// A copy: `push_back` may reallocate.
        Point first = ring.front();
        ring.push_back(first);
    }

    if (correction.reverse)
        std::reverse(ring.begin(), ring.end());
}

/// The same for a polygon whose exterior ring must be counterclockwise.
/// The closing is the same. The area that decides the orientation is calculated over the points of the closed ring
/// in reverse order (it is positive for a counterclockwise ring): its rounding can differ from the rounding
/// of the area in direct order, so the sign of a tiny area can differ too.
template <typename CS>
void correctRing(Ring & ring, bool is_exterior, RingOrder order)
{
    if (order == RingOrder::Clockwise)
    {
        correctRing<CS>(ring, is_exterior);
        return;
    }

    if (ring.size() > 2 && !samePoint(ring.front(), ring.back(), CS()))
    {
        /// A copy: `push_back` may reallocate.
        Point first = ring.front();
        ring.push_back(first);
    }

    Ring reversed(ring.rbegin(), ring.rend());
    Float64 ring_area = closedRingArea(PointsView(reversed.data(), reversed.size()), false, CS());
    if (is_exterior ? ring_area < 0 : ring_area > 0)
        ring = std::move(reversed);
}

}


template <typename CS>
Float64 ringArea(PointsView ring)
{
    return closedRingArea(ring, false, CS());
}

template <typename CS>
Float64 unsignedRingArea(PointsView ring)
{
    if constexpr (std::is_same_v<CS, Spherical>)
        return closedRingArea</*unsigned_area=*/true>(ring, false, Spherical());
    else
        return std::fabs(ringArea<CS>(ring));
}

template <typename CS>
Float64 area(const GeometryView & geometry)
{
    if (geometry.dimension != Dimension::Areal)
        return 0;

    /// The area of a ring is not added to anything, so it keeps the sign of a zero.
    if (geometry.type == GeometryType::Ring && geometry.parts.size() == 1)
        return closedRingArea(geometry.parts.front().points(), false, CS());

    /// The order of the additions is the one of Boost.Geometry:
    /// a polygon is `exterior + (0 + interior_1 + ...)`, a multi-polygon is `0 + polygon_1 + ...`.
    Float64 total = 0;
    Float64 exterior = 0;
    Float64 interiors = 0;
    bool has_polygon = false;

    for (const Part & part : geometry.parts)
    {
        Float64 ring_area = closedRingArea(part.points(), false, CS());
        if (part.starts_polygon)
        {
            if (has_polygon)
                total += exterior + interiors;
            exterior = ring_area;
            interiors = 0;
        }
        else
        {
            interiors += ring_area;
        }
        has_polygon = true;
    }

    if (has_polygon)
        total += exterior + interiors;

    return total;
}

template <typename CS>
Float64 perimeter(const GeometryView & geometry)
{
    if (geometry.dimension != Dimension::Areal)
        return 0;

    /// The perimeter of one ring is the length of the line through its points.
    if (geometry.parts.size() == 1)
        return lineLength<CS>(geometry.parts[0].points());

    /// The exact sum of all lengths at once needs no `long double` at all.
    /// If it does not match, the lengths are added ring by ring, as Boost.Geometry does.
    if constexpr (long_double_is_quadruple)
    {
        ExactSum sum;
        for (const Part & part : geometry.parts)
            addSegmentLengths(part.points(), sum, CS());
        if (sum.matchesLongDouble())
            return sum.result();
    }

    long double total = 0;
    long double exterior = 0;
    long double interiors = 0;
    bool has_polygon = false;

    for (const Part & part : geometry.parts)
    {
        long double ring_length = sumOfLine<CS>(part.points()).result();
        if (part.starts_polygon)
        {
            if (has_polygon)
                total += exterior + interiors;
            exterior = ring_length;
            interiors = 0;
        }
        else
        {
            interiors += ring_length;
        }
        has_polygon = true;
    }

    if (has_polygon)
        total += exterior + interiors;

    return static_cast<Float64>(total);
}

template <typename CS>
Float64 length(const GeometryView & geometry)
{
    if (geometry.dimension != Dimension::Linear)
        return 0;

    if (geometry.parts.size() == 1)
        return lineLength<CS>(geometry.parts[0].points());

    if constexpr (long_double_is_quadruple)
    {
        ExactSum sum;
        for (const Part & part : geometry.parts)
            addSegmentLengths(part.points(), sum, CS());
        if (sum.matchesLongDouble())
            return sum.result();
    }

    long double total = 0;
    for (const Part & part : geometry.parts)
        total += sumOfLine<CS>(part.points()).result();

    return static_cast<Float64>(total);
}

template <typename CS>
Float64 lineLength(PointsView line)
{
    return sumOfLine<CS>(line).resultInFloat64();
}

template <typename CS>
RingCorrection ringCorrection(PointsView ring, bool is_exterior)
{
    RingCorrection res;

    /// A ring of one or two points is left as is. Then the ring is closed, and only then it is oriented:
    /// by the sign of the area it has after the closing. A ring of zero or undefined (NaN) area is not reversed.
    res.append_first = ring.size() > 2 && !samePoint(ring.front(), ring.back(), CS());

    Float64 ring_area = closedRingArea(ring, res.append_first, CS());
    res.reverse = is_exterior ? ring_area < 0 : ring_area > 0;

    return res;
}

template <typename CS>
void correct(Ring & ring)
{
    correctRing<CS>(ring, true);
}

template <typename CS>
void correct(Polygon & polygon)
{
    correctRing<CS>(polygon.outer, true);
    for (Ring & ring : polygon.inners)
        correctRing<CS>(ring, false);
}

template <typename CS>
void correct(MultiPolygon & multi_polygon)
{
    for (Polygon & polygon : multi_polygon)
        correct<CS>(polygon);
}

template <typename CS>
void correct(Ring & ring, RingOrder order)
{
    correctRing<CS>(ring, true, order);
}

template <typename CS>
void correct(Polygon & polygon, RingOrder order)
{
    correctRing<CS>(polygon.outer, true, order);
    for (Ring & ring : polygon.inners)
        correctRing<CS>(ring, false, order);
}

template <typename CS>
void correct(MultiPolygon & multi_polygon, RingOrder order)
{
    for (Polygon & polygon : multi_polygon)
        correct<CS>(polygon, order);
}


template Float64 ringArea<Cartesian>(PointsView);
template Float64 ringArea<Spherical>(PointsView);

template Float64 unsignedRingArea<Cartesian>(PointsView);
template Float64 unsignedRingArea<Spherical>(PointsView);

template Float64 area<Cartesian>(const GeometryView &);
template Float64 area<Spherical>(const GeometryView &);

template Float64 perimeter<Cartesian>(const GeometryView &);
template Float64 perimeter<Spherical>(const GeometryView &);

template Float64 length<Cartesian>(const GeometryView &);
template Float64 length<Spherical>(const GeometryView &);

template Float64 lineLength<Cartesian>(PointsView);
template Float64 lineLength<Spherical>(PointsView);

template RingCorrection ringCorrection<Cartesian>(PointsView, bool);
template RingCorrection ringCorrection<Spherical>(PointsView, bool);

template void correct<Cartesian>(Ring &);
template void correct<Spherical>(Ring &);

template void correct<Cartesian>(Polygon &);
template void correct<Spherical>(Polygon &);

template void correct<Cartesian>(MultiPolygon &);
template void correct<Spherical>(MultiPolygon &);

template void correct<Cartesian>(Ring &, RingOrder);
template void correct<Spherical>(Ring &, RingOrder);

template void correct<Cartesian>(Polygon &, RingOrder);
template void correct<Spherical>(Polygon &, RingOrder);

template void correct<Cartesian>(MultiPolygon &, RingOrder);
template void correct<Spherical>(MultiPolygon &, RingOrder);

}
