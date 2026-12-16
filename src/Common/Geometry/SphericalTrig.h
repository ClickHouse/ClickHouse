#pragma once

#include <Common/Geometry/Types.h>
#include <base/defines.h>

#include <bit>
#include <cmath>
#include <numbers>

/** The trigonometric functions of the coordinates of points on the sphere.
  *
  * Every decision on the sphere (the side of a point relative to an arc, the intersection of two arcs, a point in a ring)
  * needs the sines and cosines of the longitude and latitude of each point it looks at, and the algorithms look at
  * the same point many times: a vertex of a ring takes part in the tests of both arcs that meet in it, against every arc
  * of the other geometry they come near to. The four functions take much longer than everything else in such a test.
  *
  * So an algorithm keeps their values in a table for the time it runs: `SphericalTrigCache` is created at its entry,
  * and `sphericalTrig` finds the table through a pointer of the thread. Without a table `sphericalTrig` just calculates.
  * The values are the same in both cases: they depend only on the point.
  */

namespace DB::Geo
{

/// Boost.Geometry converts degrees to radians by one multiplication by this (rounded) coefficient.
inline constexpr Float64 degrees_to_radians = std::numbers::pi / 180.0;

struct SphericalTrig
{
    Float64 cos_lat;
    Float64 sin_lat;
    Float64 cos_lon;
    Float64 sin_lon;
};

inline SphericalTrig calculateSphericalTrig(const Point & point)
{
    /// Four separate calls on purpose: `sincos` of the C library is not guaranteed to give the bits of `sin` and `cos`
    /// (it does not with the math library ClickHouse is built with), and the results must be the ones of the formulas
    /// that call `sin` and `cos`.
    const Float64 lon = point.x * degrees_to_radians;
    const Float64 lat = point.y * degrees_to_radians;
    return SphericalTrig{std::cos(lat), std::sin(lat), std::cos(lon), std::sin(lon)};
}

namespace Detail
{

struct SphericalTrigEntry
{
    /// The bits of the coordinates. An entry that was never written is all zeros: it names the point (+0, +0),
    /// which is never looked up in the table, so no flag of emptiness is needed and a new table is just zeroed memory.
    UInt64 x_bits = 0;
    UInt64 y_bits = 0;
    SphericalTrig value{0, 0, 0, 0};
};

struct SphericalTrigTable
{
    SphericalTrigEntry * entries = nullptr;
    /// The entry of a point is `hash >> shift`: 64 minus the binary logarithm of the number of entries.
    UInt32 shift = 64;
    /// The number of entries, and the number it may grow to.
    size_t size = 0;
    size_t max_size = 0;
    /// How many values were calculated since the table got its current size.
    size_t calculated = 0;
    /// The memory of the table after it has grown.
    Vector<SphericalTrigEntry> heap_entries;

    /// The index of the entry of a point. The high bits of a product depend on all bits of the key; the low bits
    /// do not: the coordinates are often "round" numbers, with zeros in most of the low bits.
    /// The products wrap around on purpose.
    NO_SANITIZE_UNSIGNED_OVERFLOW static UInt64 hash(UInt64 x_bits, UInt64 y_bits)
    {
        return (x_bits ^ (y_bits * 0x9E3779B97F4A7C15ULL)) * 0xFF51AFD7ED558CCDULL;
    }

    /// Calculates the values of a point that is not in the table and puts them there. The table grows when it has
    /// received as many values as it has entries: an algorithm that asks for a few points of a large geometry
    /// (two large polygons that meet in a few places) then keeps a small table, which costs nothing to prepare.
    SphericalTrig calculateAndStore(const Point & point, UInt64 x_bits, UInt64 y_bits);
};

/// The table of the algorithm that runs in the thread now, if it has one.
/// It is defined in `SphericalTrig.cpp` and not here: an object that is defined in a header is one object per shared
/// object, not one per process, when the visibility is hidden (`-Wunique-object-duplication`).
/// `constinit` says that it has no dynamic initialization, so that reading it is a plain load and not a call.
extern thread_local constinit SphericalTrigTable * spherical_trig_table;

}

/// The same values as `calculateSphericalTrig(point)`, from the table of the running algorithm if there is one.
inline SphericalTrig sphericalTrig(const Point & point)
{
    Detail::SphericalTrigTable * table = Detail::spherical_trig_table;
    if (!table)
        return calculateSphericalTrig(point);

    const UInt64 x_bits = std::bit_cast<UInt64>(point.x);
    const UInt64 y_bits = std::bit_cast<UInt64>(point.y);

    /// The point that an empty entry names: its values are exact.
    if ((x_bits | y_bits) == 0)
        return SphericalTrig{1, 0, 1, 0};

    const Detail::SphericalTrigEntry & entry = table->entries[Detail::SphericalTrigTable::hash(x_bits, y_bits) >> table->shift];
    if (entry.x_bits == x_bits && entry.y_bits == y_bits) [[likely]]
        return entry.value;

    return table->calculateAndStore(point, x_bits, y_bits);
}

/// Makes `sphericalTrig` remember its values while this object lives, in the thread that created it.
/// `point_count` is how many different points the algorithm can look at: the table grows up to about two entries
/// per point, as the points are asked for. A table for a few points is inside the object and costs almost nothing.
/// If the thread has a table already (of an enclosing algorithm), it is used and this object does nothing.
class SphericalTrigCache
{
public:
    explicit SphericalTrigCache(size_t point_count);
    ~SphericalTrigCache();

    SphericalTrigCache(const SphericalTrigCache &) = delete;
    SphericalTrigCache & operator=(const SphericalTrigCache &) = delete;

private:
    static constexpr size_t inline_size = 32;
    static constexpr size_t max_size = 1 << 16;

    Detail::SphericalTrigTable table;
    bool installed = false;
    Detail::SphericalTrigEntry inline_entries[inline_size];
};

/// The same for an algorithm that is written once for all coordinate systems: `SphericalTrigCache` on the sphere,
/// nothing otherwise.
template <typename CS>
struct TrigCacheFor
{
    explicit TrigCacheFor(size_t /*point_count*/) {}
};

template <>
struct TrigCacheFor<Spherical>
{
    explicit TrigCacheFor(size_t point_count) : cache(point_count) {}
    SphericalTrigCache cache;
};

}
