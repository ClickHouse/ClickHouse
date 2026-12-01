#pragma once

#include <Common/Geometry/Types.h>

#include <algorithm>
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
    const Float64 lon = point.x * degrees_to_radians;
    const Float64 lat = point.y * degrees_to_radians;
    return SphericalTrig{std::cos(lat), std::sin(lat), std::cos(lon), std::sin(lon)};
}

namespace Detail
{

struct SphericalTrigEntry
{
    /// The bits of the coordinates. An entry that was never written holds the point (0, 0) with its values,
    /// so that every entry is right for the point it names, and no flag of emptiness is needed.
    UInt64 x_bits = 0;
    UInt64 y_bits = 0;
    SphericalTrig value{1, 0, 1, 0};
};

struct SphericalTrigTable
{
    SphericalTrigEntry * entries = nullptr;
    /// The number of entries minus one; the number is a power of two.
    size_t mask = 0;
};

/// The table of the algorithm that runs in the thread now, if it has one.
inline thread_local SphericalTrigTable * spherical_trig_table = nullptr;

}

/// The same values as `calculateSphericalTrig(point)`, from the table of the running algorithm if there is one.
inline SphericalTrig sphericalTrig(const Point & point)
{
    Detail::SphericalTrigTable * table = Detail::spherical_trig_table;
    if (!table)
        return calculateSphericalTrig(point);

    const UInt64 x_bits = std::bit_cast<UInt64>(point.x);
    const UInt64 y_bits = std::bit_cast<UInt64>(point.y);

    /// Mix the bits of both coordinates: the points of a geometry often share one of them.
    UInt64 hash = (x_bits ^ (y_bits * 0x9E3779B97F4A7C15ULL)) * 0xFF51AFD7ED558CCDULL;
    hash ^= hash >> 33;

    Detail::SphericalTrigEntry & entry = table->entries[hash & table->mask];
    if (entry.x_bits != x_bits || entry.y_bits != y_bits) [[unlikely]]
    {
        entry.value = calculateSphericalTrig(point);
        entry.x_bits = x_bits;
        entry.y_bits = y_bits;
    }
    return entry.value;
}

/// Makes `sphericalTrig` remember its values while this object lives, in the thread that created it.
/// `point_count` is how many different points the algorithm is going to look at, roughly: the table gets about
/// two entries per point. A table for a few points is inside the object and costs almost nothing to prepare.
/// If the thread has a table already (of an enclosing algorithm), it is used and this object does nothing.
class SphericalTrigCache
{
public:
    explicit SphericalTrigCache(size_t point_count)
    {
        if (Detail::spherical_trig_table)
            return;

        if (2 * point_count <= inline_size)
        {
            table.entries = inline_entries;
            table.mask = inline_size - 1;
        }
        else
        {
            const size_t size = std::bit_ceil(std::min(2 * point_count, max_size));
            heap_entries.resize(size);
            table.entries = heap_entries.data();
            table.mask = size - 1;
        }

        Detail::spherical_trig_table = &table;
        installed = true;
    }

    ~SphericalTrigCache()
    {
        if (installed)
            Detail::spherical_trig_table = nullptr;
    }

    SphericalTrigCache(const SphericalTrigCache &) = delete;
    SphericalTrigCache & operator=(const SphericalTrigCache &) = delete;

private:
    static constexpr size_t inline_size = 32;
    static constexpr size_t max_size = 1 << 16;

    Detail::SphericalTrigTable table;
    bool installed = false;
    Detail::SphericalTrigEntry inline_entries[inline_size];
    Vector<Detail::SphericalTrigEntry> heap_entries;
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
