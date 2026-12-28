#include <Common/Geometry/SphericalTrig.h>

#include <algorithm>

namespace DB::Geo
{

namespace Detail
{

thread_local constinit SphericalTrigTable * spherical_trig_table = nullptr;

SphericalTrig SphericalTrigTable::calculateAndStore(const Point & point, UInt64 x_bits, UInt64 y_bits)
{
    const SphericalTrig value = calculateSphericalTrig(point);

    if (calculated >= size && size < max_size)
    {
        /// Four times larger, with the values it has: every growth moves at most a quarter of what the new table holds.
        const size_t new_size = std::min(size * 4, max_size);
        const UInt32 new_shift = static_cast<UInt32>(64 - std::countr_zero(new_size));

        Vector<SphericalTrigEntry> new_entries(new_size);
        for (size_t i = 0; i < size; ++i)
        {
            const SphericalTrigEntry & old = entries[i];
            if ((old.x_bits | old.y_bits) != 0)
                new_entries[hash(old.x_bits, old.y_bits) >> new_shift] = old;
        }

        heap_entries.swap(new_entries);
        entries = heap_entries.data();
        size = new_size;
        shift = new_shift;
        calculated = 0;
    }

    SphericalTrigEntry & entry = entries[hash(x_bits, y_bits) >> shift];
    entry.x_bits = x_bits;
    entry.y_bits = y_bits;
    entry.value = value;
    ++calculated;
    return value;
}

}

SphericalTrigCache::SphericalTrigCache(size_t point_count)
{
    if (Detail::spherical_trig_table)
        return;

    table.entries = inline_entries;
    table.size = inline_size;
    table.shift = static_cast<UInt32>(64 - std::countr_zero(inline_size));
    table.max_size = std::max(inline_size, std::bit_ceil(std::min(2 * point_count, max_size)));

    Detail::spherical_trig_table = &table;
    installed = true;
}

SphericalTrigCache::~SphericalTrigCache()
{
    if (installed)
        Detail::spherical_trig_table = nullptr;
}

}
