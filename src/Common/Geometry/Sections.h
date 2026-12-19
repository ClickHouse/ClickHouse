#pragma once

#include <Common/Geometry/Math.h>
#include <Common/Geometry/SegmentEnvelope.h>
#include <Common/Geometry/Types.h>

#include <base/defines.h>

#include <limits>
#include <new>

/** Sections: the rings of a geometry cut into chains of consecutive segments that go in one direction
  * in both dimensions (monotonic chains), each with its bounding box.
  *
  * To find the intersections of two boundaries, only the pairs of sections with overlapping boxes are looked at,
  * and inside a pair, only the parts of the two chains that can reach the box of the other chain.
  * The sections are made the same way as Boost.Geometry makes them (`sectionalize`), because the order
  * in which intersections are found depends on them.
  */

namespace DB::Geo
{

/** `SectionStrategy<CS>`:
  * - `directions(p1, p2, directions)`: where the segment from `p1` to `p2` goes in each of the two dimensions:
  *   1 - the coordinate grows, -1 - it decreases, 0 - it stays;
  * - `preceding(direction, point, point_box, other_box)`: a point of a section that goes in `direction`
  *   in the first dimension (and whose box is `point_box`) is before `other_box`, so the section has not reached this box yet.
  */
template <typename CS>
struct SectionStrategy;

template <>
struct SectionStrategy<Cartesian>
{
    static void directions(const Point & p1, const Point & p2, Int8 directions[2])
    {
        directions[0] = p2.x > p1.x ? 1 : (p2.x < p1.x ? -1 : 0);
        directions[1] = p2.y > p1.y ? 1 : (p2.y < p1.y ? -1 : 0);
    }

    static bool preceding(int direction, const Point & point, const Box & /*point_box*/, const Box & other_box)
    {
        return (direction == 1 && point.x < other_box.min_corner.x) || (direction == -1 && point.x > other_box.max_corner.x);
    }
};

namespace Detail
{

/// It takes exactly one cache line.
/// NOLINTNEXTLINE(cppcoreguidelines-pro-type-member-init,hicpp-member-init): `sectionalizeRing` assigns every field of a section it appends; zeros first would be written for nothing.
struct Section
{
    /// Slightly enlarged, see `enlargeSectionBox`.
    Box bounding_box;
    /// The points of the whole ring, in the order they are read (reversed, if the geometry is read backwards).
    const Point * points;
    /// The number of points of the ring.
    UInt32 range_count;
    /// The section is the segments from `begin_index` to `endIndex() - 1` (a segment has the index of its first point).
    UInt32 begin_index;
    /// The number of the segments of the ring before the section, not counting the segments of zero length.
    /// Segments with consecutive numbers of this kind are adjacent, even if there are zero-length segments between them.
    UInt32 non_duplicate_index;
    Int32 multi_index;
    Int32 ring_index;
    /// The directions of the segments in both dimensions. A special value for a section of zero-length segments.
    Int8 directions[2];
    /// The number of segments (see `max_segments_in_section`).
    UInt8 segment_count;
    /// All segments of the section have zero length.
    bool duplicate;

    [[nodiscard]] UInt32 segmentCount() const { return segment_count; }
    [[nodiscard]] UInt32 endIndex() const { return begin_index + segment_count; }
};

static_assert(sizeof(Section) == 64);

/// The limit of segments in a section: a longer monotonic chain is cut in pieces (a section is closed when it has more
/// segments than this, so the pieces have one segment more).
inline constexpr UInt32 max_segments_in_section = 10;

inline constexpr Int8 duplicate_section_direction = -99;

/// The boxes of sections are enlarged a bit, so that no intersection is missed due to rounding.
/// The margin is relative to the magnitude of the coordinate and is 1000 times larger in the first dimension
/// than in the second one: this is how Boost.Geometry does it, and the boxes decide which sections are compared.
inline void enlargeSectionBox(Box & box)
{
    constexpr Float64 epsilon = std::numeric_limits<Float64>::epsilon();
    constexpr Float64 epsilon_x = 1000 * epsilon;

    box.min_corner.x = box.min_corner.x - std::max(std::fabs(box.min_corner.x), 1.0) * epsilon_x;
    box.min_corner.y = box.min_corner.y - std::max(std::fabs(box.min_corner.y), 1.0) * epsilon;
    box.max_corner.x = box.max_corner.x + std::max(std::fabs(box.max_corner.x), 1.0) * epsilon_x;
    box.max_corner.y = box.max_corner.y + std::max(std::fabs(box.max_corner.y), 1.0) * epsilon;
}

/// The list of sections of a geometry. Geometries of a few rings with a few points are the most frequent,
/// so the first sections are kept in place, without an allocation.
/// NOLINTNEXTLINE(cppcoreguidelines-pro-type-member-init,hicpp-member-init): the storage of the first sections is not initialized on purpose (see `inline_storage`).
class SectionList
{
public:
    SectionList() = default; /// NOLINT(cppcoreguidelines-pro-type-member-init,hicpp-member-init): the storage is not initialized on purpose.
    SectionList(const SectionList &) = delete;
    SectionList & operator=(const SectionList &) = delete;

    /// Appends a section and returns it to be filled.
    Section & emplace()
    {
        if (likely(heap_items.empty()))
        {
            if (likely(inline_count < inline_capacity))
            {
                Section & res = *new (inlineItems() + inline_count) Section;
                ++inline_count;
                return res;
            }

            heap_items.reserve(inline_capacity * 8);
            heap_items.assign(inlineItems(), inlineItems() + inline_count);
        }
        return heap_items.emplace_back();
    }

    [[nodiscard]] size_t size() const { return heap_items.empty() ? inline_count : heap_items.size(); }
    [[nodiscard]] bool empty() const { return size() == 0; }
    [[nodiscard]] const Section * data() const { return heap_items.empty() ? inlineItems() : heap_items.data(); }
    const Section & operator[](size_t index) const { return data()[index]; }
    [[nodiscard]] const Section * begin() const { return data(); }
    [[nodiscard]] const Section * end() const { return data() + size(); }

private:
    static constexpr size_t inline_capacity = 32;

    /// Not an array of `Section`: it would be initialized on construction, which costs more than making a few sections.
    alignas(Section) char inline_storage[inline_capacity * sizeof(Section)];
    size_t inline_count = 0;
    Vector<Section> heap_items;

    Section * inlineItems() { return reinterpret_cast<Section *>(inline_storage); }
    [[nodiscard]] const Section * inlineItems() const { return reinterpret_cast<const Section *>(inline_storage); }
};

/// Where the segment goes, as the sections tell it: the directions in both dimensions,
/// or the special value in both for a segment of zero length. The two values are packed in one number.
template <typename CS>
inline UInt32 sectionDirections(const Point & previous, const Point & current)
{
    Int8 directions[2];
    SectionStrategy<CS>::directions(previous, current, directions);

    /// Segments of zero length get into sections of their own.
    /// The coordinates are compared here as numbers in every coordinate system.
    if (unlikely(directions[0] == 0) && Math::equals(previous.x, current.x) && Math::equals(previous.y, current.y))
    {
        directions[0] = duplicate_section_direction;
        directions[1] = duplicate_section_direction;
    }

    return static_cast<UInt32>(static_cast<UInt8>(directions[0])) | (static_cast<UInt32>(static_cast<UInt8>(directions[1])) << 8);
}

/// Appends the sections of a ring.
template <typename CS>
void sectionalizeRing(PointsView ring, Int32 multi_index, Int32 ring_index, SectionList & sections)
{
    const size_t point_count = ring.size();
    /// No segments.
    if (point_count < 2)
        return;

    chassert(point_count <= std::numeric_limits<UInt32>::max());

    const Point * points = ring.data();
    const UInt32 last_index = static_cast<UInt32>(point_count - 1);

    UInt32 begin_index = 0;
    UInt32 non_duplicate_index = 0;
    UInt32 directions = sectionDirections<CS>(points[0], points[1]);
    while (true)
    {
        /// The section is extended while the next segments go the same way, up to the limit of segments.
        /// (A section is closed by the segment that comes when it has more segments than the limit.)
        const UInt32 limit = last_index - begin_index > max_segments_in_section + 1 ? begin_index + max_segments_in_section + 1 : last_index;
        UInt32 end_index = begin_index + 1;
        UInt32 next_directions = directions;
        while (end_index < limit)
        {
            next_directions = sectionDirections<CS>(points[end_index], points[end_index + 1]);
            if (next_directions != directions)
                break;
            ++end_index;
        }

        Section & section = sections.emplace();
        section.points = points;
        section.range_count = static_cast<UInt32>(point_count);
        section.begin_index = begin_index;
        section.non_duplicate_index = non_duplicate_index;
        section.multi_index = multi_index;
        section.ring_index = ring_index;
        section.directions[0] = static_cast<Int8>(directions & 0xFF);
        section.directions[1] = static_cast<Int8>(directions >> 8);
        section.segment_count = static_cast<UInt8>(end_index - begin_index);
        section.duplicate = section.directions[0] == duplicate_section_direction;
        SegmentEnvelope<CS>::assignChain(section.bounding_box, points + begin_index, end_index - begin_index + 1, section.directions);
        enlargeSectionBox(section.bounding_box);

        if (!section.duplicate)
            non_duplicate_index += end_index - begin_index;

        if (end_index == last_index)
            break;

        /// If the section is closed by the limit, the next segment has not been looked at yet.
        if (next_directions == directions)
            next_directions = sectionDirections<CS>(points[end_index], points[end_index + 1]);
        directions = next_directions;
        begin_index = end_index;
    }
}

}

}
