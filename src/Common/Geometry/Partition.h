#pragma once

#include <Common/Geometry/Sections.h>
#include <Common/Geometry/SegmentEnvelope.h>

#include <algorithm>
#include <span>

/** Visits the pairs of sections whose boxes can overlap, without comparing every section with every other one:
  * the space is divided in halves recursively, alternating the dimensions, and only the sections in the same half
  * are paired. Sections that are in both halves are paired with each other and with both halves.
  *
  * The method and the order of the visited pairs are those of `partition` of Boost.Geometry: turns are found
  * in the order of the visited pairs, and their order must be reproduced.
  *
  * The visitor checks itself whether the boxes of a pair really overlap.
  */

namespace DB::Geo::Detail
{

/// The subsets of sections of all levels of the recursion are kept in one array that is used as a stack:
/// there is no allocation per level. Its content between the calls does not matter.
using PartitionScratch = Vector<UInt32>;

template <typename CS, typename Visitor>
class Partition
{
public:
    /// The visitor is called as `visitor(const Section & section1, const Section & section2)`.
    Partition(Visitor & visitor_, PartitionScratch & scratch_)
        : visitor(visitor_)
        , scratch(scratch_)
    {
    }

    /// Pairs of sections of one collection: every pair is visited once.
    void apply(std::span<const Section> sections)
    {
        items1 = sections.data();
        items2 = sections.data();

        if (sections.size() > min_elements)
        {
            top = 0;
            Box total = inverseBox();
            const Subset input = pushAll(sections, total);
            oneRange(0, total, input, 0);
        }
        else
        {
            for (size_t i = 0; i < sections.size(); ++i)
                for (size_t j = i + 1; j < sections.size(); ++j)
                    visitor(sections[i], sections[j]);
        }
    }

    /// Pairs of a section of the first collection and a section of the second one.
    void apply(std::span<const Section> sections1, std::span<const Section> sections2)
    {
        items1 = sections1.data();
        items2 = sections2.data();

        if (sections1.size() > min_elements && sections2.size() > min_elements)
        {
            top = 0;
            Box total = inverseBox();
            const Subset input1 = pushAll(sections1, total);
            const Subset input2 = pushAll(sections2, total);
            twoRanges(0, total, input1, input2, 0);
        }
        else
        {
            for (const Section & section1 : sections1)
                for (const Section & section2 : sections2)
                    visitor(section1, section2);
        }
    }

private:
    /// Collections smaller than this are not divided further: all their pairs are visited.
    static constexpr size_t min_elements = 16;
    /// The depth of the recursion is limited: sections that are in both halves at every level could recurse forever.
    static constexpr size_t max_level = 100;

    /// A list of section numbers, kept in `scratch`.
    struct Subset
    {
        size_t offset = 0;
        size_t size = 0;
    };

    struct Division
    {
        Subset lower;
        Subset upper;
        /// In both halves.
        Subset exceeding;
    };

    Visitor & visitor;
    /// Used as a stack of lists of section numbers. Its size only grows; `top` is the end of the used part.
    PartitionScratch & scratch;
    size_t top = 0;
    const Section * items1 = nullptr;
    const Section * items2 = nullptr;

    void reserve(size_t size)
    {
        if (scratch.size() < size)
            scratch.resize(std::max(size, scratch.size() * 2));
    }

    Subset pushAll(std::span<const Section> sections, Box & total)
    {
        Subset result{top, sections.size()};
        top += sections.size();
        reserve(top);
        UInt32 * indexes = scratch.data() + result.offset;
        for (size_t i = 0; i < sections.size(); ++i)
        {
            SegmentEnvelope<CS>::expandBox(total, sections[i].bounding_box);
            indexes[i] = static_cast<UInt32>(i);
        }
        return result;
    }

    static void divideBox(size_t dimension, const Box & box, Box & lower_box, Box & upper_box)
    {
        lower_box = box;
        upper_box = box;
        if (dimension == 0)
        {
            const Float64 mid = (box.min_corner.x + box.max_corner.x) / 2;
            lower_box.max_corner.x = mid;
            upper_box.min_corner.x = mid;
        }
        else
        {
            const Float64 mid = (box.min_corner.y + box.max_corner.y) / 2;
            lower_box.max_corner.y = mid;
            upper_box.min_corner.y = mid;
        }
    }

    /// Divides the sections between the halves, keeping their order. Sections that are in no half are dropped.
    /// The subsets are put on the top of the stack (the caller removes them when it is done).
    Division divide(const Section * items, const Box & lower_box, const Box & upper_box, Subset input)
    {
        /// The place for the subsets, and after it, temporarily, the classes of the sections.
        const size_t base = top;
        reserve(base + 2 * input.size);
        const UInt32 * indexes = scratch.data() + input.offset;
        UInt32 * output = scratch.data() + base;
        UInt32 * classes = output + input.size;

        /// The classes: 0 - only in the lower half, 1 - only in the upper half, 2 - in both, 3 - in none.
        /// No branches on them, and no counters in memory that are indexed by them:
        /// which half a section is in is not predictable.
        static constexpr UInt32 class_of[4] = {3, 0, 1, 2};
        size_t lower_count = 0;
        size_t upper_count = 0;
        size_t both_count = 0;
        for (size_t i = 0; i < input.size; ++i)
        {
            const Box & box = items[indexes[i]].bounding_box;
            const size_t lower_overlapping = !SegmentEnvelope<CS>::disjoint(lower_box, box);
            const size_t upper_overlapping = !SegmentEnvelope<CS>::disjoint(upper_box, box);
            classes[i] = class_of[lower_overlapping + 2 * upper_overlapping];
            lower_count += lower_overlapping;
            upper_count += upper_overlapping;
            both_count += lower_overlapping & upper_overlapping;
        }
        lower_count -= both_count;
        upper_count -= both_count;

        Division result;
        result.lower = Subset{base, lower_count};
        result.upper = Subset{base + lower_count, upper_count};
        result.exceeding = Subset{base + lower_count + upper_count, both_count};

        /// The sections that are in no half are written after the subsets, and are dropped.
        size_t lower_position = 0;
        size_t upper_position = lower_count;
        size_t both_position = lower_count + upper_count;
        size_t none_position = lower_count + upper_count + both_count;
        for (size_t i = 0; i < input.size; ++i)
        {
            const UInt32 section_class = classes[i];
            const size_t position = section_class == 0 ? lower_position
                : (section_class == 1 ? upper_position : (section_class == 2 ? both_position : none_position));
            output[position] = indexes[i];
            lower_position += section_class == 0;
            upper_position += section_class == 1;
            both_position += section_class == 2;
            none_position += section_class == 3;
        }

        top = base + lower_count + upper_count + both_count;
        return result;
    }

    Box boxOf(const Section * items, Subset input, Box box = inverseBox()) const
    {
        const UInt32 * indexes = scratch.data() + input.offset;
        for (size_t i = 0; i < input.size; ++i)
            SegmentEnvelope<CS>::expandBox(box, items[indexes[i]].bounding_box);
        return box;
    }

    static bool recurseOk(size_t level, Subset input) { return input.size >= min_elements && level < max_level; }
    static bool recurseOk(size_t level, Subset input1, Subset input2) { return input1.size >= min_elements && recurseOk(level, input2); }
    static bool recurseOk(size_t level, Subset input1, Subset input2, Subset input3)
    {
        return input1.size >= min_elements && recurseOk(level, input2, input3);
    }

    /// All pairs inside a subset of the first collection.
    void handleOne(Subset input)
    {
        const UInt32 * indexes = scratch.data() + input.offset;
        for (size_t i = 0; i < input.size; ++i)
            for (size_t j = i + 1; j < input.size; ++j)
                visitor(items1[indexes[i]], items1[indexes[j]]);
    }

    /// All pairs of a subset of the first collection and a subset of the second one.
    void handleTwo(Subset input1, Subset input2)
    {
        const UInt32 * indexes1 = scratch.data() + input1.offset;
        const UInt32 * indexes2 = scratch.data() + input2.offset;
        for (size_t i = 0; i < input1.size; ++i)
            for (size_t j = 0; j < input2.size; ++j)
                visitor(items1[indexes1[i]], items2[indexes2[j]]);
    }

    void nextLevelOne(size_t dimension, const Box & box, Subset input, size_t level)
    {
        if (recurseOk(level, input))
            oneRange(1 - dimension, box, input, level + 1);
        else
            handleOne(input);
    }

    /// Two subsets of the same collection.
    void nextLevelOneWithOne(size_t dimension, const Box & box, Subset input1, Subset input2, size_t level)
    {
        if (recurseOk(level, input1, input2))
            twoRanges(1 - dimension, box, input1, input2, level + 1);
        else
            handleTwo(input1, input2);
    }

    void oneRange(size_t dimension, const Box & box, Subset input, size_t level)
    {
        Box lower_box;
        Box upper_box;
        divideBox(dimension, box, lower_box, upper_box);

        const size_t saved_top = top;
        const Division division = divide(items1, lower_box, upper_box, input);

        if (division.exceeding.size != 0)
        {
            /// The sections that are in both halves are first paired with each other, in the box of only them:
            /// in the other dimension they will probably be divided better.
            const Box exceeding_box = boxOf(items1, division.exceeding);
            nextLevelOne(dimension, exceeding_box, division.exceeding, level);
            /// Then with each half, but the halves are not paired with each other.
            nextLevelOneWithOne(dimension, exceeding_box, division.exceeding, division.lower, level);
            nextLevelOneWithOne(dimension, exceeding_box, division.exceeding, division.upper, level);
        }

        nextLevelOne(dimension, lower_box, division.lower, level);
        nextLevelOne(dimension, upper_box, division.upper, level);

        top = saved_top;
    }

    void twoRanges(size_t dimension, const Box & box, Subset input1, Subset input2, size_t level)
    {
        Box lower_box;
        Box upper_box;
        divideBox(dimension, box, lower_box, upper_box);

        const size_t saved_top = top;
        const Division division1 = divide(items1, lower_box, upper_box, input1);
        const Division division2 = divide(items2, lower_box, upper_box, input2);
        const Subset lower1 = division1.lower;
        const Subset upper1 = division1.upper;
        const Subset exceeding1 = division1.exceeding;
        const Subset lower2 = division2.lower;
        const Subset upper2 = division2.upper;
        const Subset exceeding2 = division2.exceeding;

        const size_t next_dimension = 1 - dimension;

        if (exceeding1.size != 0)
        {
            /// The sections of the first collection that are in both halves, with all sections of the second collection.
            if (recurseOk(level, exceeding1, exceeding2))
            {
                const Box exceeding_box = boxOf(items2, exceeding2, boxOf(items1, exceeding1));
                twoRanges(next_dimension, exceeding_box, exceeding1, exceeding2, level + 1);
            }
            else
                handleTwo(exceeding1, exceeding2);

            /// The sizes of all three subsets are checked, to avoid recursing into the same combinations again and again.
            if (recurseOk(level, lower2, upper2, exceeding1))
            {
                const Box exceeding_box = boxOf(items1, exceeding1);
                twoRanges(next_dimension, exceeding_box, exceeding1, lower2, level + 1);
                twoRanges(next_dimension, exceeding_box, exceeding1, upper2, level + 1);
            }
            else
            {
                handleTwo(exceeding1, lower2);
                handleTwo(exceeding1, upper2);
            }
        }

        if (exceeding2.size != 0)
        {
            /// The sections of the second collection that are in both halves, with the halves of the first collection.
            if (recurseOk(level, lower1, upper1, exceeding2))
            {
                const Box exceeding_box = boxOf(items2, exceeding2);
                twoRanges(next_dimension, exceeding_box, lower1, exceeding2, level + 1);
                twoRanges(next_dimension, exceeding_box, upper1, exceeding2, level + 1);
            }
            else
            {
                handleTwo(lower1, exceeding2);
                handleTwo(upper1, exceeding2);
            }
        }

        if (recurseOk(level, lower1, lower2))
            twoRanges(next_dimension, lower_box, lower1, lower2, level + 1);
        else
            handleTwo(lower1, lower2);

        if (recurseOk(level, upper1, upper2))
            twoRanges(next_dimension, upper_box, upper1, upper2, level + 1);
        else
            handleTwo(upper1, upper2);

        top = saved_top;
    }
};

}
