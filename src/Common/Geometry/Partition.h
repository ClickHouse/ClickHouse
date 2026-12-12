#pragma once

#include <Common/Geometry/Sections.h>
#include <Common/Geometry/SegmentEnvelope.h>
#include <Interpreters/CancellationBudget.h>

#include <algorithm>
#include <cstring>
#include <span>

/** Visits the pairs of sections whose boxes overlap, without comparing every section with every other one:
  * the space is divided in halves recursively, alternating the dimensions, and only the sections in the same half
  * are paired. Sections that are in both halves are paired with each other and with both halves.
  *
  * The method and the order of the visited pairs are those of `partition` of Boost.Geometry: turns are found
  * in the order of the visited pairs, and their order must be reproduced.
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
    /// The visitor is called as `visitor(const Section & section1, const Section & section2)`
    /// for the pairs of sections whose boxes are not disjoint. It returns false to stop the search:
    /// then no more pairs are visited, and `apply` returns false.
    Partition(Visitor & visitor_, PartitionScratch & scratch_, CancellationBudget * cancellation_ = nullptr)
        : visitor(visitor_)
        , scratch(scratch_)
        , cancellation(cancellation_)
    {
    }

    /// Pairs of sections of one collection: every pair is visited once.
    bool apply(std::span<const Section> sections)
    {
        items1 = sections.data();
        items2 = sections.data();

        if (sections.size() > min_elements)
        {
            top = 0;
            Box total = inverseBox();
            const Subset input = pushAll(sections, total);
            return oneRange(0, total, input, 0);
        }

        for (size_t i = 0; i < sections.size(); ++i)
        {
            charge(sections.size() - i);
            const Box box = sections[i].bounding_box;
            for (size_t j = i + 1; j < sections.size(); ++j)
                if (!SegmentEnvelope<CS>::disjoint(box, sections[j].bounding_box) && !visitor(sections[i], sections[j]))
                    return false;
        }
        return true;
    }

    /// Pairs of a section of the first collection and a section of the second one.
    bool apply(std::span<const Section> sections1, std::span<const Section> sections2)
    {
        items1 = sections1.data();
        items2 = sections2.data();

        if (sections1.size() > min_elements && sections2.size() > min_elements)
        {
            top = 0;
            Box total = inverseBox();
            const Subset input1 = pushAll(sections1, total);
            const Subset input2 = pushAll(sections2, total);
            return twoRanges(0, total, input1, input2, 0);
        }

        for (const Section & section1 : sections1)
        {
            charge(sections2.size());
            const Box box = section1.bounding_box;
            for (const Section & section2 : sections2)
                if (!SegmentEnvelope<CS>::disjoint(box, section2.bounding_box) && !visitor(section1, section2))
                    return false;
        }
        return true;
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
    /// Charged with the box tests, if not null.
    CancellationBudget * cancellation;
    size_t top = 0;
    const Section * items1 = nullptr;
    const Section * items2 = nullptr;

    void charge(size_t units) const
    {
        if (cancellation)
            cancellation->chargeUnits(units);
    }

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
        /// Each subset is collected in a place for all the sections, then the subsets are moved together.
        /// So every section number is written to all three places, and only the place of its subset advances:
        /// there are no branches on which half a section is in, as it is not predictable.
        charge(input.size);
        const size_t base = top;
        reserve(base + 3 * input.size);
        const UInt32 * indexes = scratch.data() + input.offset;
        UInt32 * lower = scratch.data() + base;
        UInt32 * upper = lower + input.size;
        UInt32 * both = upper + input.size;

        size_t lower_count = 0;
        size_t upper_count = 0;
        size_t both_count = 0;
        for (size_t i = 0; i < input.size; ++i)
        {
            const UInt32 index = indexes[i];
            const Box & box = items[index].bounding_box;
            const size_t lower_overlapping = !SegmentEnvelope<CS>::disjoint(lower_box, box);
            const size_t upper_overlapping = !SegmentEnvelope<CS>::disjoint(upper_box, box);
            lower[lower_count] = index;
            upper[upper_count] = index;
            both[both_count] = index;
            lower_count += lower_overlapping & ~upper_overlapping;
            upper_count += upper_overlapping & ~lower_overlapping;
            both_count += lower_overlapping & upper_overlapping;
        }

        /// If all the sections are in one subset, it is the input itself, and no place is taken.
        /// This matters when many sections cover each other: they stay together down to the deepest level.
        Division result;
        if (lower_count == input.size)
        {
            result.lower = input;
            return result;
        }
        if (upper_count == input.size)
        {
            result.upper = input;
            return result;
        }
        if (both_count == input.size)
        {
            result.exceeding = input;
            return result;
        }

        std::memmove(lower + lower_count, upper, upper_count * sizeof(UInt32));
        std::memmove(lower + lower_count + upper_count, both, both_count * sizeof(UInt32));

        result.lower = Subset{base, lower_count};
        result.upper = Subset{base + lower_count, upper_count};
        result.exceeding = Subset{base + lower_count + upper_count, both_count};
        top = base + lower_count + upper_count + both_count;
        return result;
    }

    Box boxOf(const Section * items, Subset input, Box box = inverseBox()) const
    {
        charge(input.size);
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
    bool handleOne(Subset input)
    {
        const UInt32 * indexes = scratch.data() + input.offset;
        for (size_t i = 0; i < input.size; ++i)
        {
            charge(input.size - i);
            const Section & section1 = items1[indexes[i]];
            const Box box = section1.bounding_box;
            for (size_t j = i + 1; j < input.size; ++j)
            {
                const Section & section2 = items1[indexes[j]];
                if (!SegmentEnvelope<CS>::disjoint(box, section2.bounding_box) && !visitor(section1, section2))
                    return false;
            }
        }
        return true;
    }

    /// All pairs of a subset of the first collection and a subset of the second one.
    bool handleTwo(Subset input1, Subset input2)
    {
        const UInt32 * indexes1 = scratch.data() + input1.offset;
        const UInt32 * indexes2 = scratch.data() + input2.offset;
        for (size_t i = 0; i < input1.size; ++i)
        {
            charge(input2.size);
            const Section & section1 = items1[indexes1[i]];
            const Box box = section1.bounding_box;
            for (size_t j = 0; j < input2.size; ++j)
            {
                const Section & section2 = items2[indexes2[j]];
                if (!SegmentEnvelope<CS>::disjoint(box, section2.bounding_box) && !visitor(section1, section2))
                    return false;
            }
        }
        return true;
    }

    bool nextLevelOne(size_t dimension, const Box & box, Subset input, size_t level)
    {
        if (recurseOk(level, input))
            return oneRange(1 - dimension, box, input, level + 1);
        return handleOne(input);
    }

    /// Two subsets of the same collection.
    bool nextLevelOneWithOne(size_t dimension, const Box & box, Subset input1, Subset input2, size_t level)
    {
        if (recurseOk(level, input1, input2))
            return twoRanges(1 - dimension, box, input1, input2, level + 1);
        return handleTwo(input1, input2);
    }

    /// These two return false if the visitor has stopped the search (the stack is left as it is then).
    bool oneRange(size_t dimension, const Box & box, Subset input, size_t level)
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
            /// Then with each half, but the halves are not paired with each other.
            const Box exceeding_box = boxOf(items1, division.exceeding);
            if (!nextLevelOne(dimension, exceeding_box, division.exceeding, level)
                || !nextLevelOneWithOne(dimension, exceeding_box, division.exceeding, division.lower, level)
                || !nextLevelOneWithOne(dimension, exceeding_box, division.exceeding, division.upper, level))
                return false;
        }

        if (!nextLevelOne(dimension, lower_box, division.lower, level) || !nextLevelOne(dimension, upper_box, division.upper, level))
            return false;

        top = saved_top;
        return true;
    }

    bool twoRanges(size_t dimension, const Box & box, Subset input1, Subset input2, size_t level)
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
                if (!twoRanges(next_dimension, exceeding_box, exceeding1, exceeding2, level + 1))
                    return false;
            }
            else if (!handleTwo(exceeding1, exceeding2))
                return false;

            /// The sizes of all three subsets are checked, to avoid recursing into the same combinations again and again.
            if (recurseOk(level, lower2, upper2, exceeding1))
            {
                const Box exceeding_box = boxOf(items1, exceeding1);
                if (!twoRanges(next_dimension, exceeding_box, exceeding1, lower2, level + 1)
                    || !twoRanges(next_dimension, exceeding_box, exceeding1, upper2, level + 1))
                    return false;
            }
            else if (!handleTwo(exceeding1, lower2) || !handleTwo(exceeding1, upper2))
                return false;
        }

        if (exceeding2.size != 0)
        {
            /// The sections of the second collection that are in both halves, with the halves of the first collection.
            if (recurseOk(level, lower1, upper1, exceeding2))
            {
                const Box exceeding_box = boxOf(items2, exceeding2);
                if (!twoRanges(next_dimension, exceeding_box, lower1, exceeding2, level + 1)
                    || !twoRanges(next_dimension, exceeding_box, upper1, exceeding2, level + 1))
                    return false;
            }
            else if (!handleTwo(lower1, exceeding2) || !handleTwo(upper1, exceeding2))
                return false;
        }

        if (recurseOk(level, lower1, lower2))
        {
            if (!twoRanges(next_dimension, lower_box, lower1, lower2, level + 1))
                return false;
        }
        else if (!handleTwo(lower1, lower2))
            return false;

        if (recurseOk(level, upper1, upper2))
        {
            if (!twoRanges(next_dimension, upper_box, upper1, upper2, level + 1))
                return false;
        }
        else if (!handleTwo(upper1, upper2))
            return false;

        top = saved_top;
        return true;
    }
};

}
