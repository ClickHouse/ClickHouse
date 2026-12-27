#pragma once

#include <base/types.h>

#include <cstddef>

/** The topological relation of two geometries as the DE-9IM matrix, and the patterns it is checked against.
  *
  * The matrix has an entry for every pair of the interior, the boundary and the exterior of the first geometry
  * with the interior, the boundary and the exterior of the second one: 'F' if the two sets have no common point,
  * otherwise the dimension of their intersection ('0', '1' or '2').
  *
  * A relation (`within`, `equals`, ...) is a set of patterns; it holds if the matrix matches one of them.
  * The matrix is not calculated in full: only the entries that the patterns look at, and only until
  * the answer is known. This is done the same way as in Boost.Geometry (`relate` with a static mask),
  * because for geometries that are not valid the answer depends on what is calculated and in which order.
  */

namespace DB::Geo
{

/// Up to four patterns of nine characters each, for the entries in the order
/// II, IB, IE, BI, BB, BE, EI, EB, EE (I - interior, B - boundary, E - exterior; the first letter is of the first geometry):
/// 'T' - the sets intersect, 'F' - they do not, '0', '1', '2' - they intersect in this dimension, '*' - anything.
/// A shorter pattern is continued with '*'.
struct RelateMask
{
    static constexpr size_t max_patterns = 4;
    static constexpr size_t entries = 9;

    char patterns[max_patterns][entries] = {};
    size_t pattern_count = 0;

    /// What the patterns say about every entry, found once for a mask (at the compile time for the masks below):
    /// - the values that no pattern accepts there (bits 0, 1, 2 for the dimensions and bit 3 for 'T'): when an entry
    ///   gets such a value, the answer is known;
    /// - which kinds of elements the patterns have there.
    static constexpr UInt8 all_values = 0x0F;
    static constexpr UInt8 kind_false = 1;
    static constexpr UInt8 kind_true = 2;
    static constexpr UInt8 kind_dimension = 4;

    UInt8 interrupting_values[entries] = {};
    UInt8 pattern_kinds[entries] = {};

    constexpr explicit RelateMask(const char * pattern1, const char * pattern2 = nullptr, const char * pattern3 = nullptr, const char * pattern4 = nullptr)
    {
        for (const char * pattern : {pattern1, pattern2, pattern3, pattern4})
        {
            if (!pattern)
                break;
            size_t length = 0;
            for (; length < entries && pattern[length]; ++length)
                patterns[pattern_count][length] = pattern[length];
            for (; length < entries; ++length)
                patterns[pattern_count][length] = '*';
            ++pattern_count;
        }

        for (size_t entry = 0; entry < entries; ++entry)
        {
            /// A value interrupts if every pattern rejects it.
            UInt8 interrupting = all_values;
            UInt8 kinds = 0;
            for (size_t i = 0; i < pattern_count; ++i)
            {
                const char element = patterns[i][entry];
                UInt8 rejected = 0;
                if (element == 'F')
                {
                    rejected = all_values;
                    kinds |= kind_false;
                }
                else if (element == 'T')
                {
                    kinds |= kind_true;
                }
                else if (element >= '0' && element <= '9')
                {
                    /// A dimension larger than the required one.
                    for (size_t value = 0; value < 3; ++value)
                        if (element < static_cast<char>('0' + value))
                            rejected |= static_cast<UInt8>(1U << value);
                    kinds |= kind_dimension;
                }
                interrupting &= rejected;
            }
            interrupting_values[entry] = interrupting;
            pattern_kinds[entry] = kinds;
        }
    }
};

/// The first geometry is inside the second one: their interiors intersect, and no point of the first is outside the second.
inline constexpr RelateMask relate_mask_within{"T*F**F***"};
/// No point of the first geometry is outside the second one.
inline constexpr RelateMask relate_mask_covered_by{"T*F**F***", "*TF**F***", "**FT*F***", "**F*TF***"};
/// The geometries are the same set of points.
inline constexpr RelateMask relate_mask_equals{"T*F**FFF*"};
/// The interiors intersect, or the interior of one geometry intersects the boundary of the other one:
/// what two rings of a valid polygon, or two polygons of a valid multi-polygon, must not do.
inline constexpr RelateMask relate_mask_interiors_intersect{"T", "*T", "***T"};

namespace Detail
{

/// What the tests want to know about how an answer was found.
struct RelateDiagnostics
{
    /// The turns were sorted by a comparison that is not an ordering of them, and `std::sort` makes nothing of it
    /// (its algorithm leaves the range or does not stop, see `SortLikeStd.h`): the answer of Boost.Geometry
    /// for these geometries is not defined.
    bool undefined_turn_order = false;
    /// The same about the vectors of two areal geometries that are compared by `equals`,
    /// and about the points of two sets of points.
    bool undefined_vector_order = false;
    bool undefined_point_order = false;

    [[nodiscard]] bool undefined() const { return undefined_turn_order || undefined_vector_order || undefined_point_order; }
};

enum class RelateField : UInt8
{
    Interior = 0,
    Boundary = 1,
    Exterior = 2,
};

/// The matrix under calculation, for one mask. The algorithms report what they find with `update`
/// and ask with `mayUpdate` whether it still makes sense to look for something.
class RelateResult
{
public:
    explicit RelateResult(const RelateMask & mask_)
        : mask(mask_)
    {
        for (char & value : matrix)
            value = 'F';
    }

    /// An entry got a value with which no pattern can match: the answer is false, whatever else is found.
    bool interrupt = false;

    /// The two sets intersect in the dimension `value` ('0', '1', '2'; or 'T' if the dimension is not known).
    /// With `transpose`, `field1` is of the second geometry and `field2` is of the first one.
    void update(RelateField field1, RelateField field2, char value, bool transpose = false)
    {
        const size_t entry = entryIndex(field1, field2, transpose);
        const size_t value_index = value == 'T' ? 3 : static_cast<size_t>(value - '0');
        if (mask.interrupting_values[entry] & (1U << value_index))
        {
            interrupt = true;
        }
        else if (mask.pattern_kinds[entry])
        {
            /// The entries that no pattern looks at are not kept.
            const char current = matrix[entry];
            if (value > current || current > '9')
                matrix[entry] = value;
        }
    }

    /// Finding that the two sets intersect in `dimension` can still change the answer.
    [[nodiscard]] bool mayUpdate(RelateField field1, RelateField field2, char dimension, bool transpose = false) const
    {
        const size_t entry = entryIndex(field1, field2, transpose);
        const UInt8 kinds = mask.pattern_kinds[entry];
        const char current = matrix[entry];
        return (kinds & RelateMask::kind_false)
            || ((kinds & RelateMask::kind_true) && current == 'F')
            || ((kinds & RelateMask::kind_dimension) && (dimension > current || current > '9'));
    }

    /// The matrix matches one of the patterns.
    [[nodiscard]] bool result() const
    {
        if (interrupt)
            return false;

        for (size_t i = 0; i < mask.pattern_count; ++i)
        {
            bool matches = true;
            for (size_t entry = 0; entry < RelateMask::entries && matches; ++entry)
            {
                const char element = mask.patterns[i][entry];
                const char current = matrix[entry];
                if (element == 'F')
                    matches = current == 'F';
                else if (element == 'T')
                    matches = current == 'T' || (current >= '0' && current <= '9');
                else if (element >= '0' && element <= '9')
                    matches = current == element;
            }
            if (matches)
                return true;
        }
        return false;
    }

private:
    const RelateMask & mask;
    char matrix[RelateMask::entries] = {};

    static size_t entryIndex(RelateField field1, RelateField field2, bool transpose)
    {
        const size_t index1 = static_cast<size_t>(field1);
        const size_t index2 = static_cast<size_t>(field2);
        return transpose ? index2 * 3 + index1 : index1 * 3 + index2;
    }
};

}

}
