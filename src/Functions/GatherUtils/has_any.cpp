#include <Functions/GatherUtils/GatherUtils.h>
#include <Functions/GatherUtils/Selectors.h>
#include <Functions/GatherUtils/Algorithms.h>
#include <Functions/GatherUtils/sliceHasConstArrayLookup.h>
#include <Columns/ColumnString.h>
#include <Common/HashTable/HashSet.h>
#include <base/memcmpSmall.h>

#include <bitset>

namespace DB::GatherUtils
{

namespace
{

constexpr size_t min_needles_for_lookup = 4;
/// Hashing a longer string can cost more than the comparisons that the set saves.
constexpr size_t max_needle_size = 256;

/// Work in `ConstArrayLookup` units. A comparison usually stops in the first bytes, hashing reads the whole string.
constexpr size_t string_compare_work = 150;
constexpr size_t string_lookup_work = 400;
constexpr size_t string_build_work = 900;
constexpr size_t string_hash_work_per_byte = 13;

enum class NeedleSearch
{
    Compare,
    Lookup,
    SearchThenLookup,
};

/// Without the set a row may be settled by one comparison, so the set must pay off over enough rows.
NeedleSearch chooseNeedleSearch(const ColumnString & needle_column, const GenericArraySlice & needles, size_t rows)
{
    if (needles.size < min_needles_for_lookup)
        return NeedleSearch::Compare;
    size_t min_rows = 4 * needles.size;
    if (min_rows > rows)
        return NeedleSearch::SearchThenLookup;

    for (size_t i = needles.begin; i < needles.begin + needles.size; ++i)
    {
        const size_t needle_size = needle_column.getDataAt(i).size();
        if (needle_size > max_needle_size)
            return NeedleSearch::Compare;
        min_rows += needle_size / 8;
        if (min_rows > rows)
            return NeedleSearch::SearchThenLookup;
    }
    return NeedleSearch::Lookup;
}

[[nodiscard]] std::string_view stringAt(ColumnString::CharsView chars, ColumnString::OffsetsView offsets, size_t i)
{
    const ssize_t pos = static_cast<ssize_t>(i);
    return {reinterpret_cast<const char *>(&chars[offsets[pos - 1]]), offsets[pos] - offsets[pos - 1]};
}

bool rowHasNeedle(ColumnString::CharsView chars, ColumnString::OffsetsView offsets, size_t begin, size_t end, std::string_view needle)
{
    for (size_t j = begin; j < end; ++j)
    {
        const std::string_view element = stringAt(chars, offsets, j);
        if (memequalSmallAllowOverflow15(element.data(), element.size(), needle.data(), needle.size()))
            return true;
    }
    return false;
}

/// Returns the first needle in `[from, to)` that is in the row, or `to`. Not inlined, as inlining makes the search slower.
NO_INLINE size_t findNeedle(
    const ColumnString & haystack, size_t begin, size_t end, const ColumnString & needle_column, size_t from, size_t to)
{
    const auto haystack_chars = haystack.getChars();
    const auto haystack_offsets = haystack.getOffsets();
    const auto needle_chars = needle_column.getChars();
    const auto needle_offsets = needle_column.getOffsets();

    for (size_t i = from; i < to; ++i)
        if (rowHasNeedle(haystack_chars, haystack_offsets, begin, end, stringAt(needle_chars, needle_offsets, i)))
            return i;
    return to;
}

size_t stringBytes(ColumnString::OffsetsView offsets, size_t begin, size_t end)
{
    return offsets[static_cast<ssize_t>(end) - 1] - offsets[static_cast<ssize_t>(begin) - 1];
}

size_t stringLookupWork(ColumnString::OffsetsView offsets, size_t begin, size_t end)
{
    return string_lookup_work * (end - begin) + string_hash_work_per_byte * stringBytes(offsets, begin, end);
}

void hasAnyStringByComparison(const ColumnString & haystack, ColumnArray::OffsetsView offsets,
    const ColumnString & needle_column, const GenericArraySlice & needles, UInt8 * result, size_t from_row, size_t size)
{
    const auto haystack_chars = haystack.getChars();
    const auto haystack_offsets = haystack.getOffsets();
    const auto needle_chars = needle_column.getChars();
    const auto needle_offsets = needle_column.getOffsets();

    size_t prev_offset = offsets[static_cast<ssize_t>(from_row) - 1];
    for (size_t row = from_row; row < size; ++row)
    {
        UInt8 found = 0;
        for (size_t i = needles.begin; i < needles.begin + needles.size && !found; ++i)
            found = rowHasNeedle(haystack_chars, haystack_offsets, prev_offset, offsets[row], stringAt(needle_chars, needle_offsets, i));
        result[row] = found;
        prev_offset = offsets[row];
    }
}

/// Looks every element up in a hash set of the needles, or compares it with each one when the set would not pay off.
/// Returns false to leave columns other than String to the generic path.
bool hasAnyStringInConstNeedles(const GenericArraySource & first, const GenericArraySource & second, UInt8 * result, size_t size)
{
    const auto * haystack = typeid_cast<const ColumnString *>(&first.elements);
    const auto * needle_column = typeid_cast<const ColumnString *>(&second.elements);
    if (!haystack || !needle_column)
        return false;

    const GenericArraySlice needles = second.getWhole();
    const NeedleSearch needle_search = chooseNeedleSearch(*needle_column, needles, size);
    if (needle_search == NeedleSearch::Compare)
    {
        hasAnyStringByComparison(*haystack, first.offsets, *needle_column, needles, result, 0, size);
        return true;
    }
    const auto haystack_chars = haystack->getChars();
    const auto haystack_offsets = haystack->getOffsets();
    const size_t needles_end = needles.begin + needles.size;
    /// The first needle not searched in the row where the search stopped.
    size_t resume_needle = needles.begin;

    auto lookup_rows = [&](size_t from_row, auto && try_search, auto && add_lookup_work)
    {
        /// The searched rows predict the rest of the block, which must be longer for the set to pay off.
        bool use_set = size - from_row > from_row;
        std::bitset<max_needle_size + 1> needle_lengths;
        for (size_t i = needles.begin; i < needles_end && use_set; ++i)
        {
            const size_t needle_size = needle_column->getDataAt(i).size();
            use_set = needle_size <= max_needle_size;
            if (use_set)
                needle_lengths[needle_size] = true;
        }
        if (!use_set)
        {
            const size_t begin = first.offsets[static_cast<ssize_t>(from_row) - 1];
            result[from_row]
                = findNeedle(*haystack, begin, first.offsets[from_row], *needle_column, resume_needle, needles_end) < needles_end;
            hasAnyStringByComparison(*haystack, first.offsets, *needle_column, needles, result, from_row + 1, size);
            return;
        }
        HashSet<std::string_view> needle_set(ConstArrayLookup::hashTableReserve<HashSet<std::string_view>>(needles.size));
        for (size_t i = needles.begin; i < needles_end; ++i)
            needle_set.insert(needle_column->getDataAt(i));

        const auto & offsets = first.offsets;
        for (size_t row = from_row; row < size; ++row)
        {
            if (try_search(row))
                continue;
            const size_t begin = offsets[static_cast<ssize_t>(row) - 1];
            size_t j = begin;
            UInt8 found = 0;
            for (; j < offsets[row] && !found; ++j)
            {
                const std::string_view element = stringAt(haystack_chars, haystack_offsets, j);
                found = element.size() <= max_needle_size && needle_lengths[element.size()] && needle_set.has(element);
            }
            add_lookup_work(stringLookupWork(haystack_offsets, begin, j));
            result[row] = found;
        }
    };

    if (needle_search == NeedleSearch::Lookup)
    {
        lookup_rows(0, [](size_t) { return false; }, [](size_t) {});
        return true;
    }

    const std::string_view first_needle = needle_column->getDataAt(needles.begin);
    auto search_row = [&](size_t row, size_t begin, size_t end, ConstArrayLookup::Work & work) ALWAYS_INLINE
    {
        /// The first needle often settles the row. Such a row is not counted, so that it costs what a plain comparison does.
        UInt8 found = rowHasNeedle(haystack_chars, haystack_offsets, begin, end, first_needle);
        if (!found && begin != end)
        {
            const size_t needle_work = (end - begin) * string_compare_work;
            work.table += stringLookupWork(haystack_offsets, begin, end);
            work.search += needle_work;
            if (work.exceeded())
            {
                resume_needle = needles.begin + 1;
                return false;
            }
            const size_t allowed_needles = (work.allowed() - work.search) / needle_work;
            const size_t searched_end = needles.size - 1 <= allowed_needles
                ? needles_end
                : std::min(needles_end, needles.begin + 1 + allowed_needles + 1);
            const size_t i = findNeedle(*haystack, begin, end, *needle_column, needles.begin + 1, searched_end);
            found = i < searched_end;
            work.search += (i + found - needles.begin - 1) * needle_work;
            if (!found && searched_end < needles_end)
            {
                resume_needle = searched_end;
                return false;
            }
        }
        result[row] = found;
        return true;
    };

    const size_t build_work
        = string_build_work * needles.size + string_hash_work_per_byte * stringBytes(needle_column->getOffsets(), needles.begin, needles_end);
    ConstArrayLookup::searchThenLookup(first.offsets, size, build_work, search_row, lookup_rows);
    return true;
}

struct ArrayHasAnySelectArraySourcePair : public ArraySourcePairSelector<ArrayHasAnySelectArraySourcePair>
{
    template <typename FirstSource, typename SecondSource>
    static void callFunction(FirstSource && first,
                             bool is_second_const, bool is_second_nullable, SecondSource && second,
                             UInt8 * result, size_t size)
    {
        using SourceType = typename std::decay_t<SecondSource>;

        if (is_second_nullable)
        {
            using NullableSource = NullableArraySource<SourceType>;

            if (is_second_const)
                arrayAllAny<ArraySearchType::Any>(first, static_cast<ConstSource<NullableSource> &>(second), result, size);
            else
                arrayAllAny<ArraySearchType::Any>(first, static_cast<NullableSource &>(second), result, size);
        }
        else
        {
            if (is_second_const)
            {
                if constexpr (std::is_same_v<std::decay_t<FirstSource>, GenericArraySource>
                    && std::is_same_v<SourceType, GenericArraySource>)
                {
                    if (hasAnyStringInConstNeedles(first, second, result, size))
                        return;
                }
                arrayAllAny<ArraySearchType::Any>(first, static_cast<ConstSource<SourceType> &>(second), result, size);
            }
            else
                arrayAllAny<ArraySearchType::Any>(first, second, result, size);
        }
    }

    template <typename Source>
    static void selectSourcePair(bool is_first_const, bool is_first_nullable, Source && first,
                                 bool is_second_const, bool is_second_nullable, Source && second,
                                 UInt8 * result, size_t size)
    {
        using SourceType = typename std::decay_t<Source>;

        if (ConstArrayLookup::tryExecute<ArraySearchType::Any>(
                first, is_first_const, is_first_nullable, second, is_second_const, is_second_nullable, result, size))
            return;

        if (is_first_nullable)
        {
            using NullableSource = NullableArraySource<SourceType>;

            if (is_first_const)
                callFunction(static_cast<ConstSource<NullableSource> &>(first), is_second_const, is_second_nullable, second, result, size);
            else
                callFunction(static_cast<NullableSource &>(first), is_second_const, is_second_nullable, second, result, size);
        }
        else
        {
            if (is_first_const)
                callFunction(static_cast<ConstSource<SourceType> &>(first), is_second_const, is_second_nullable, second, result, size);
            else
                callFunction(first, is_second_const, is_second_nullable, second, result, size);
        }
    }
};

}

void sliceHasAny(IArraySource & first, IArraySource & second, ColumnUInt8 & result)
{
    ArrayHasAnySelectArraySourcePair::select(first, second, result.getData().data(), result.size());
}

}
