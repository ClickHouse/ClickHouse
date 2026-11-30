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

/// Work in `ConstArrayLookup` units, measured on x86 with 36-byte strings. A lookup takes 1000 when the element is as long as a
/// needle and far less when the length bitset rejects it, so it is estimated between 1 and `min_needles_for_lookup` comparisons.
constexpr size_t string_compare_work = 150;
constexpr size_t string_lookup_work = 400;
constexpr size_t string_build_work = 1400;

enum class NeedleSearch
{
    Compare,
    Lookup,
    SearchThenLookup,
};

/// Without the set a row may be settled by one comparison, so the set is built before the first row only when it pays off over
/// enough rows. The rows of a smaller block are compared until the set would have been cheaper.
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

bool rowHasNeedle(const ColumnString & haystack, size_t begin, size_t end, std::string_view needle)
{
    for (size_t j = begin; j < end; ++j)
    {
        const std::string_view element = haystack.getDataAt(j);
        if (memequalSmallAllowOverflow15(element.data(), element.size(), needle.data(), needle.size()))
            return true;
    }
    return false;
}

void hasAnyStringByComparison(const ColumnString & haystack, const ColumnArray::Offsets & offsets,
    const ColumnString & needle_column, const GenericArraySlice & needles, UInt8 * result, size_t from_row, size_t size)
{
    size_t prev_offset = offsets[static_cast<ssize_t>(from_row) - 1];
    for (size_t row = from_row; row < size; ++row)
    {
        UInt8 found = 0;
        for (size_t i = needles.begin; i < needles.begin + needles.size && !found; ++i)
            found = rowHasNeedle(haystack, prev_offset, offsets[row], needle_column.getDataAt(i));
        result[row] = found;
        prev_offset = offsets[row];
    }
}

/// Looks the elements up in a hash set of the needles or compares them with each one, as `chooseNeedleSearch` decides.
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
    const size_t needles_end = needles.begin + needles.size;

    auto lookup_rows = [&](size_t from_row, auto && try_search, auto && add_lookup_work)
    {
        HashSet<std::string_view> needle_set;
        std::bitset<max_needle_size + 1> needle_lengths;
        for (size_t i = needles.begin; i < needles_end; ++i)
        {
            const std::string_view needle = needle_column->getDataAt(i);
            if (needle.size() > max_needle_size)
            {
                hasAnyStringByComparison(*haystack, first.offsets, *needle_column, needles, result, from_row, size);
                return;
            }
            needle_lengths[needle.size()] = true;
            needle_set.insert(needle);
        }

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
                const std::string_view element = haystack->getDataAt(j);
                found = element.size() <= max_needle_size && needle_lengths[element.size()] && needle_set.has(element);
            }
            add_lookup_work(string_lookup_work * (j - begin));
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
        UInt8 found = rowHasNeedle(*haystack, begin, end, first_needle);
        if (!found && begin != end)
        {
            const size_t needle_work = (end - begin) * string_compare_work;
            work.table += (end - begin) * string_lookup_work;
            work.search += needle_work;
            if (work.exceeded())
                return false;
            /// The number of needles searched before the work is exceeded is computed once for the row.
            const size_t allowed_work = work.allowed() - work.search;
            const size_t searched_end = (needles.size - 1) * needle_work <= allowed_work
                ? needles_end
                : std::min(needles_end, needles.begin + 1 + allowed_work / needle_work + 1);
            size_t i = needles.begin + 1;
            for (; i < searched_end && !found; ++i)
                found = rowHasNeedle(*haystack, begin, end, needle_column->getDataAt(i));
            work.search += (i - needles.begin - 1) * needle_work;
            if (!found && searched_end < needles_end)
                return false;
        }
        result[row] = found;
        return true;
    };

    ConstArrayLookup::searchThenLookup(first.offsets, size, string_build_work * needles.size, search_row, lookup_rows);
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
