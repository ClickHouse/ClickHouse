#include <Common/levenshteinDistanceWeighted.h>

#include <Common/Exception.h>
#include <Interpreters/CancellationBudget.h>
#include <base/extended_types.h>

#include <algorithm>

namespace DB
{

namespace ErrorCodes
{
    extern const int SIZES_OF_ARRAYS_DONT_MATCH;
}

namespace
{

/// The three ways to compare the elements, see `LevenshteinArrays`.
/// `startRow` is called for an element of the right array, and then `isEqual` for the elements of the left array.

struct ComparerByRows
{
    const LevenshteinArrays & arrays;
    UInt8 * equal;

    void startRow(size_t j) const
    {
        arrays.compare_row(arrays.lhs, arrays.lhs_size, static_cast<const char *>(arrays.rhs) + j * arrays.element_size, equal);
    }

    [[nodiscard]] bool isEqual(size_t i) const { return equal[i]; }
};

struct ComparerOfStrings
{
    const std::string_view * lhs;
    const std::string_view * rhs;
    std::string_view rhs_element;

    void startRow(size_t j) { rhs_element = rhs[j]; }
    [[nodiscard]] bool isEqual(size_t i) const { return lhs[i] == rhs_element; }
};

struct ComparerOneByOne
{
    const LevenshteinArrays & arrays;
    const char * rhs_element = nullptr;

    void startRow(size_t j) { rhs_element = static_cast<const char *>(arrays.rhs) + j * arrays.element_size; }

    [[nodiscard]] bool isEqual(size_t i) const
    {
        return arrays.compare_one(static_cast<const char *>(arrays.lhs) + i * arrays.element_size, rhs_element);
    }
};

/// The left array is not longer than the right one, and none of them is empty.
template <class Accumulator, class Comparer>
Float64 fillMatrix(
    Comparer comparer,
    std::span<const Accumulator> lhs_weights,
    std::span<const Accumulator> rhs_weights,
    PODArray<Accumulator> & row,
    size_t units_per_comparison,
    CancellationBudget & budget)
{
    const size_t m = lhs_weights.size();
    const size_t n = rhs_weights.size();

    row.resize(m + 1);

    row[0] = 0;
    for (size_t i = 1; i <= m; ++i)
        row[i] = row[i - 1] + lhs_weights[i - 1];

    for (size_t j = 1; j <= n; ++j)
    {
        budget.chargeUnits(m * units_per_comparison);

        comparer.startRow(j - 1);

        /// A copy: the compiler cannot know that the weights are not in `row`, which is written in the loop.
        const Accumulator rhs_weight = rhs_weights[j - 1];

        Accumulator prev = row[0];
        row[0] += rhs_weight;
        for (size_t i = 1; i <= m; ++i)
        {
            Accumulator old = row[i];
            if (comparer.isEqual(i - 1))
            {
                row[i] = prev;
                prev = old;
                continue;
            }

            const Accumulator lhs_weight = lhs_weights[i - 1];
            row[i] = std::min(
                {old + rhs_weight, // deletion
                 row[i - 1] + lhs_weight, // insertion
                 prev + lhs_weight + rhs_weight}); // substitution
            prev = old;
        }
    }

    return static_cast<Float64>(row[m]);
}

}

template <class Accumulator>
Float64 LevenshteinDistanceWeighted<Accumulator>::calculate(
    LevenshteinArrays arrays,
    std::span<const Accumulator> lhs_weights,
    std::span<const Accumulator> rhs_weights,
    CancellationBudget & budget)
{
    if (arrays.lhs_size != lhs_weights.size() || arrays.rhs_size != rhs_weights.size())
        throw Exception(
            ErrorCodes::SIZES_OF_ARRAYS_DONT_MATCH,
            "Sizes of arrays don't match: {} != {} or {} != {}",
            arrays.lhs_size,
            lhs_weights.size(),
            arrays.rhs_size,
            rhs_weights.size());

    auto sum_span = [](const std::span<const Accumulator> & span) -> Accumulator
    {
        Accumulator sum = 0;
        for (const auto & weight : span)
            sum += weight;
        return sum;
    };
    if (arrays.lhs_size == 0 || arrays.rhs_size == 0)
    {
        return static_cast<Float64>(sum_span(lhs_weights) + sum_span(rhs_weights));
    }

    // Consume minimum memory by allocating sliding vector for min `m`
    if (arrays.lhs_size > arrays.rhs_size)
    {
        std::swap(arrays.lhs, arrays.rhs);
        std::swap(arrays.lhs_size, arrays.rhs_size);
        std::swap(lhs_weights, rhs_weights);
    }

    if (arrays.compare_row)
    {
        equal.resize(arrays.lhs_size);
        return fillMatrix(ComparerByRows{arrays, equal.data()}, lhs_weights, rhs_weights, row, arrays.units_per_comparison, budget);
    }

    if (arrays.compare_one)
        return fillMatrix(ComparerOneByOne{arrays}, lhs_weights, rhs_weights, row, arrays.units_per_comparison, budget);

    return fillMatrix(
        ComparerOfStrings{static_cast<const std::string_view *>(arrays.lhs), static_cast<const std::string_view *>(arrays.rhs), {}},
        lhs_weights,
        rhs_weights,
        row,
        arrays.units_per_comparison,
        budget);
}

/// See `arrayLevenshtein.cpp` about the accumulators.
template class LevenshteinDistanceWeighted<Int64>;
template class LevenshteinDistanceWeighted<Float64>;
template class LevenshteinDistanceWeighted<Int256>;
template class LevenshteinDistanceWeighted<wide::integer<512, signed>>;

}
