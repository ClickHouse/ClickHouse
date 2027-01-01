#pragma once

#include <base/types.h>
#include <Common/PODArray.h>

#include <span>
#include <string_view>

namespace DB
{

struct CancellationBudget;

/// Compares every element of an array with one element: `equal[i] = lhs[i] == *rhs`.
using LevenshteinCompareRowFunc = void (*)(const void * lhs, size_t lhs_size, const void * rhs, UInt8 * equal);

/// Compares two elements.
using LevenshteinCompareOneFunc = bool (*)(const void * lhs, const void * rhs);

template <class Element>
void levenshteinCompareRow(const void * lhs, size_t lhs_size, const void * rhs, UInt8 * __restrict equal)
{
    const Element * lhs_elements = static_cast<const Element *>(lhs);
    const Element rhs_element = *static_cast<const Element *>(rhs);
    for (size_t i = 0; i < lhs_size; ++i)
        equal[i] = lhs_elements[i] == rhs_element;
}

template <class Element>
bool levenshteinCompareOne(const void * lhs, const void * rhs)
{
    return *static_cast<const Element *>(lhs) == *static_cast<const Element *>(rhs);
}

/// Two arrays of elements of one type, for the distance with weights. The only thing that the calculation does with
/// the elements is comparing them, so it is not compiled for every type of the elements. There are three ways to compare:
/// - Elements that are cheap to compare (numbers): a row of the matrix at a time, with a function that is compiled
///   for the type. It is a short loop that the compiler vectorizes.
/// - Strings: one by one as the matrix is filled, by the code that is compiled for strings.
/// - Everything else: one by one as the matrix is filled, with a function that is compiled for the type.
/// Elements that are expensive to compare are not compared a row at a time: the matrix is filled at the speed of the
/// chain of dependencies between its cells, and the comparisons are done in parallel with it only if they are interleaved.
struct LevenshteinArrays
{
    const void * lhs = nullptr;
    size_t lhs_size = 0;
    const void * rhs = nullptr;
    size_t rhs_size = 0;

    /// Not used for strings.
    size_t element_size = 0;
    /// Only one of the two is set, and none for strings.
    LevenshteinCompareRowFunc compare_row = nullptr;
    LevenshteinCompareOneFunc compare_one = nullptr;

    /// The cost of comparing two elements, in the units of `CancellationBudget`.
    size_t units_per_comparison = 1;

    template <class Element>
    static LevenshteinArrays comparedByRows(std::span<const Element> lhs, std::span<const Element> rhs)
    {
        return {lhs.data(), lhs.size(), rhs.data(), rhs.size(), sizeof(Element), &levenshteinCompareRow<Element>, nullptr};
    }

    static LevenshteinArrays ofStrings(std::span<const std::string_view> lhs, std::span<const std::string_view> rhs)
    {
        return {lhs.data(), lhs.size(), rhs.data(), rhs.size(), 0, nullptr, nullptr};
    }

    template <class Element>
    static LevenshteinArrays comparedOneByOne(std::span<const Element> lhs, std::span<const Element> rhs)
    {
        return {lhs.data(), lhs.size(), rhs.data(), rhs.size(), sizeof(Element), nullptr, &levenshteinCompareOne<Element>};
    }
};

/// Levenshtein Distance with weights, is used to calculate custom distance from lhs to rhs.
/// The result is Float64 (the SQL functions return Float64).
///
/// The weights are summed in `Accumulator`. The caller converts the weights to it, and chooses it so that the sums
/// are exact and do not overflow: see the instantiations in the .cpp and `arrayLevenshtein.cpp`. So the code is
/// compiled for a few accumulators and the three ways to compare the elements, and not for every pair of the type
/// of the elements and the type of the weights. The object keeps its buffers between the calls.
template <class Accumulator>
class LevenshteinDistanceWeighted
{
public:
    Float64 calculate(
        LevenshteinArrays arrays,
        std::span<const Accumulator> lhs_weights,
        std::span<const Accumulator> rhs_weights,
        CancellationBudget & budget);

private:
    PODArray<Accumulator> row;
    PODArray<UInt8> equal;
};

}
