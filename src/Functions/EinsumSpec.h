#pragma once

#include <Common/VectorWithMemoryTracking.h>

#include <limits>
#include <span>
#include <string>
#include <string_view>

namespace DB
{

/// Parsed subscripts of the function `einsum`, like `ik,kj->ij`.
struct EinsumSpec
{
    using Indices = VectorWithMemoryTracking<size_t>;

    /// The size of an index of an `Array`, if only the data tells it.
    static constexpr size_t UNKNOWN_SIZE = std::numeric_limits<size_t>::max();

    /// Indices are numbered in the order of the first appearance.
    VectorWithMemoryTracking<Indices> inputs;
    Indices output;
    /// The indices that are not in the output: the result is the sum over them.
    Indices contracted;
    /// Zero for the dimensions of `...`, which have no letters.
    VectorWithMemoryTracking<char> letters;

    [[nodiscard]] size_t numIndices() const { return letters.size(); }

    /// The index for messages about errors.
    [[nodiscard]] std::string getIndexName(size_t index) const { return letters[index] ? std::string(1, letters[index]) : "..."; }
};

/** `ranks` are the numbers of dimensions of the tensors, which tell how many dimensions `...` stands for.
  * The dimensions of `...` of different tensors are aligned at the end, and a tensor can have fewer of them than the others.
  */
EinsumSpec parseEinsumSpec(std::string_view str, std::span<const size_t> ranks);

}
