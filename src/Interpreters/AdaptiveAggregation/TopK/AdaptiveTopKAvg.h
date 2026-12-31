#pragma once

#include <optional>

#include <base/types.h>
#include <Core/TypeId.h>

namespace DB
{

class AdaptiveMissBatch;
class AdaptiveTopKBins;
class IColumn;

/// A group's final `avg` is a weighted mean of its partial averages, with each non-NULL row
/// contributing weight one. The best partial average or individual value bounds the final rank
/// if the sum cannot overflow and the comparison allows for rounding. Only a merged group
/// can raise the top-K threshold.
struct AdaptiveTopKAvg
{
    static bool supports(TypeIndex type);

    /// Tracks the input size and the largest safe number of rows for this numerator.
    void addBlock(TypeIndex type, const IColumn & column, size_t begin, size_t end);
    void merge(const AdaptiveTopKAvg & other);

    /// Returns the rounding allowance in rank keys, or no bound if the numerator could overflow.
    [[nodiscard]] std::optional<UInt64> roundingAllowance(TypeIndex type) const;

    /// Maps staged numeric arguments and finalized `Float64` results to the same order.
    static UInt64 rankKey(Float64 value, bool inverted);
    static void addToBins(
        TypeIndex type, const IColumn & column, const AdaptiveMissBatch & misses, AdaptiveTopKBins & bins, bool inverted);
    static void fillResultKeys(const IColumn & values, size_t size, UInt64 * keys, bool inverted);

private:
    /// Keeps `rows * 2^-53` at most 1/8 in the rounding bound.
    static constexpr UInt64 max_rows_for_rounding = 1ULL << 50;
    UInt64 rows = 0;
    UInt64 max_rows = max_rows_for_rounding;
};

}
