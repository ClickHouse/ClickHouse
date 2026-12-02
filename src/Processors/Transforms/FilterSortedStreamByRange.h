#pragma once

#include <Processors/Transforms/FilterTransform.h>

#include <optional>

namespace DB
{

class ExpressionActions;
using ExpressionActionsPtr = std::shared_ptr<ExpressionActions>;

/// Could be used when the predicate given by expression_ is true only on the one continuous range of input rows.
/// The following optimization applies: when a new chunk of data comes in, we firstly execute the expression_ only on the first and the last row -
/// if it evaluates to true on both rows then the whole chunk is immediately passed to further steps.
/// Otherwise, we apply the expression_ to all rows.
class FilterSortedStreamByRange final : public ISimpleTransform
{
public:
    /// Ascending `(lower, upper]` on a `Tuple(UInt64, LowCardinality(UUID))` key.
    struct KeyRange
    {
        size_t column_position;
        ColumnPtr lower;
        ColumnPtr upper;
    };

    FilterSortedStreamByRange(
        SharedHeader header_,
        ExpressionActionsPtr expression_,
        String filter_column_name_,
        bool remove_filter_column_,
        bool on_totals_ = false,
        std::optional<KeyRange> key_range_ = std::nullopt);

    String getName() const override { return "FilterSortedStreamByRange"; }
    std::span<ISpillable * const> getSpillables() override { return filter_transform.getSpillables(); }

    void transform(Chunk & chunk) override;

    void onCancel() noexcept override;

private:
    /// If the query was killed, drops the chunk (its rows were already dropped by the inner
    /// transform if it observed the cancellation mid-evaluation) and stops pulling further input.
    /// Returns whether the cancellation was observed.
    bool stopIfCancelled(Chunk & chunk);

    bool tryFilterByKeyRange(Chunk & chunk);
    void filterFullChunk(Chunk & chunk, size_t rows_before_filtration);

    FilterTransform filter_transform;
    const std::optional<KeyRange> key_range;
};


}
