#pragma once

#include <Columns/IColumn_fwd.h>
#include <Processors/Transforms/FilterTransform.h>

#include <cstdint>
#include <optional>

namespace DB
{

class ExpressionActions;
using ExpressionActionsPtr = std::shared_ptr<ExpressionActions>;
class IDataType;

/// Could be used when the predicate given by expression_ is true only on the one continuous range of input rows.
/// The following optimization applies: when a new chunk of data comes in, we firstly execute the expression_ only on the first and the last row -
/// if it evaluates to true on both rows then the whole chunk is immediately passed to further steps.
/// Otherwise, we apply the expression_ to all rows.
/// When `key_range_` is provided for an ascending leading key column, endpoint checks find the chunk extrema
/// `{row 0, row rows - 1}` (handling both `ReadType::InOrder` and `ReadType::InReverseOrder` monotonic chunks)
/// and compare them directly against the 1-row boundary columns `(lower, upper]`:
/// chunks wholly inside pass without cloning or expression evaluation, chunks wholly outside are dropped
/// directly, and only straddling chunks fall back to `filter_transform`.
class FilterSortedStreamByRange final : public ISimpleTransform
{
public:
    /// Half-open ascending key range `(lower, upper]` for a single leading key column.
    /// `lower` and/or `upper`, when non-null, must be 1-row columns matching the type at `column_pos`.
    struct KeyRange
    {
        size_t column_pos = 0;
        ColumnPtr lower;
        ColumnPtr upper;
    };

    static bool isSupportedKeyType(const IDataType & data_type);

    FilterSortedStreamByRange(
        SharedHeader header_,
        ExpressionActionsPtr expression_,
        String filter_column_name_,
        bool remove_filter_column_,
        bool on_totals_ = false,
        std::optional<KeyRange> key_range_ = std::nullopt);

    String getName() const override { return "FilterSortedStreamByRange"; }
    std::span<ISpillable * const> getSpillables() override { return filter_transform.getSpillables(); }
    bool hasKeyRange() const { return key_range.has_value(); }

    void transform(Chunk & chunk) override;

    void onCancel() noexcept override;

private:
    enum class KeyRangeDecision : uint8_t
    {
        NotApplicable,
        AllPass,
        AllDropped,
        Straddles,
    };

    /// If the query was killed, drops the chunk (its rows were already dropped by the inner
    /// transform if it observed the cancellation mid-evaluation) and stops pulling further input.
    /// Returns whether the cancellation was observed.
    bool stopIfCancelled(Chunk & chunk);

    KeyRangeDecision classifyByKeyRange(const Chunk & chunk) const;
    void filterFullChunk(Chunk & chunk, UInt64 rows_before_filtration);

    FilterTransform filter_transform;
    std::optional<KeyRange> key_range;
};

}
