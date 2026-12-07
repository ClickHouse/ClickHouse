#pragma once
#include <Processors/IInflatingTransform.h>
#include <Processors/Transforms/AggregatingTransform.h>
#include <Processors/Transforms/RollupTransform.h>
#include <Processors/Transforms/finalizeChunk.h>


namespace DB
{

/// Takes blocks after grouping, with non-finalized aggregate functions.
/// Calculates all subsets of columns and aggregates over them.
class CubeTransform final : public GroupByModifierTransform
{
public:
    CubeTransform(
        SharedHeader header,
        AggregatingTransformParamsPtr params,
        bool use_nulls_,
        std::unordered_map<String, Field> constant_key_values_ = {}); // STYLE_CHECK_ALLOW_STD_CONTAINERS
    String getName() const override { return "CubeTransform"; }

protected:
    Chunk generate() override;

private:
    const ColumnsMask aggregates_mask;

    Columns current_columns;
    Columns current_zero_columns;

    UInt64 mask = 0;
    UInt64 grouping_set = 0;
    /// Empty-input synthesis: the subsets made only of constant keys, then the grand total.
    bool synthesizing = false;
    bool synthesis_done = false;
    UInt64 synthesis_const_mask = 0;
    UInt64 synthesis_mask = 0;
    /// The legacy analyzer strips constant keys, leaving none: the aggregation's keyless row is
    /// passed through as the constant-key level and re-merged once into the empty-set row.
    bool keyless_row_merged = false;
};

}
