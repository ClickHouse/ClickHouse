#pragma once
#include <memory>
#include <optional>
#include <Core/ColumnNumbers.h>
#include <Core/Field.h>
#include <Processors/IAccumulatingTransform.h>
#include <Processors/Transforms/AggregatingTransform.h>
#include <Processors/Transforms/finalizeChunk.h>

#include <unordered_map>
#include <vector>

namespace DB
{

struct GroupByModifierTransform : public IAccumulatingTransform
{
    GroupByModifierTransform(
        SharedHeader header,
        AggregatingTransformParamsPtr params_,
        bool use_nulls_,
        std::unordered_map<String, Field> constant_key_values_ = {}); // STYLE_CHECK_ALLOW_STD_CONTAINERS

protected:
    void consume(Chunk chunk) override;

    void mergeConsumed();

    Chunk merge(Chunks && chunks, bool is_input, bool final);

    MutableColumnPtr getColumnWithDefaults(size_t key, size_t n) const;

    /// The number of leading grouping keys that are removable constants (the planner keeps them
    /// for ROLLUP and CUBE and reports them in `constant_key_values`), and the constant-key mask
    /// in the cube's reverse-bit layout.
    size_t leadingConstantKeys() const;
    UInt64 constantKeysMask() const;

    /// A synthetic row over the intermediate header for an empty input: aggregate positions
    /// get freshly created empty states (so finalized aggregates report their empty-input
    /// values, count() = 0); a key position in `keys_in_set` keeps its constant value (only
    /// constant keys can be in a synthesized set); other key positions take their type
    /// default (NULL with group_by_use_nulls, the smallest member for enums).
    Chunk makeGrandTotalRow(const ColumnsMask & aggregates_mask, const ColumnsMask & keys_in_set);

    AggregatingTransformParamsPtr params;

    bool use_nulls;

    ColumnNumbers keys;

    std::unique_ptr<Aggregator> output_aggregator;

    Block intermediate_header;
    /// The header of a generated chunk after `finalizeChunk`, without `__grouping_set`.
    const Block finalized_header;

    Chunks consumed_chunks;
    Chunk current_chunk;

    bool saw_input = false;

    /// The removable constant grouping keys and their values, indexed by position in `keys`
    /// (empty when the key is not a removable constant), and by column position in
    /// `intermediate_header`.
    std::vector<std::optional<Field>> constant_key_values; // STYLE_CHECK_ALLOW_STD_CONTAINERS
    std::vector<std::optional<Field>> constant_key_values_by_column; // STYLE_CHECK_ALLOW_STD_CONTAINERS
};

/// Takes blocks after grouping, with non-finalized aggregate functions.
/// Calculates subtotals and grand totals values for a set of columns.
class RollupTransform final : public GroupByModifierTransform
{
public:
    RollupTransform(
        SharedHeader header,
        AggregatingTransformParamsPtr params,
        bool use_nulls_,
        std::unordered_map<String, Field> constant_key_values_ = {}); // STYLE_CHECK_ALLOW_STD_CONTAINERS
    String getName() const override { return "RollupTransform"; }

protected:
    Chunk generate() override;

private:
    const ColumnsMask aggregates_mask;

    size_t last_removed_key = 0;
    size_t set_counter = 0;
    /// Empty-input synthesis: the leading constant-key grouping sets, then the grand total.
    bool synthesizing = false;
    bool synthesis_done = false;
    size_t synthesis_level = 0;
    /// The legacy analyzer strips constant keys, leaving none: the aggregation's keyless row is
    /// passed through as the constant-key level and re-merged once into the empty-set row.
    bool keyless_row_merged = false;
};

}
