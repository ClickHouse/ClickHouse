#include <Processors/Transforms/CubeTransform.h>
#include <Processors/Transforms/TotalsHavingTransform.h>
#include <Processors/QueryPlan/AggregatingStep.h>
#include <Processors/Transforms/RollupTransform.h>

namespace DB
{
namespace ErrorCodes
{
    extern const int TOO_MANY_COLUMNS;
}

CubeTransform::CubeTransform(
    SharedHeader header,
    AggregatingTransformParamsPtr params_,
    bool use_nulls_,
    std::unordered_map<String, Field> constant_key_values_) // STYLE_CHECK_ALLOW_STD_CONTAINERS
    : GroupByModifierTransform(std::move(header), params_, use_nulls_, std::move(constant_key_values_))
    , aggregates_mask(getAggregatesMask(params->getHeader(), params->params.aggregates))
{
    if (keys.size() >= 8 * sizeof(mask))
        throw Exception(ErrorCodes::TOO_MANY_COLUMNS, "Too many keys ({}) are used for CubeTransform, the maximum is {}.", keys.size(), 8 * sizeof(mask) - 1);
}

Chunk CubeTransform::generate()
{
    if (!consumed_chunks.empty())
    {
        mergeConsumed();

        auto num_rows = current_chunk.getNumRows();
        mask = (static_cast<UInt64>(1) << keys.size()) - 1;

        current_columns = current_chunk.getColumns();
        current_zero_columns.clear();
        current_zero_columns.reserve(keys.size());

        for (auto key : keys)
            current_zero_columns.emplace_back(getColumnWithDefaults(key, num_rows));
    }

    auto gen_chunk = std::move(current_chunk);

    if (mask && gen_chunk.hasRows())
    {
        --mask;

        auto columns = current_columns;
        auto size = keys.size();
        for (size_t i = 0; i < size; ++i)
            /// Reverse bit order to support previous behaviour.
            if ((mask & (UInt64(1) << (size - i - 1))) == 0)
                columns[keys[i]] = current_zero_columns[i];

        Chunks chunks;
        chunks.emplace_back(std::move(columns), current_columns.front()->size());
        current_chunk = merge(std::move(chunks), !use_nulls, false);
    }

    else if (keys.empty() && current_chunk.hasRows())
    {
        /// The legacy analyzer strips constant CUBE keys before this step (see RollupTransform):
        /// the aggregated keyless row is the constant-key level, and the empty set is merged on
        /// top of it.
        Chunks chunks;
        auto columns = current_chunk.getColumns();
        auto num_rows = current_chunk.getNumRows();
        chunks.emplace_back(std::move(columns), num_rows);
        keyless_row_merged = true;
        gen_chunk = merge(std::move(chunks), !use_nulls, false);
    }
    /// With WITH TOTALS the empty set is the totals row, so the main result stays empty.
    else if (!gen_chunk.hasRows() && !saw_input && !keys.empty()
             && !params->params.empty_result_for_aggregation_by_empty_set
             && !params->params.overflow_row && !synthesis_done)
    {
        /// Aggregation over an empty input yields no rows to roll up, while the equivalent
        /// `GROUPING SETS` still reports one row per grouping set that aggregates without
        /// keys: every subset made only of constant keys (the planner drops those keys when
        /// aggregate functions exist, so the set loses its key), and the empty set -- unless
        /// `empty_result_for_aggregation_by_empty_set` suppresses the without-key state.
        /// Emit those rows once each, in mask order, with the set numbers they get in the
        /// non-empty flow.
        if (!synthesizing)
        {
            synthesizing = true;
            synthesis_const_mask = params->params.aggregates.empty() ? 0 : constantKeysMask();
            synthesis_mask = synthesis_const_mask;
        }

        ColumnsMask keys_in_set(intermediate_header.columns());
        const auto size = keys.size();
        for (size_t i = 0; i < size; ++i)
            /// Reverse bit order to support previous behaviour.
            if ((synthesis_mask & (UInt64(1) << (size - i - 1))) != 0)
                keys_in_set[keys[i]] = true;

        grouping_set = (static_cast<UInt64>(1) << size) - 1 - synthesis_mask;
        gen_chunk = makeGrandTotalRow(aggregates_mask, keys_in_set);

        if (synthesis_mask == 0)
            synthesis_done = true;
        else
            synthesis_mask = (synthesis_mask - 1) & synthesis_const_mask;
    }

    /// Keep the pre-finalized row so the next generate() can re-merge it into the empty-set row.
    if (keys.empty() && gen_chunk.hasRows() && !keyless_row_merged)
        current_chunk = gen_chunk.clone();

    finalizeChunk(gen_chunk, aggregates_mask, finalized_header);
    if (!gen_chunk.empty())
        gen_chunk.addColumn(0, ColumnUInt64::create(gen_chunk.getNumRows(), grouping_set++));
    return gen_chunk;
}

}
