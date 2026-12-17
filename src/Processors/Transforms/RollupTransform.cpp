#include <Processors/Transforms/RollupTransform.h>
#include <Processors/Transforms/TotalsHavingTransform.h>
#include <AggregateFunctions/IAggregateFunction.h>
#include <Columns/ColumnNullable.h>
#include <Columns/IColumn.h>
#include <DataTypes/DataTypeAggregateFunction.h>
#include <DataTypes/IDataType.h>
#include <Interpreters/AggregateDescription.h>
#include <Interpreters/Aggregator.h>
#include <Processors/Chunk.h>
#include <Processors/QueryPlan/AggregatingStep.h>
#include <Common/Exception.h>
#include <optional>

namespace DB
{
namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

GroupByModifierTransform::GroupByModifierTransform(
    SharedHeader header,
    AggregatingTransformParamsPtr params_,
    bool use_nulls_,
    std::unordered_map<String, Field> constant_key_values_, // STYLE_CHECK_ALLOW_STD_CONTAINERS
    size_t removed_constant_keys_,
    bool synthesize_constant_levels_)
    : IAccumulatingTransform(std::move(header), std::make_shared<const Block>(generateOutputHeader(params_->getHeader(), params_->params.keys, use_nulls_)))
    , params(std::move(params_))
    , use_nulls(use_nulls_)
    , finalized_header(params->getHeader())
    , synthesize_constant_levels(synthesize_constant_levels_)
    , removed_constant_keys(removed_constant_keys_)
{
    keys.reserve(params->params.keys_size);
    for (const auto & key : params->params.keys)
        keys.emplace_back(input.getHeader().getPositionByName(key));

    intermediate_header = getOutputPort().getHeader();
    intermediate_header.erase(0);

    /// The planner keeps the removable constant GROUP BY keys for ROLLUP and CUBE (the grouping
    /// levels must survive) and passes their values here, so an empty input can synthesize the
    /// sets that lose these keys. The aggregation header is materialized, so the values cannot be
    /// recovered from the columns.
    constant_key_values.resize(keys.size());
    constant_key_values_by_column.resize(intermediate_header.columns());
    for (size_t i = 0; i < params->params.keys.size(); ++i)
    {
        if (auto it = constant_key_values_.find(params->params.keys[i]); it != constant_key_values_.end())
        {
            constant_key_values[i] = it->second;
            constant_key_values_by_column[keys[i]] = it->second;
        }
    }

    if (use_nulls)
    {
        auto output_aggregator_params = params->params;
        output_aggregator = std::make_unique<Aggregator>(intermediate_header, output_aggregator_params);
    }
}

void GroupByModifierTransform::consume(Chunk chunk)
{
    /// A zero-row chunk (e.g. from `AggregatingInOrderTransform` over an empty input) carries no
    /// aggregated state to roll up. Drop it here: it must not set `last_removed_key` (which would
    /// drive the level-up loop over an empty chunk) and must not count as input for the
    /// grand-total synthesis.
    if (chunk.hasRows())
        consumed_chunks.emplace_back(std::move(chunk));
}

void GroupByModifierTransform::mergeConsumed()
{
    if (consumed_chunks.size() > 1)
        current_chunk = merge(std::move(consumed_chunks), true, false);
    else
        current_chunk = std::move(consumed_chunks.front());

    size_t rows = current_chunk.getNumRows();
    auto columns = current_chunk.getColumns();
    if (use_nulls)
    {
        for (auto key : keys)
            columns[key] = makeNullableOrLowCardinalityNullableSafe(columns[key]);
    }
    current_chunk = Chunk{ columns, rows };

    /// A zero-row chunk (e.g. from `AggregatingInOrderTransform` over an empty input)
    /// does not count as input for the grand-total synthesis.
    if (current_chunk.getNumRows() > 0)
        saw_input = true;

    consumed_chunks.clear();
}

Chunk GroupByModifierTransform::merge(Chunks && chunks, bool is_input, bool final)
{
    auto header = is_input ? getInputPort().getHeader() : intermediate_header;

    Aggregator::AggregatedChunks agg_chunks;
    for (auto & chunk : chunks)
        agg_chunks.emplace_back(std::move(chunk));

    auto & aggregator = is_input ? params->aggregator : *output_aggregator;
    auto result = aggregator.mergeBlocks(agg_chunks, final, is_cancelled, /* dataflow_cache_updater= */ nullptr);
    return std::move(result.chunk);
}

MutableColumnPtr GroupByModifierTransform::getColumnWithDefaults(size_t key, size_t n) const
{
    auto const & col = intermediate_header.getByPosition(key);
    auto result_column = col.column->cloneEmpty();
    col.type->insertManyDefaultsInto(*result_column, n);
    return result_column;
}

size_t GroupByModifierTransform::leadingConstantKeys() const
{
    size_t leading_const = 0;
    while (leading_const < constant_key_values.size() && constant_key_values[leading_const].has_value())
        ++leading_const;
    return leading_const;
}

UInt64 GroupByModifierTransform::constantKeysMask() const
{
    UInt64 mask = 0;
    const auto size = constant_key_values.size();
    for (size_t i = 0; i < size; ++i)
        /// Reverse bit order to support previous behaviour.
        if (constant_key_values[i].has_value())
            mask |= UInt64(1) << (size - i - 1);
    return mask;
}

Chunk GroupByModifierTransform::makeGrandTotalRow(const ColumnsMask & aggregates_mask, const ColumnsMask & keys_in_set)
{
    MutableColumns columns;
    columns.reserve(intermediate_header.columns());
    for (size_t i = 0; i < intermediate_header.columns(); ++i)
    {
        const auto & column = intermediate_header.getByPosition(i);
        MutableColumnPtr new_column;
        if (aggregates_mask[i])
        {
            /// The header sample of an aggregate column is its finalized result type
            /// (`params->getHeader()` is built with final=true), so cloneEmpty() yields a
            /// plain value column (a UInt64 column for count()). Build the real
            /// aggregate-state column instead: one freshly created empty state, the same
            /// initial state `Aggregator::createAggregateStates` produces.
            const AggregateDescription * matched = nullptr;
            for (const auto & aggregate : params->params.aggregates)
                if (aggregate.column_name == column.name)
                    matched = &aggregate;

            if (!matched || !matched->function)
                throw Exception(ErrorCodes::LOGICAL_ERROR,
                    "makeGrandTotalRow: no aggregate function found for column {}", column.name);

            auto state_type = std::make_shared<DataTypeAggregateFunction>(
                matched->function, matched->function->getArgumentTypes(), matched->parameters);
            new_column = state_type->createColumn();
            new_column->insertDefault();
        }
        else if (keys_in_set[i])
        {
            /// A key of the synthesized grouping set: keep its constant value (only constant
            /// keys join such a set; a constant without a recorded value is the SQL NULL).
            new_column = column.column->cloneEmpty();
            if (constant_key_values_by_column[i].has_value() && !constant_key_values_by_column[i]->isNull())
                new_column->insert(*constant_key_values_by_column[i]);
            else
                column.type->insertDefaultInto(*new_column);
        }
        else
        {
            /// A key outside the set: the default of its type (NULL with group_by_use_nulls,
            /// the smallest member for enums), like a GROUPING SETS row over an empty input.
            new_column = column.column->cloneEmpty();
            column.type->insertDefaultInto(*new_column);
        }
        columns.push_back(std::move(new_column));
    }
    const size_t rows = columns.empty() ? 0 : 1;
    return Chunk(std::move(columns), rows);
}

RollupTransform::RollupTransform(
    SharedHeader header,
    AggregatingTransformParamsPtr params_,
    bool use_nulls_,
    std::unordered_map<String, Field> constant_key_values_, // STYLE_CHECK_ALLOW_STD_CONTAINERS
    size_t removed_constant_keys_,
    bool synthesize_constant_levels_)
    : GroupByModifierTransform(std::move(header), params_, use_nulls_, std::move(constant_key_values_), removed_constant_keys_, synthesize_constant_levels_)
    , aggregates_mask(getAggregatesMask(params->getHeader(), params->params.aggregates))
{
    /// The grouping sets of a ROLLUP over `n` keys are its `n` prefixes and the empty set.
    if (keys.empty())
        keyless_grouping_sets = removed_constant_keys + 1;
}

Chunk RollupTransform::generate()
{
    if (!consumed_chunks.empty())
    {
        mergeConsumed();
        last_removed_key = keys.size();
    }

    auto gen_chunk = std::move(current_chunk);

    if (last_removed_key && gen_chunk.hasRows())
    {
        --last_removed_key;
        auto key = keys[last_removed_key];

        auto num_rows = gen_chunk.getNumRows();
        auto columns = gen_chunk.getColumns();
        columns[key] = getColumnWithDefaults(key, num_rows);

        Chunks chunks;
        chunks.emplace_back(std::move(columns), num_rows);
        current_chunk = merge(std::move(chunks), !use_nulls, false);
    }
    else if (!gen_chunk.hasRows() && !saw_input && !keys.empty()
             && !params->params.empty_result_for_aggregation_by_empty_set && !synthesis_done)
    {
        /// Aggregation over an empty input yields no rows to roll up, while the equivalent
        /// `GROUPING SETS` still reports one row per grouping set that aggregates without
        /// keys: every prefix set made only of constant keys (the planner drops those keys
        /// when aggregate functions exist, so the set loses its key), and the empty set --
        /// unless `empty_result_for_aggregation_by_empty_set` suppresses the without-key
        /// state. Emit those rows once each, finest set first, with the set numbers they
        /// get in the non-empty flow. `WITH TOTALS` adds its own totals row on top of them,
        /// like it does for the levels of a non-empty input. The aggregation overflow row
        /// (`max_rows_to_group_by` with `group_by_overflow_mode = 'any'`) only enables the
        /// overflow bucket of `TotalsHavingTransform`: no group of an empty input can
        /// overflow, so it changes nothing here.
        if (!synthesizing)
        {
            synthesizing = true;
            synthesis_level = synthesize_constant_levels ? leadingConstantKeys() : 0;
            set_counter = keys.size() - synthesis_level;
        }

        ColumnsMask keys_in_set(intermediate_header.columns());
        for (size_t i = 0; i < synthesis_level; ++i)
            keys_in_set[keys[i]] = true;
        gen_chunk = makeGrandTotalRow(aggregates_mask, keys_in_set);

        if (synthesis_level == 0)
            synthesis_done = true;
        else
            --synthesis_level;
    }

    /// A keyless row stands for every grouping set behind it (see `keyless_grouping_sets`):
    /// keep it, not finalized, for the sets that are still to be reported.
    if (keys.empty() && gen_chunk.hasRows() && set_counter + 1 < keyless_grouping_sets)
        current_chunk = gen_chunk.clone();

    finalizeChunk(gen_chunk, aggregates_mask, finalized_header);
    if (!gen_chunk.empty())
        gen_chunk.addColumn(0, ColumnUInt64::create(gen_chunk.getNumRows(), set_counter++));
    return gen_chunk;
}

}
