#include <Processors/Transforms/RollupTransform.h>
#include <Processors/Transforms/TotalsHavingTransform.h>
#include <AggregateFunctions/IAggregateFunction.h>
#include <Columns/ColumnNullable.h>
#include <Columns/IColumn.h>
#include <DataTypes/DataTypeAggregateFunction.h>
#include <DataTypes/DataTypeEnum8.h>
#include <DataTypes/DataTypeEnum16.h>
#include <Core/Field.h>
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

GroupByModifierTransform::GroupByModifierTransform(SharedHeader header, AggregatingTransformParamsPtr params_, bool use_nulls_)
    : IAccumulatingTransform(std::move(header), std::make_shared<const Block>(generateOutputHeader(params_->getHeader(), params_->params.keys, use_nulls_)))
    , params(std::move(params_))
    , use_nulls(use_nulls_)
    , finalized_header(params->getHeader())
{
    keys.reserve(params->params.keys_size);
    for (const auto & key : params->params.keys)
        keys.emplace_back(input.getHeader().getPositionByName(key));

    intermediate_header = getOutputPort().getHeader();
    intermediate_header.erase(0);

    if (use_nulls)
    {
        auto output_aggregator_params = params->params;
        output_aggregator = std::make_unique<Aggregator>(intermediate_header, output_aggregator_params);
    }
}

void GroupByModifierTransform::consume(Chunk chunk)
{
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

Chunk GroupByModifierTransform::makeGrandTotalRow(const ColumnsMask & aggregates_mask)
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
        else
        {
            new_column = column.column->cloneEmpty();
            /// Enum columns have no member with value 0, so the plain default would be an
            /// invalid member. Insert the member with the smallest value instead, which is
            /// what a native GROUPING SETS grand-total row reads back as.
            if (const auto * enum8 = typeid_cast<const DataTypeEnum8 *>(column.type.get()))
                new_column->insert(Field(static_cast<Int8>(enum8->getValues().front().number)));
            else if (const auto * enum16 = typeid_cast<const DataTypeEnum16 *>(column.type.get()))
                new_column->insert(Field(static_cast<Int16>(enum16->getValues().front().number)));
            else
                new_column->insertDefault();
        }
        columns.push_back(std::move(new_column));
    }
    const size_t rows = columns.empty() ? 0 : 1;
    return Chunk(std::move(columns), rows);
}

RollupTransform::RollupTransform(SharedHeader header, AggregatingTransformParamsPtr params_, bool use_nulls_)
    : GroupByModifierTransform(std::move(header), params_, use_nulls_)
    , aggregates_mask(getAggregatesMask(params->getHeader(), params->params.aggregates))
{}

Chunk RollupTransform::generate()
{
    if (!consumed_chunks.empty())
    {
        mergeConsumed();
        last_removed_key = keys.size();
    }

    auto gen_chunk = std::move(current_chunk);

    /// Constant-only grouping keys stay as const columns: a grand-total row over them is
    /// suppressed by `empty_result_for_aggregation_by_constant_keys_on_empty_set`, which
    /// the equivalent GROUPING SETS query honors through the planner.
    const bool all_keys_const = std::all_of(keys.begin(), keys.end(), [&](size_t key)
    {
        return isColumnConst(*intermediate_header.getByPosition(key).column);
    });

    if (last_removed_key && !gen_chunk.empty())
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
    else if (gen_chunk.empty() && !saw_input && !keys.empty() && !generated_grand_total
             && !params->params.empty_result_for_aggregation_by_empty_set
             && !all_keys_const)
    {
        /// Aggregation over an empty input yields no rows to roll up, while the equivalent
        /// `GROUPING SETS ((c0), ())` still reports the grand-total row (the Aggregator creates
        /// its without-key state eagerly). Emit that row once: keys take their default values
        /// and aggregate states are freshly created, so finalized aggregates report their
        /// empty-input values (count() = 0). The grand-total set is the last grouping set of a
        /// ROLLUP, numbered `keys.size()`.
        ///
        /// With `empty_result_for_aggregation_by_empty_set = 1` the empty grouping set produces
        /// no row either, so nothing is emitted here (see AggregatingTransform).
        generated_grand_total = true;
        set_counter = keys.size();
        gen_chunk = makeGrandTotalRow(aggregates_mask);
    }

    finalizeChunk(gen_chunk, aggregates_mask, finalized_header);
    if (!gen_chunk.empty())
        gen_chunk.addColumn(0, ColumnUInt64::create(gen_chunk.getNumRows(), set_counter++));
    return gen_chunk;
}

}
