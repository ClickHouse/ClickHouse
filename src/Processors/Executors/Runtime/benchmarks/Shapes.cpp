#include <Processors/Executors/Runtime/benchmarks/Shapes.h>
#include <Processors/Formats/Impl/NullFormat.h>
#include <Processors/QueryPlan/AggregatingStep.h>
#include <Processors/QueryPlan/BuildQueryPipelineSettings.h>
#include <Processors/QueryPlan/ExpressionStep.h>
#include <Processors/QueryPlan/JoinStep.h>
#include <Processors/QueryPlan/LimitStep.h>
#include <Processors/QueryPlan/Optimizations/QueryPlanOptimizationSettings.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <Processors/QueryPlan/ReadFromPreparedSource.h>
#include <Processors/QueryPlan/SortingStep.h>
#include <Processors/QueryPlan/UnionStep.h>
#include <Processors/Sources/DelayedSource.h>
#include <Processors/Sources/SourceFromChunks.h>

#include <QueryPipeline/Pipe.h>
#include <QueryPipeline/QueryPipeline.h>
#include <QueryPipeline/QueryPipelineBuilder.h>

#include <Functions/FunctionFactory.h>

#include <Interpreters/ActionsDAG.h>
#include <Interpreters/Context.h>
#include <Interpreters/HashJoin/HashJoin.h>
#include <Interpreters/JoinSpec.h>
#include <Interpreters/TableJoin.h>

#include <DataTypes/DataTypesNumber.h>

#include <Columns/ColumnsNumber.h>

#include <Core/Block.h>
#include <Core/Joins.h>
#include <Core/SortDescription.h>

#include <algorithm>
#include <initializer_list>
#include <string>

namespace DB::Runtime::Bench
{

namespace
{

SharedHeader numbersHeader()
{
    return std::make_shared<const Block>(Block{ColumnWithTypeAndName(ColumnUInt64::create(), make_intrusive<DataTypeUInt64>(), "number")});
}

Pipe numbersSource(size_t chunks, size_t rows_per_chunk, UInt64 first, UInt64 stride)
{
    Chunks result;
    for (size_t chunk = 0; chunk < chunks; ++chunk)
    {
        auto column = ColumnUInt64::create(rows_per_chunk);
        auto & values = column->getData();
        for (size_t row = 0; row < rows_per_chunk; ++row)
            values[row] = first + (chunk * rows_per_chunk + row) * stride;
        result.emplace_back(Columns{std::move(column)}, rows_per_chunk);
    }
    return Pipe(std::make_shared<SourceFromChunks>(numbersHeader(), std::move(result)));
}

QueryPlan readPipe(Pipe pipe)
{
    QueryPlan plan;
    plan.addStep(std::make_unique<ReadFromPreparedSource>(std::move(pipe)));
    return plan;
}

size_t chunksPerStream(size_t streams, Load load)
{
    return std::max<size_t>(1, load.chunks / streams);
}

QueryPlan readNumbers(size_t streams, Load load, size_t width = 0)
{
    const size_t chunks = chunksPerStream(streams, load);

    Pipes pipes;
    for (size_t stream = 0; stream < streams; ++stream)
        pipes.push_back(numbersSource(chunks, load.rows_per_chunk, stream * chunks * load.rows_per_chunk, 1));

    auto pipe = Pipe::unitePipes(std::move(pipes));
    if (width > 0)
        pipe.resize(width);
    return readPipe(std::move(pipe));
}

QueryPlan readNumbersRoundRobin(size_t streams, Load load)
{
    const size_t chunks = chunksPerStream(streams, load);

    Pipes pipes;
    for (size_t stream = 0; stream < streams; ++stream)
        pipes.push_back(numbersSource(chunks, load.rows_per_chunk, stream, streams));

    return readPipe(Pipe::unitePipes(std::move(pipes)));
}

QueryPlan readNumbersUneven(size_t streams, Load load)
{
    const size_t small = chunksPerStream(2 * streams, load);
    const size_t large = small * (streams + 1);

    Pipes pipes;
    pipes.push_back(numbersSource(large, load.rows_per_chunk, 0, 1));
    for (size_t stream = 1; stream < streams; ++stream)
        pipes.push_back(numbersSource(small, load.rows_per_chunk, (large + (stream - 1) * small) * load.rows_per_chunk, 1));

    return readPipe(Pipe::unitePipes(std::move(pipes)));
}

void addFunction(
    QueryPlan & plan, ContextPtr context, const String & function_name, const String & input_name, const String & output_name,
    std::initializer_list<UInt64> constants = {})
{
    ActionsDAG dag(plan.getCurrentHeader()->getNamesAndTypesList());
    const auto type = make_intrusive<DataTypeUInt64>();

    ActionsDAG::NodeRawConstPtrs arguments{&dag.findInOutputs(input_name)};
    for (const UInt64 constant : constants)
        arguments.push_back(&dag.addColumn(type->createColumnConst(1, constant), type, std::to_string(constant)));

    const auto & result = dag.addFunction(FunctionFactory::instance().get(function_name, context), arguments, output_name);
    dag.getOutputs() = {&result};
    plan.addStep(std::make_unique<ExpressionStep>(plan.getCurrentHeader(), std::move(dag)));
}

void addFunctionChain(QueryPlan & plan, ContextPtr context, const String & function_name, const String & input_name, size_t length)
{
    String name = input_name;
    for (size_t step = 0; step < length; ++step)
    {
        const String next_name = function_name + std::to_string(step);
        addFunction(plan, context, function_name, name, next_name);
        name = next_name;
    }
}

SortDescription sortedBy(const String & column_name)
{
    SortDescription description;
    description.emplace_back(column_name);
    return description;
}

void addMerge(QueryPlan & plan, const String & column_name, size_t max_block_size)
{
    plan.addStep(std::make_unique<SortingStep>(plan.getCurrentHeader(), sortedBy(column_name), SortingStep::Settings(max_block_size)));
}

void addSort(QueryPlan & plan, const String & column_name, size_t max_block_size)
{
    plan.addStep(std::make_unique<SortingStep>(plan.getCurrentHeader(), sortedBy(column_name), /*limit=*/ 0, SortingStep::Settings(max_block_size)));
}

void addLimit(QueryPlan & plan, UInt64 limit)
{
    plan.addStep(std::make_unique<LimitStep>(plan.getCurrentHeader(), limit, 0));
}

void addAggregatingStep(
    QueryPlan & plan, const String & key_name, size_t max_block_size, size_t max_threads, const SortDescription & order, size_t in_order_max_block_bytes)
{
    Aggregator::Params params(
        Names{key_name}, AggregateDescriptions{}, /*overflow_row=*/ false, max_threads, max_block_size, 0.5f,
        /*enable_packed_string_keys=*/ true, /*enable_fixed_and_packed_string_keys=*/ true);

    plan.addStep(std::make_unique<AggregatingStep>(
        plan.getCurrentHeader(), std::move(params), GroupingSetsParamsList{}, /*final=*/ true, max_block_size, in_order_max_block_bytes,
        max_threads, max_threads, /*storage_has_evenly_distributed_read=*/ false, /*group_by_use_nulls=*/ false, order, order,
        /*should_produce_results_in_order_of_bucket_number=*/ false, /*memory_bound_merging_of_aggregation_results_enabled=*/ false,
        /*explicit_sorting_required_for_aggregation_in_order=*/ false));
}

void addAggregation(QueryPlan & plan, const String & key_name, size_t max_block_size, size_t max_threads)
{
    addAggregatingStep(plan, key_name, max_block_size, max_threads, SortDescription{}, 0);
}

void addAggregationInOrder(QueryPlan & plan, const String & key_name, size_t max_block_size, size_t max_threads)
{
    addAggregatingStep(plan, key_name, max_block_size, max_threads, sortedBy(key_name), 50'000'000);
}

void addHashJoin(
    QueryPlan & plan, ContextPtr context, QueryPlan build, const String & key_name, const String & build_key_name, size_t max_block_size,
    size_t max_streams)
{
    const auto header = plan.getCurrentHeader();
    const auto build_header = build.getCurrentHeader();

    auto table_join = std::make_shared<TableJoin>(context->getSettingsRef(), JoinAnalyzeMode::None, nullptr, nullptr);
    table_join->setJoinOperator(JoinOperator(JoinKind::Inner, JoinStrictness::All));
    table_join->getClauses().emplace_back().addKey(key_name, build_key_name, /*null_safe_comparison=*/ false);
    table_join->setInputColumns(header->getNamesAndTypesList(), build_header->getNamesAndTypesList());
    Names used_columns = header->getNames();
    used_columns.append_range(build_header->getNames());
    table_join->setUsedColumns(used_columns);

    /// The join returns all the columns of the left input and then all the columns of the right input.
    auto join_spec = std::make_shared<JoinSpec>();
    join_spec->left_header = header;
    join_spec->right_header = build_header;
    join_spec->kind = JoinKind::Inner;
    join_spec->strictness = JoinStrictness::All;
    join_spec->clauses.emplace_back().keys.push_back(
        {.left = header->getPositionByName(key_name), .right = build_header->getPositionByName(build_key_name), .null_safe = false});
    ColumnsWithTypeAndName result_columns;
    for (auto side : {JoinTableSide::Left, JoinTableSide::Right})
    {
        const auto & side_header = side == JoinTableSide::Left ? *header : *build_header;
        for (size_t position = 0; position < side_header.columns(); ++position)
        {
            join_spec->outputs.push_back({side, position});
            result_columns.push_back(side_header.getByPosition(position));
        }
    }
    join_spec->result_header = std::make_shared<const Block>(Block(std::move(result_columns)));
    join_spec->validate();
    table_join->setJoinSpec(join_spec);

    auto join = HashJoin::create(table_join, build_header, HashJoinBuildLayout::twoLevel(max_streams));
    auto step = std::make_unique<JoinStep>(
        header, build_header, std::move(join), max_block_size, 0, 0, max_streams, std::move(join_spec));

    QueryPlanPtrs sides;
    sides.push_back(std::make_unique<QueryPlan>(std::move(plan)));
    sides.push_back(std::make_unique<QueryPlan>(std::move(build)));

    plan = QueryPlan();
    plan.unitePlans(std::move(step), std::move(sides));
}

QueryPipelineBuilderPtr buildPipeline(ContextPtr context, QueryPlan & plan)
{
    QueryPlanOptimizationSettings opt_settings(context->getSettingsRef(), 0, "", ExpressionActionsSettings(context), nullptr);
    return plan.buildQueryPipeline(opt_settings, BuildQueryPipelineSettings(context), false);
}

QueryPlan readPartsInOrder(size_t streams, Load load)
{
    const size_t parts = chunksPerStream(streams, load);
    const Load parts_load{.chunks = parts, .rows_per_chunk = load.rows_per_chunk};

    QueryPlanPtrs groups;
    SharedHeaders headers;
    for (size_t stream = 0; stream < streams; ++stream)
    {
        auto group = std::make_unique<QueryPlan>(readNumbers(parts, parts_load));
        addMerge(*group, "number", load.rows_per_chunk);
        headers.push_back(group->getCurrentHeader());
        groups.push_back(std::move(group));
    }

    QueryPlan plan;
    plan.unitePlans(std::make_unique<UnionStep>(std::move(headers)), std::move(groups));
    return plan;
}

QueryPlan readDelayed(ContextPtr context, QueryPlan inner)
{
    auto header = inner.getCurrentHeader();
    auto shared_inner = std::make_shared<QueryPlan>(std::move(inner));
    auto creator = [context, shared_inner] { return std::move(*buildPipeline(context, *shared_inner)); };
    return readPipe(createDelayedPipe(header, creator, /*add_totals_port=*/ false, /*add_extremes_port=*/ false));
}

std::shared_ptr<Processors> finish(ContextPtr context, QueryPlan plan)
{
    auto builder = buildPipeline(context, plan);
    builder->resize(1);
    auto pipeline = QueryPipelineBuilder::getPipeline(std::move(*builder));
    pipeline.complete(std::make_shared<NullOutputFormat>(pipeline.getSharedHeader()));
    return std::make_shared<Processors>(pipeline.getProcessors());
}

}

std::shared_ptr<Processors> chain(ContextPtr context, size_t, Load load)
{
    auto plan = readNumbers(1, load);
    addFunction(plan, context, "intHash64", "number", "hash");
    addFunction(plan, context, "murmurHash3_64", "hash", "digest");
    addLimit(plan, load.chunks * load.rows_per_chunk);
    return finish(context, std::move(plan));
}

std::shared_ptr<Processors> fanOut(ContextPtr context, size_t streams, Load load)
{
    auto plan = readNumbers(1, load, streams);
    addFunction(plan, context, "murmurHash3_64", "number", "digest");
    return finish(context, std::move(plan));
}

std::shared_ptr<Processors> fanIn(ContextPtr context, size_t streams, Load load)
{
    auto plan = readNumbers(streams, load);
    addFunction(plan, context, "murmurHash3_64", "number", "digest");
    return finish(context, std::move(plan));
}

std::shared_ptr<Processors> hub(ContextPtr context, size_t streams, Load load)
{
    auto plan = readNumbers(streams, load);
    addAggregationInOrder(plan, "number", load.rows_per_chunk, streams);
    addFunction(plan, context, "murmurHash3_64", "number", "digest");
    return finish(context, std::move(plan));
}

std::shared_ptr<Processors> fanInMerge(ContextPtr context, size_t streams, Load load)
{
    auto plan = readNumbersRoundRobin(streams, load);
    addMerge(plan, "number", load.rows_per_chunk);
    return finish(context, std::move(plan));
}

std::shared_ptr<Processors> manySources(ContextPtr context, size_t streams, Load load)
{
    auto plan = readNumbers(load.chunks, load, streams);
    addFunction(plan, context, "intHash64", "number", "hash");
    return finish(context, std::move(plan));
}

std::shared_ptr<Processors> delayed(ContextPtr context, size_t, Load load)
{
    auto inner = readNumbers(1, load);
    addFunction(inner, context, "intHash64", "number", "hash");
    auto plan = readDelayed(context, std::move(inner));
    return finish(context, std::move(plan));
}

std::shared_ptr<Processors> fanInAggregate(ContextPtr context, size_t streams, Load load)
{
    auto plan = readNumbers(streams, load);
    addMerge(plan, "number", load.rows_per_chunk);
    addFunction(plan, context, "modulo", "number", "key", {100000});
    addAggregation(plan, "key", load.rows_per_chunk, streams);
    return finish(context, std::move(plan));
}

std::shared_ptr<Processors> aggregate(ContextPtr context, size_t streams, Load load)
{
    auto plan = readNumbers(streams, load);
    addFunction(plan, context, "modulo", "number", "key", {100000});
    addAggregation(plan, "key", load.rows_per_chunk, streams);
    return finish(context, std::move(plan));
}

std::shared_ptr<Processors> manyPartsInOrder(ContextPtr context, size_t streams, Load load)
{
    auto plan = readPartsInOrder(streams, load);
    addAggregationInOrder(plan, "number", load.rows_per_chunk, streams);
    addFunction(plan, context, "intHash64", "number", "hash");
    return finish(context, std::move(plan));
}

std::shared_ptr<Processors> earlyStop(ContextPtr context, size_t streams, Load load)
{
    auto plan = readNumbers(streams, load);
    addFunction(plan, context, "murmurHash3_64", "number", "digest");
    addLimit(plan, load.rows_per_chunk);
    return finish(context, std::move(plan));
}

std::shared_ptr<Processors> deepChain(ContextPtr context, size_t streams, Load load)
{
    auto plan = readNumbers(streams, load);
    addFunctionChain(plan, context, "intHash64", "number", 64);
    return finish(context, std::move(plan));
}

std::shared_ptr<Processors> hashJoin(ContextPtr context, size_t streams, Load load)
{
    auto build = readNumbers(streams, load);
    addFunction(build, context, "intHash64", "number", "key");

    auto plan = readNumbers(streams, load);
    addFunction(plan, context, "intHash64", "number", "hash");
    addHashJoin(plan, context, std::move(build), "hash", "key", load.rows_per_chunk, streams);
    return finish(context, std::move(plan));
}

std::shared_ptr<Processors> fullSort(ContextPtr context, size_t streams, Load load)
{
    auto plan = readNumbers(streams, load);
    addFunction(plan, context, "intHash64", "number", "hash");
    addSort(plan, "hash", load.rows_per_chunk);
    return finish(context, std::move(plan));
}

std::shared_ptr<Processors> unevenStreams(ContextPtr context, size_t streams, Load load)
{
    auto plan = readNumbersUneven(streams, load);
    addFunction(plan, context, "intHash64", "number", "hash");
    addFunction(plan, context, "murmurHash3_64", "hash", "digest");
    return finish(context, std::move(plan));
}

std::shared_ptr<Processors> repartition(ContextPtr context, size_t streams, Load load)
{
    auto plan = readNumbers(streams, load, streams);
    addFunction(plan, context, "murmurHash3_64", "number", "digest");
    return finish(context, std::move(plan));
}

}
