#include <gtest/gtest.h>

#include <Columns/ColumnsNumber.h>
#include <Core/Block.h>
#include <DataTypes/DataTypesNumber.h>
#include <Functions/FunctionFactory.h>
#include <Interpreters/ActionsDAG.h>
#include <Interpreters/Cache/QueryConditionCache.h>
#include <Interpreters/Cache/QueryConditionCacheDelta.h>
#include <Interpreters/Context.h>
#include <Processors/Executors/PullingPipelineExecutor.h>
#include <Processors/QueryPlan/BuildQueryPipelineSettings.h>
#include <Processors/QueryPlan/FilterStep.h>
#include <Processors/Sources/SourceFromSingleChunk.h>
#include <Processors/Transforms/FilterTransform.h>
#include <QueryPipeline/QueryPipelineBuilder.h>
#include <Common/ThreadStatus.h>
#include <Common/tests/gtest_global_context.h>
#include <Common/tests/gtest_global_register.h>

using namespace DB;

/// A per-query query condition cache sink must receive the granules without matches from every
/// `FilterTransform` of a `FilterStep`, including those built for the atoms of a split `AND` chain,
/// and the global cache must receive none.
TEST(FilterStepQueryConditionCacheSink, SplitAndChainWritesToSink)
{
    MainThreadStatus::getInstance();
    tryRegisterFunctions();

    auto context = getContext().context;
    if (!context->getQueryConditionCache())
        context->setQueryConditionCache("LRU", 1 << 20, 0.5);
    auto global_cache = context->getQueryConditionCache();
    global_cache->clear();

    auto type = make_intrusive<DataTypeUInt64>();
    auto header = std::make_shared<const Block>(Block({{type->createColumn(), type, "x"}}));

    /// x > 5 AND x < 10: the row x = 0 is dropped by the first atom already.
    ActionsDAG dag(header->getNamesAndTypesList());
    const auto * x = dag.getInputs().front();
    const auto & five = dag.addColumn(type->createColumnConst(1, UInt64(5)), type, "five");
    const auto & ten = dag.addColumn(type->createColumnConst(1, UInt64(10)), type, "ten");
    const auto & greater = dag.addFunction(FunctionFactory::instance().get("greater", context), {x, &five}, "g");
    const auto & less = dag.addFunction(FunctionFactory::instance().get("less", context), {x, &ten}, "l");
    const auto & both = dag.addFunction(FunctionFactory::instance().get("and", context), {&greater, &less}, "f");
    dag.getOutputs() = {x, &both};

    FilterStep step(header, std::move(dag), "f", /*remove_filter_column_=*/ true);
    step.setConditionForQueryConditionCache(42, "x > 5 AND x < 10");

    auto column = ColumnUInt64::create();
    column->insertValue(0);
    Chunk chunk(Columns{std::move(column)}, 1);
    chunk.getChunkInfos().add(std::make_shared<MarkRangesInfo>(UUIDHelpers::generateV4(), "all_1_1_0", 1, false, MarkRanges{{0, 1}}));

    QueryPipelineBuilder builder;
    builder.init(Pipe(std::make_shared<SourceFromSingleChunk>(header, std::move(chunk))));

    auto sink = std::make_shared<QueryConditionCacheDelta>();
    BuildQueryPipelineSettings settings(context);
    settings.enable_multiple_filters_transforms_for_and_chain = true;
    settings.query_condition_cache_sink = sink;
    step.transformPipeline(builder, settings);

    auto pipeline = QueryPipelineBuilder::getPipeline(std::move(builder));
    PullingPipelineExecutor executor(pipeline);
    Chunk out;
    while (executor.pull(out))
    {
    }

    EXPECT_EQ(sink->getEntries().size(), 1u);
    EXPECT_TRUE(global_cache->dump().empty());
}
