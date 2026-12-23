#include <gtest/gtest.h>

#include <Columns/ColumnsNumber.h>
#include <Core/Block.h>
#include <Core/QueryPlanProtocolDefines.h>
#include <DataTypes/DataTypesNumber.h>
#include <Functions/FunctionFactory.h>
#include <IO/ReadBufferFromString.h>
#include <IO/WriteBufferFromString.h>
#include <Interpreters/ActionsDAG.h>
#include <Interpreters/Cache/QueryConditionCache.h>
#include <Interpreters/Cache/QueryConditionCacheDelta.h>
#include <Interpreters/Context.h>
#include <Interpreters/SetSerialization.h>
#include <Processors/Executors/PullingPipelineExecutor.h>
#include <Processors/QueryPlan/BuildQueryPipelineSettings.h>
#include <Processors/QueryPlan/FilterStep.h>
#include <Processors/QueryPlan/QueryPlanSerializationSettings.h>
#include <Processors/QueryPlan/Serialization.h>
#include <Processors/Sources/SourceFromSingleChunk.h>
#include <Processors/Transforms/FilterTransform.h>
#include <QueryPipeline/QueryPipelineBuilder.h>
#include <Common/ThreadStatus.h>
#include <Common/assert_cast.h>
#include <Common/tests/gtest_global_context.h>
#include <Common/tests/gtest_global_register.h>

using namespace DB;

/// Where a `FilterStep` records the granules without matches: into the per-query sink when one is set,
/// otherwise into the shared cache, and never into the shared cache under a key read from a serialized plan.

namespace
{

struct Recorded
{
    size_t sink_entries = 0;
    size_t global_entries = 0;
};

SharedHeader makeHeader()
{
    auto type = make_intrusive<DataTypeUInt64>();
    return std::make_shared<const Block>(Block({{type->createColumn(), type, "x"}}));
}

/// x > 5 AND x < 10, with the cache key of that condition.
std::unique_ptr<FilterStep> makeStep(const SharedHeader & header, const ContextPtr & context)
{
    auto type = make_intrusive<DataTypeUInt64>();
    ActionsDAG dag(header->getNamesAndTypesList());
    const auto * x = dag.getInputs().front();
    const auto & five = dag.addColumn(type->createColumnConst(1, UInt64(5)), type, "five");
    const auto & ten = dag.addColumn(type->createColumnConst(1, UInt64(10)), type, "ten");
    const auto & greater = dag.addFunction(FunctionFactory::instance().get("greater", context), {x, &five}, "g");
    const auto & less = dag.addFunction(FunctionFactory::instance().get("less", context), {x, &ten}, "l");
    const auto & both = dag.addFunction(FunctionFactory::instance().get("and", context), {&greater, &less}, "f");
    dag.getOutputs() = {x, &both};

    auto step = std::make_unique<FilterStep>(header, std::move(dag), "f", /*remove_filter_column_=*/ true);
    step->setConditionForQueryConditionCache(42, "x > 5 AND x < 10");
    return step;
}

/// The step as a node receiving the plan sees it: serialized and read back with step version 1.
std::unique_ptr<FilterStep> throughSerializedPlan(const FilterStep & step, const SharedHeader & header, const ContextPtr & context)
{
    WriteBufferFromOwnString out;
    SerializedSetsRegistry serialized_sets;
    IQueryPlanStep::Serialization serialization{
        out, serialized_sets, QueryPlanSerializationVersion(DBMS_QUERY_PLAN_SERIALIZATION_VERSION), /*step_version_=*/ 1, false, header.get()};
    step.serialize(serialization);

    ReadBufferFromString in(out.str());
    DeserializedSetsRegistry deserialized_sets;
    SharedHeaders input_headers{header};
    QueryPlanSerializationSettings settings;
    IQueryPlanStep::Deserialization deserialization{
        in, deserialized_sets, context, input_headers, header, settings,
        QueryPlanSerializationVersion(DBMS_QUERY_PLAN_SERIALIZATION_VERSION), /*step_version_=*/ 1};
    auto restored = FilterStep::deserialize(deserialization);
    return std::unique_ptr<FilterStep>(assert_cast<FilterStep *>(restored.release()));
}

/// Runs the step over one granule holding x = 0, which no row of the condition matches.
Recorded run(FilterStep & step, const SharedHeader & header, const ContextPtr & context, const QueryConditionCacheSinkPtr & sink)
{
    auto global_cache = context->getQueryConditionCache();
    global_cache->clear();

    auto column = ColumnUInt64::create();
    column->insertValue(0);
    Chunk chunk(Columns{std::move(column)}, 1);
    chunk.getChunkInfos().add(std::make_shared<MarkRangesInfo>(UUIDHelpers::generateV4(), "all_1_1_0", 1, false, MarkRanges{{0, 1}}));

    QueryPipelineBuilder builder;
    builder.init(Pipe(std::make_shared<SourceFromSingleChunk>(header, std::move(chunk))));

    BuildQueryPipelineSettings settings(context);
    /// The first atom drops the row, so this also covers the transforms of a split `AND` chain.
    settings.enable_multiple_filters_transforms_for_and_chain = true;
    settings.query_condition_cache_sink = sink;
    step.transformPipeline(builder, settings);

    auto pipeline = QueryPipelineBuilder::getPipeline(std::move(builder));
    PullingPipelineExecutor executor(pipeline);
    Chunk out;
    while (executor.pull(out))
    {
    }

    Recorded recorded;
    if (auto delta = std::dynamic_pointer_cast<QueryConditionCacheDelta>(sink))
        recorded.sink_entries = delta->getEntries()->size();
    recorded.global_entries = global_cache->dump().size();
    global_cache->clear();
    return recorded;
}

ContextPtr setUpContext()
{
    MainThreadStatus::getInstance();
    tryRegisterFunctions();
    auto context = getContext().context;
    if (!context->getQueryConditionCache())
        context->setQueryConditionCache("LRU", 1 << 20, 0.5);
    return context;
}

}

TEST(FilterStepQueryConditionCacheSink, LocalKeyWritesToSharedCacheWithoutSink)
{
    auto context = setUpContext();
    auto header = makeHeader();
    auto step = makeStep(header, context);

    auto recorded = run(*step, header, context, nullptr);
    EXPECT_EQ(recorded.global_entries, 1u);
}

TEST(FilterStepQueryConditionCacheSink, SplitAndChainWritesToSink)
{
    auto context = setUpContext();
    auto header = makeHeader();
    auto step = makeStep(header, context);

    auto recorded = run(*step, header, context, std::make_shared<QueryConditionCacheDelta>());
    EXPECT_EQ(recorded.sink_entries, 1u);
    EXPECT_EQ(recorded.global_entries, 0u);
}

/// Nothing verifies that a key from a serialized plan describes the filter, so it could poison the entries
/// of another query in the shared cache.
TEST(FilterStepQueryConditionCacheSink, PlanKeyNeverWritesToSharedCache)
{
    auto context = setUpContext();
    auto header = makeHeader();
    /// `transformPipeline` consumes the step, so each run gets its own.
    auto restored = throughSerializedPlan(*makeStep(header, context), header, context);
    ASSERT_TRUE(restored->hasConditionForQueryConditionCache());
    auto without_sink = run(*restored, header, context, nullptr);
    EXPECT_EQ(without_sink.global_entries, 0u);

    restored = throughSerializedPlan(*makeStep(header, context), header, context);
    auto with_sink = run(*restored, header, context, std::make_shared<QueryConditionCacheDelta>());
    EXPECT_EQ(with_sink.sink_entries, 1u);
    EXPECT_EQ(with_sink.global_entries, 0u);
}

/// A filter writes once per partly filtered chunk, so the delta merges the writes of one part and condition.
TEST(QueryConditionCacheDelta, MergesWritesOfOnePartAndCondition)
{
    const UUID table_id = UUIDHelpers::generateV4();
    QueryConditionCacheDelta delta;
    delta.write(table_id, "all_1_1_0", 1, "c1", MarkRanges{{5, 7}}, 10, false);
    delta.write(table_id, "all_1_1_0", 1, "c1", MarkRanges{{0, 2}, {2, 3}}, 10, false);
    delta.write(table_id, "all_1_1_0", 1, "c1", MarkRanges{{6, 9}}, 10, true);
    delta.write(table_id, "all_1_1_0", 2, "c2", MarkRanges{{1, 2}}, 10, false);
    delta.write(table_id, "all_2_2_0", 1, "c1", MarkRanges{{0, 1}}, 4, false);
    /// Nothing skippable: not recorded.
    delta.write(table_id, "all_3_3_0", 1, "c1", MarkRanges{}, 4, false);

    auto entries = delta.getEntries();
    ASSERT_EQ(entries->size(), 3u);
    const auto & merged = entries->front();
    EXPECT_EQ(merged.part_name, "all_1_1_0");
    EXPECT_EQ(merged.condition_hash, 1u);
    EXPECT_EQ(merged.unmatched_marks, (MarkRanges{{0, 3}, {5, 9}}));
    EXPECT_TRUE(merged.has_final_mark);
    EXPECT_EQ(merged.marks_count, 10u);

    /// A resent status reuses the same entries.
    EXPECT_EQ(delta.getEntries(), entries);
}
