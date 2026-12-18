#include <Columns/ColumnConst.h>
#include <Common/tests/gtest_global_context.h>
#include <Core/Block.h>
#include <Core/ProtocolDefines.h>
#include <DataTypes/DataTypesNumber.h>
#include <IO/ReadBufferFromString.h>
#include <IO/WriteBufferFromString.h>
#include <Interpreters/SetSerialization.h>
#include <Processors/QueryPlan/AggregatingStep.h>
#include <Processors/QueryPlan/BuildQueryPipelineSettings.h>
#include <Processors/QueryPlan/DistinctStep.h>
#include <Processors/QueryPlan/ExpressionStep.h>
#include <Processors/QueryPlan/Optimizations/Optimizations.h>
#include <Processors/QueryPlan/Optimizations/QueryPlanOptimizationSettings.h>
#include <Processors/QueryPlan/QueryPlanSerializationSettings.h>
#include <Processors/QueryPlan/QueryPlanStepRegistry.h>
#include <Processors/QueryPlan/ReadFromPreparedSource.h>
#include <Processors/QueryPlan/ReadNothingStep.h>
#include <Processors/QueryPlan/Serialization.h>
#include <Processors/QueryPlan/SortingStep.h>
#include <Processors/Sources/NullSource.h>
#include <QueryPipeline/QueryPipelineBuilder.h>

#include <gtest/gtest.h>

namespace DB
{
void registerDistinctStep(QueryPlanStepRegistry & registry);
}

using namespace DB;

namespace
{

/// A registry holding the steps under test, registered the way `registerPlanSteps` registers them, so the
/// version lists are the production ones. Not the process-wide instance: other tests in this binary populate
/// that one, and a step cannot be registered twice.
QueryPlanStepRegistry & stepRegistry()
{
    static QueryPlanStepRegistry registry;
    static const bool registered = []
    {
        registerDistinctStep(registry);
        return true;
    }();
    (void)registered;
    return registry;
}

DistinctStep::Settings makeDistinctSettings(const SizeLimits & limits = {})
{
    DistinctStep::Settings settings;
    settings.set_size_limits = limits;
    settings.aggregation_mode = DistinctStep::Settings::AggregationMode::Forced;
    return settings;
}

/// The optimizer marks the step. The actual replacement needs the pipeline of its input.
void buildDistinct(QueryPlan & plan, bool enabled = true)
{
    QueryPlanOptimizationSettings settings(getContext().context);
    settings.convert_distinct_to_aggregation = enabled;
    QueryPlanOptimizations::applyOrder(settings, *plan.getRootNode());
    QueryPlanOptimizations::applyStreamDisjointness(settings, *plan.getRootNode());
    plan.buildQueryPipeline(settings, BuildQueryPipelineSettings(getContext().context), /*do_optimize=*/false);
}

SharedHeader makeSourceHeader()
{
    auto type = make_intrusive<DataTypeUInt64>();
    return std::make_shared<const Block>(Block{{type->createColumn(), type, "k"}});
}

QueryPlan makePlanWithDeserializedDistinct(bool preliminary, bool allow_aggregation = false, QueryPlanSerializationVersion version = {})
{
    const auto header = makeSourceHeader();
    DistinctStep distinct(header, makeDistinctSettings(SizeLimits{100, 1000000, OverflowMode::THROW}), 0, Names{"k"}, preliminary);
    if (allow_aggregation)
        distinct.markAggregationCandidate();

    WriteBufferFromOwnString out;
    SerializedSetsRegistry serialized_sets;
    IQueryPlanStep::Serialization serialization{
        out, serialized_sets, version, stepRegistry().versionToWrite(distinct.getSerializationName(), version)};
    distinct.serialize(serialization);
    QueryPlanSerializationSettings settings;
    distinct.serializeSettings(settings, version);

    ReadBufferFromString in(out.str());
    DeserializedSetsRegistry deserialized_sets;
    ContextPtr context = getContext().context;
    SharedHeaders input_headers{header};
    IQueryPlanStep::Deserialization deserialization{
        in, deserialized_sets, context, input_headers, header, settings, version, serialization.step_version};

    QueryPlan plan;
    plan.addStep(std::make_unique<ReadNothingStep>(header));
    plan.addStep(DistinctStep::deserialize(deserialization, preliminary));
    EXPECT_TRUE(in.eof());
    return plan;
}

}

TEST(DistinctToAggregation, DeserializedStepUsesOptimizationSettings)
{
    for (bool enabled : {false, true})
    {
        for (bool preliminary : {false, true})
        {
            SCOPED_TRACE(::testing::Message() << "enabled=" << enabled << ", preliminary=" << preliminary);
            auto plan = makePlanWithDeserializedDistinct(preliminary);
            SortDescription order;
            order.emplace_back("k", 1, 1);
            plan.addStep(std::make_unique<SortingStep>(plan.getCurrentHeader(), std::move(order), 0, SortingStep::Settings(DEFAULT_BLOCK_SIZE)));
            buildDistinct(plan, enabled);
            EXPECT_EQ(plan.getRootNode()->children.front()->step->getName(), enabled && !preliminary ? "Aggregating" : "Distinct");
        }
    }
}

TEST(DistinctToAggregation, PreservesExplicitSortDescription)
{
    for (bool distinct_in_order : {false, true})
    {
        SCOPED_TRACE(::testing::Message() << "distinct_in_order=" << distinct_in_order);
        const auto header = makeSourceHeader();
        SortDescription sort_description;
        sort_description.emplace_back("k", 1, 1);
        auto distinct = std::make_unique<DistinctStep>(header, makeDistinctSettings(), 0, Names{"k"}, false);
        distinct->applyOrder(sort_description);

        QueryPlan plan;
        plan.addStep(std::make_unique<ReadNothingStep>(header));
        plan.addStep(std::move(distinct));

        QueryPlanOptimizationSettings settings(getContext().context);
        settings.convert_distinct_to_aggregation = true;
        settings.distinct_in_order = distinct_in_order;
        QueryPlanOptimizations::applyOrder(settings, *plan.getRootNode());
        QueryPlanOptimizations::applyStreamDisjointness(settings, *plan.getRootNode());

        EXPECT_FALSE(static_cast<const DistinctStep &>(*plan.getRootNode()->step).isAggregationCandidate());
        EXPECT_EQ(plan.getRootNode()->step->getSortDescription(), sort_description);
    }
}

TEST(DistinctToAggregation, DuplicateColumnsRequireIdenticalValues)
{
    enum class DuplicateColumns
    {
        RepeatedOutput,
        AliasedOutput,
        DifferentOutputs,
        PassthroughOutput,
        PassthroughInputs,
    };

    for (auto duplicate_columns : {DuplicateColumns::RepeatedOutput, DuplicateColumns::AliasedOutput,
             DuplicateColumns::DifferentOutputs, DuplicateColumns::PassthroughOutput, DuplicateColumns::PassthroughInputs})
    {
        for (bool preliminary : {false, true})
        {
            SCOPED_TRACE(::testing::Message() << "duplicate_columns=" << static_cast<int>(duplicate_columns)
                                             << ", preliminary=" << preliminary);
            auto type = make_intrusive<DataTypeUInt64>();
            Block input_header{{type->createColumn(), type, "x"}, {type->createColumn(), type, "y"}};
            ActionsDAG actions;
            const auto & x = actions.addInput("x", type);
            switch (duplicate_columns)
            {
                case DuplicateColumns::RepeatedOutput:
                    actions.getOutputs() = {&x, &x};
                    break;
                case DuplicateColumns::AliasedOutput:
                    actions.getOutputs() = {&actions.addAlias(x, "k"), &actions.addAlias(x, "k")};
                    break;
                case DuplicateColumns::DifferentOutputs:
                {
                    const auto & y = actions.addInput("y", type);
                    actions.getOutputs() = {&actions.addAlias(x, "k"), &actions.addAlias(y, "k")};
                    break;
                }
                case DuplicateColumns::PassthroughOutput:
                    actions.getOutputs() = {&actions.addAlias(x, "y")};
                    break;
                case DuplicateColumns::PassthroughInputs:
                    input_header.insert({type->createColumn(), type, "y"});
                    actions.getOutputs() = {&x};
                    break;
            }

            QueryPlan plan;
            plan.addStep(std::make_unique<ReadNothingStep>(std::make_shared<const Block>(std::move(input_header))));
            plan.addStep(std::make_unique<ExpressionStep>(plan.getCurrentHeader(), std::move(actions)));
            const auto header = plan.getCurrentHeader();
            if (preliminary)
                plan.addStep(std::make_unique<DistinctStep>(header, makeDistinctSettings(), 0, header->getNames(), true));
            plan.addStep(std::make_unique<DistinctStep>(header, makeDistinctSettings(), 0, header->getNames(), false));

            buildDistinct(plan);
            const bool can_convert = duplicate_columns == DuplicateColumns::RepeatedOutput
                || duplicate_columns == DuplicateColumns::AliasedOutput;
            EXPECT_EQ(plan.getRootNode()->step->getName(), can_convert ? "Aggregating" : "Distinct");
            EXPECT_TRUE(blocksHaveEqualStructure(*plan.getCurrentHeader(), *header));
        }
    }
}

TEST(DistinctToAggregation, ConstantColumnsPreserveOutputHeader)
{
    for (bool all_constant : {false, true})
    {
        for (const Names & keys : {Names{"c", "k"}, Names{"k"}, Names{}, Names{"c"}})
        {
            SCOPED_TRACE(::testing::Message() << "all_constant=" << all_constant << ", keys=" << ::testing::PrintToString(keys));
            auto type = make_intrusive<DataTypeUInt64>();
            ColumnPtr key_column = type->createColumn();
            if (all_constant)
                key_column = type->createColumnConst(0, UInt64(3));
            auto header = std::make_shared<const Block>(Block{
                {type->createColumnConst(0, UInt64(7)), type, "c"}, {key_column, type, "k"}});
            QueryPlan plan;
            plan.addStep(std::make_unique<ReadNothingStep>(header));
            plan.addStep(std::make_unique<DistinctStep>(header, makeDistinctSettings(), 0, keys, false));

            buildDistinct(plan);

            const auto & root = *plan.getRootNode();
            const bool can_convert = !all_constant && keys != Names{"c"};
            EXPECT_EQ(root.step->getName(), can_convert ? "Expression" : "Distinct");
            EXPECT_TRUE(blocksHaveEqualStructure(*root.step->getOutputHeader(), *header));
            if (can_convert)
            {
                const auto * aggregation = typeid_cast<const AggregatingStep *>(root.children.front()->step.get());
                ASSERT_NE(aggregation, nullptr);
                EXPECT_EQ(aggregation->getParams().keys, Names{"k"});
            }
        }
    }
}

TEST(DistinctToAggregation, PreparedSourceProperties)
{
    class UnboundedSource final : public ISource
    {
    public:
        using ISource::ISource;
        [[nodiscard]] String getName() const override { return "UnboundedSource"; }
        [[nodiscard]] bool isUnboundedSource() const override { return true; }
        Chunk generate() override { return {}; }
    };

    for (bool bounded : {false, true})
    {
        for (bool totals : {false, true})
        {
            for (bool extremes : {false, true})
            {
                SCOPED_TRACE(::testing::Message() << "bounded=" << bounded << ", totals=" << totals << ", extremes=" << extremes);
                const auto header = makeSourceHeader();
                Pipe pipe = bounded ? Pipe(std::make_shared<NullSource>(header)) : Pipe(std::make_shared<UnboundedSource>(header));
                if (totals)
                    pipe.addTotalsSource(std::make_shared<NullSource>(header));
                if (extremes)
                    pipe.addExtremesSource(std::make_shared<NullSource>(header));

                QueryPlan plan;
                plan.addStep(std::make_unique<ReadFromPreparedSource>(std::move(pipe)));
                plan.addStep(std::make_unique<DistinctStep>(header, makeDistinctSettings(), 0, Names{"k"}, false));
                buildDistinct(plan);
                EXPECT_EQ(plan.getRootNode()->step->getName(), bounded && !totals && !extremes ? "Aggregating" : "Distinct");
            }
        }
    }
}

TEST(DistinctToAggregation, DistributedDecisionAndLimits)
{
    /// The worker cannot see the downstream operator. Older workers keep the same limits on an ordinary set.
    for (UInt64 version : {23, 24})
    {
        SCOPED_TRACE(version);
        auto plan = makePlanWithDeserializedDistinct(false, true, QueryPlanSerializationVersion(version));
        const auto & distinct = static_cast<const DistinctStep &>(*plan.getRootNode()->step);
        EXPECT_EQ(distinct.isAggregationCandidate(), version == 24);
        EXPECT_EQ(distinct.getSettings().set_size_limits.max_rows, 100);
        EXPECT_EQ(distinct.getSettings().set_size_limits.max_bytes, 1000000);

        buildDistinct(plan, /*enabled=*/false);
        if (version == 24)
        {
            const auto * step = typeid_cast<const AggregatingStep *>(plan.getRootNode()->step.get());
            ASSERT_NE(step, nullptr);
            EXPECT_EQ(step->getParams().max_rows_to_group_by, 100);
            EXPECT_EQ(step->getParams().max_bytes_to_group_by, 1000000);
            EXPECT_EQ(step->getParams().limit_errors.description, "DISTINCT");
        }
        else
            EXPECT_EQ(plan.getRootNode()->step->getName(), "Distinct");
    }
}
