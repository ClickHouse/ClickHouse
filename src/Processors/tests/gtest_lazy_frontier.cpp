#include <gtest/gtest.h>

#include <Core/Block.h>
#include <DataTypes/DataTypesNumber.h>
#include <Functions/FunctionFactory.h>
#include <Interpreters/ActionsDAG.h>
#include <Processors/QueryPlan/ExpressionStep.h>
#include <Processors/QueryPlan/FilterStep.h>
#include <Processors/QueryPlan/Optimizations/lazyFrontier.h>
#include <Processors/QueryPlan/ReadNothingStep.h>
#include <Common/tests/gtest_global_context.h>
#include <Common/tests/gtest_global_register.h>
#include <Common/VectorWithMemoryTracking.h>

using namespace DB;
using namespace DB::QueryPlanOptimizations;

namespace
{

ColumnWithTypeAndName column(const String & name)
{
    auto type = DB::make_intrusive<DataTypeUInt64>();
    return {type->createColumn(), type, name};
}

const ActionsDAG::Node & addFunction(ActionsDAG & dag, const String & name, ActionsDAG::NodeRawConstPtrs children)
{
    auto function = FunctionFactory::instance().get(name, getContext().context);
    return dag.addFunction(function, std::move(children), {});
}

struct TestPlan
{
    QueryPlan::Nodes nodes;

    QueryPlan::Node & addSource(const Block & header)
    {
        auto & node = nodes.emplace_back();
        node.step = std::make_unique<ReadNothingStep>(std::make_shared<const Block>(header));
        return node;
    }

    QueryPlan::Node & addStep(QueryPlanStepPtr step, QueryPlan::Node & child)
    {
        auto & node = nodes.emplace_back();
        node.step = std::move(step);
        node.children = {&child};
        return node;
    }
};

/// The DAG the steps were built from was moved into them and cloned on the way in, so a node of the
/// merged DAG has to be looked up rather than remembered.
const ActionsDAG::Node * findNodeContaining(const MergedPlanDAG & merged, const String & name_part)
{
    for (const auto & node : merged.getDAG().getNodes())
        if (node.result_name.contains(name_part))
            return &node;
    return nullptr;
}

/// The inputs the frontier has read lazily, indexed by source.
std::vector<NodeSet> collectLazyReads(const MergedPlanDAG & merged, const LazyFrontier & frontier)
{
    std::vector<NodeSet> reads(merged.sources.size());

    for (const auto & [node, placed] : frontier.placement)
    {
        if (node->type != ActionsDAG::ActionType::INPUT || !isComputedAbove(placed))
            continue;

        const auto & node_sources = merged.getSources(node);
        EXPECT_EQ(node_sources.count(), 1u);
        reads[*node_sources.begin()].insert(node);
    }

    return reads;
}

size_t countCarried(const LazyFrontier & frontier)
{
    return std::ranges::count_if(
        frontier.placement, [](const auto & entry) { return entry.second == Placement::Carried; });
}

size_t outputPosition(const MergedPlanDAG & merged, const String & name)
{
    const auto & outputs = merged.getOutputs();
    for (size_t position = 0; position < outputs.size(); ++position)
        if (outputs[position]->result_name == name)
            return position;
    return outputs.size();
}

}

/// `select a, sum, heavy from t where sum > 0 order by a limit 10`, where `sum` is `a + b`: the filter
/// needs `a + b` below the LIMIT and the result needs it above. With no join in the way, the value the
/// main branch computed is reused rather than computed again from a column read for that alone.
TEST(LazyFrontier, ReusesAValueTheFilterAlreadyUsedWithoutAJoin)
{
    tryRegisterFunctions();
    const Block header{column("a"), column("b"), column("heavy")};

    TestPlan plan;
    auto & source = plan.addSource(header);

    ActionsDAG dag(header.getColumnsWithTypeAndName());
    const auto * a = dag.getOutputs()[0];
    const auto * b = dag.getOutputs()[1];
    const auto * heavy = dag.getOutputs()[2];
    const auto & sum = addFunction(dag, "plus", {a, b});
    const auto & condition = addFunction(dag, "greater", {&sum, a});
    dag.getOutputs() = {&condition, a, &dag.addAlias(sum, "sum"), heavy};

    auto & filter = plan.addStep(
        std::make_unique<FilterStep>(source.step->getOutputHeader(), std::move(dag), condition.result_name, true), source);

    const auto merged = buildMergedPlanDAG(filter);
    ASSERT_EQ(merged.sources.size(), 1u);

    /// ORDER BY a.
    const auto frontier = chooseLazyFrontier(merged, {outputPosition(merged, "a")}, {true});

    EXPECT_TRUE(frontier.defersAnything());

    /// `a + b` crosses the LIMIT: recomputing it would mean reading `b` for the surviving rows, and with
    /// no join above it there is nothing to gain by that.
    const auto * sum_in_merged = findNodeContaining(merged, "plus(");
    ASSERT_TRUE(sum_in_merged != nullptr);
    EXPECT_FALSE(merged.hasJoinAbove(sum_in_merged));
    EXPECT_EQ(frontier.at(sum_in_merged), Placement::Carried);

    /// The heavy column is still read for the surviving rows only, and `b` is not read a second time.
    const auto * a_input = merged.sources.front().inputs[0];
    const auto * b_input = merged.sources.front().inputs[1];
    const auto reads = collectLazyReads(merged, frontier);
    ASSERT_EQ(reads.size(), 1u);
    EXPECT_EQ(reads[0].size(), 1u);
    EXPECT_FALSE(reads[0].contains(a_input));
    EXPECT_FALSE(reads[0].contains(b_input));
}

/// The same query with a join above it: now the value is computed again above the LIMIT, because letting
/// it cross would mean a column the join replicates and a hash join copies into its build side.
TEST(LazyFrontier, RecomputesTheSameValueBelowAJoin)
{
    tryRegisterFunctions();
    const Block header{column("a"), column("b"), column("heavy")};

    TestPlan plan;
    auto & source = plan.addSource(header);

    ActionsDAG dag(header.getColumnsWithTypeAndName());
    const auto * a = dag.getOutputs()[0];
    const auto * b = dag.getOutputs()[1];
    const auto * heavy = dag.getOutputs()[2];
    const auto & sum = addFunction(dag, "plus", {a, b});
    const auto & condition = addFunction(dag, "greater", {&sum, a});
    dag.getOutputs() = {&condition, a, &dag.addAlias(sum, "sum"), heavy};

    auto & filter = plan.addStep(
        std::make_unique<FilterStep>(source.step->getOutputHeader(), std::move(dag), condition.result_name, true), source);

    auto merged = buildMergedPlanDAG(filter);

    /// What the builder records for a subtree that a join sits above.
    for (const auto & node : merged.getDAG().getNodes())
        merged.nodes_with_join_above.insert(&node);

    const auto frontier = chooseLazyFrontier(merged, {outputPosition(merged, "a")}, {true});

    const auto * sum_in_merged = findNodeContaining(merged, "plus(");
    ASSERT_TRUE(sum_in_merged != nullptr);
    EXPECT_EQ(frontier.at(sum_in_merged), Placement::Recomputed);

    /// Which means reading `b` again for the surviving rows, rather than carrying the sum past the join: `b` is computed
    /// below, for the sum there, and again above.
    const auto * b_input = merged.sources.front().inputs[1];
    EXPECT_EQ(frontier.at(b_input), Placement::Recomputed);
    EXPECT_EQ(collectLazyReads(merged, frontier)[0].size(), 2u);

    /// Only the sort key crosses.
    EXPECT_EQ(countCarried(frontier), 1u);
    EXPECT_EQ(frontier.at(merged.sources.front().inputs[0]), Placement::Carried);
}

/// A value that does not answer the same twice crosses instead, even where the rule would rather
/// recompute it.
TEST(LazyFrontier, CarriesANonDeterministicValueBelowAJoin)
{
    tryRegisterFunctions();
    const Block header{column("a"), column("b"), column("heavy")};

    TestPlan plan;
    auto & source = plan.addSource(header);

    ActionsDAG dag(header.getColumnsWithTypeAndName());
    const auto * a = dag.getOutputs()[0];
    const auto * heavy = dag.getOutputs()[2];
    const auto & random = addFunction(dag, "rand64", {});  /// NOLINT
    const auto & mixed = addFunction(dag, "plus", {a, &random});
    const auto & condition = addFunction(dag, "greater", {&mixed, a});
    dag.getOutputs() = {&condition, a, &dag.addAlias(mixed, "mixed"), heavy};

    auto & filter = plan.addStep(
        std::make_unique<FilterStep>(source.step->getOutputHeader(), std::move(dag), condition.result_name, true), source);

    auto merged = buildMergedPlanDAG(filter);

    for (const auto & node : merged.getDAG().getNodes())
        merged.nodes_with_join_above.insert(&node);

    const auto frontier = chooseLazyFrontier(merged, {outputPosition(merged, "a")}, {true});

    /// The filter already drew a number from `rand64` and the result has to agree with it, so that number
    /// crosses the LIMIT as a column and is never drawn again. What is computed from it is recomputed
    /// above the LIMIT, since that gives the same answer.
    const auto * random_in_merged = findNodeContaining(merged, "rand64");
    const auto * mixed_in_merged = findNodeContaining(merged, "plus(");
    ASSERT_TRUE(random_in_merged != nullptr);
    ASSERT_TRUE(mixed_in_merged != nullptr);
    EXPECT_EQ(frontier.at(random_in_merged), Placement::Carried);
    EXPECT_EQ(frontier.at(mixed_in_merged), Placement::Recomputed);

    /// The heavy column has nothing to do with it and is still read for the surviving rows only.
    const auto * heavy_input = merged.sources.front().inputs[2];
    EXPECT_EQ(heavy_input->result_name, "heavy");
    EXPECT_TRUE(collectLazyReads(merged, frontier)[0].contains(heavy_input));
}

/// Nothing can be deferred from a source that has no second read.
TEST(LazyFrontier, KeepsEverythingEagerWithoutALazySource)
{
    tryRegisterFunctions();
    const Block header{column("a"), column("b"), column("heavy")};

    TestPlan plan;
    auto & source = plan.addSource(header);

    const auto merged = buildMergedPlanDAG(source);

    const auto frontier = chooseLazyFrontier(merged, {0}, {false});

    EXPECT_FALSE(frontier.defersAnything());
    EXPECT_TRUE(collectLazyReads(merged, frontier)[0].empty());

    /// Every column crosses the LIMIT as a column of its own, computed below it as before.
    for (const auto * output : merged.getOutputs())
        EXPECT_EQ(frontier.at(output), Placement::Carried);
}

/// A non-deterministic value is computed where the plan computes it and crosses the LIMIT as a column, even where
/// nothing below the LIMIT uses it: computed above it, it would be drawn for other rows than the plan drew it for - once
/// per row a join repeats instead of once per row of its side.
TEST(LazyFrontier, ComputesAnUnusedNonDeterministicValueWhereThePlanDoes)
{
    tryRegisterFunctions();
    const Block header{column("a"), column("b"), column("heavy")};

    TestPlan plan;
    auto & source = plan.addSource(header);

    ActionsDAG dag(header.getColumnsWithTypeAndName());
    const auto * a = dag.getOutputs()[0];
    const auto * heavy = dag.getOutputs()[2];
    const auto & random = addFunction(dag, "rand64", {});  /// NOLINT
    dag.getOutputs() = {a, &dag.addAlias(random, "r"), heavy};

    auto & expression = plan.addStep(std::make_unique<ExpressionStep>(source.step->getOutputHeader(), std::move(dag)), source);

    const auto merged = buildMergedPlanDAG(expression);

    const auto frontier = chooseLazyFrontier(merged, {outputPosition(merged, "a")}, {true});

    const auto * random_in_merged = findNodeContaining(merged, "rand64");
    ASSERT_TRUE(random_in_merged != nullptr);
    EXPECT_EQ(frontier.at(random_in_merged), Placement::Carried);
}

/// A value with observable side effects is computed where the plan computes it and crosses the LIMIT as a column, even
/// where nothing below the LIMIT uses it: computed above it, `sleepEachRow` would run for every row a join repeats
/// instead of the rows the plan runs it for. The function is only placed here, never run.
TEST(LazyFrontier, ComputesAValueWithSideEffectsWhereThePlanDoes)
{
    tryRegisterFunctions();
    const Block header{column("a"), column("b"), column("heavy")};

    TestPlan plan;
    auto & source = plan.addSource(header);

    ActionsDAG dag(header.getColumnsWithTypeAndName());
    const auto * a = dag.getOutputs()[0];
    const auto * heavy = dag.getOutputs()[2];
    const auto seconds_type = DB::make_intrusive<DataTypeFloat64>();
    const auto & seconds = dag.addColumn(seconds_type->createColumnConst(1, 0.0), seconds_type, "0");
    const auto & sleep = addFunction(dag, "sleepEachRow", {&seconds});
    dag.getOutputs() = {a, &dag.addAlias(sleep, "z"), heavy};

    auto & expression = plan.addStep(std::make_unique<ExpressionStep>(source.step->getOutputHeader(), std::move(dag)), source);

    const auto merged = buildMergedPlanDAG(expression);

    const auto frontier = chooseLazyFrontier(merged, {outputPosition(merged, "a")}, {true});

    const auto * sleep_in_merged = findNodeContaining(merged, "sleepEachRow");
    ASSERT_TRUE(sleep_in_merged != nullptr);
    EXPECT_EQ(frontier.at(sleep_in_merged), Placement::Carried);
}

/// Values a join can pad: `a + b` and `intDiv(heavy, b)` are computed from one side of an outer join,
/// and the result reads both above the LIMIT. Recomputing one there under the join's mask evaluates it
/// on the padded rows too, which only a value that cannot throw survives.
TEST(LazyFrontier, RecomputesAGatedValueOnlyUnderAMaskAndWhenItCannotThrow)
{
    tryRegisterFunctions();
    const Block header{column("a"), column("b"), column("heavy")};

    TestPlan plan;
    auto & source = plan.addSource(header);

    ActionsDAG dag(header.getColumnsWithTypeAndName());
    const auto * a = dag.getOutputs()[0];
    const auto * b = dag.getOutputs()[1];
    const auto * heavy = dag.getOutputs()[2];
    const auto & sum = addFunction(dag, "plus", {a, b});
    const auto & quotient = addFunction(dag, "intDiv", {heavy, b});
    dag.getOutputs() = {a, &dag.addAlias(sum, "sum"), &dag.addAlias(quotient, "quotient")};

    auto & expression = plan.addStep(std::make_unique<ExpressionStep>(source.step->getOutputHeader(), std::move(dag)), source);

    auto merged = buildMergedPlanDAG(expression);

    /// What the builder records for a subtree on the side of an outer join that can be left unmatched.
    const auto & padded_side = merged.padded_sides.emplace_back();
    for (const auto & node : merged.getDAG().getNodes())
    {
        merged.nodes_with_join_above.insert(&node);
        merged.nearest_padded_side[&node] = &padded_side;
    }

    const auto * sum_in_merged = findNodeContaining(merged, "plus(");
    const auto * quotient_in_merged = findNodeContaining(merged, "intDiv(");
    ASSERT_TRUE(sum_in_merged != nullptr);
    ASSERT_TRUE(quotient_in_merged != nullptr);
    const VectorWithMemoryTracking<size_t> sort_keys{outputPosition(merged, "a")};

    /// With no mask, neither can be recomputed: both are computed below the LIMIT, where the join pads them.
    {
        const auto frontier = chooseLazyFrontier(merged, sort_keys, {true});
        EXPECT_EQ(frontier.at(sum_in_merged), Placement::Carried);
        EXPECT_EQ(frontier.at(quotient_in_merged), Placement::Carried);
    }

    /// With a mask, the sum is computed above only, reading `b` lazily, and the division still crosses, since it
    /// throws for a padded row where `b` is zero.
    {
        const auto frontier = chooseLazyFrontier(merged, sort_keys, {true}, {&padded_side});
        EXPECT_EQ(frontier.at(sum_in_merged), Placement::Deferred);
        EXPECT_EQ(frontier.at(quotient_in_merged), Placement::Carried);
    }
}
