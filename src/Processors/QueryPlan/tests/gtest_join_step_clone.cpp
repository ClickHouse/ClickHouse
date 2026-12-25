#include <gtest/gtest.h>

#include <Columns/ColumnsNumber.h>
#include <Core/Block.h>
#include <Core/Settings.h>
#include <DataTypes/DataTypesNumber.h>
#include <Processors/Executors/PullingPipelineExecutor.h>
#include <Processors/QueryPlan/BuildQueryPipelineSettings.h>
#include <Processors/QueryPlan/JoinStep.h>
#include <Processors/Sources/SourceFromChunks.h>
#include <QueryPipeline/Pipe.h>
#include <QueryPipeline/QueryPipeline.h>
#include <QueryPipeline/QueryPipelineBuilder.h>
#include <Common/tests/gtest_global_context.h>

using namespace DB;

namespace DB::ErrorCodes
{
    extern const int NOT_IMPLEMENTED;
}

/// `JoinStep::clone` is what lets `FutureSetFromSubquery::buildOrderedSetInplace` run the speculative
/// in-place build of an `IN` subquery against a copy of the source plan and keep the original for the
/// deferred build. The analyzer stores the source plan with a `JoinStepLogical`, which becomes a physical
/// `JoinStep` only during optimization, after the clone, so a SQL query reaches the physical clone only
/// through a plan that is optimized in advance, such as the plan of a sealed view (see
/// `04650_not_ready_set_with_sealed_view_join`). The clone and its limits are exercised here on the step
/// directly.

namespace
{

SharedHeader keyHeader(const String & name)
{
    return std::make_shared<const Block>(Block{ColumnWithTypeAndName(make_intrusive<DataTypeUInt64>(), name)});
}

const SharedHeader left_header = keyHeader("lk");
const SharedHeader right_header = keyHeader("rk");

/// `INNER ALL JOIN ON lk = rk`.
std::unique_ptr<JoinStep> makeJoinStep(PhysicalJoinAlgorithm type = PhysicalJoinAlgorithm::Hash)
{
    PhysicalJoinDescription description{JoinSettings(Settings{})};
    description.join_operator = JoinOperator(JoinKind::Inner, JoinStrictness::All);
    description.clauses.emplace_back().addKey("lk", "rk", /*null_safe=*/false);
    description.left_header = left_header;
    description.right_header = right_header;
    description.used_columns = {"lk", "rk"};

    return std::make_unique<JoinStep>(
        left_header,
        right_header,
        std::move(description),
        SelectedJoinAlgorithm{.type = type},
        /*max_block_size_=*/DEFAULT_BLOCK_SIZE,
        /*min_block_size_rows_=*/0,
        /*min_block_size_bytes_=*/0,
        /*max_streams_=*/1,
        NameSet{"lk", "rk"});
}

void expectCloneNotImplemented(const JoinStep & step)
{
    try
    {
        auto cloned = step.clone();
        FAIL() << "clone must throw NOT_IMPLEMENTED";
    }
    catch (const Exception & e)
    {
        EXPECT_EQ(e.code(), ErrorCodes::NOT_IMPLEMENTED) << e.message();
    }
}

std::unique_ptr<QueryPipelineBuilder> keyPipeline(const SharedHeader & header, const std::vector<UInt64> & values)
{
    auto column = ColumnUInt64::create();
    for (auto value : values)
        column->insertValue(value);

    Chunks chunks;
    chunks.emplace_back(Chunk(Columns{std::move(column)}, values.size()));

    auto pipeline = std::make_unique<QueryPipelineBuilder>();
    pipeline->init(Pipe(std::make_shared<SourceFromChunks>(header, std::move(chunks))));
    return pipeline;
}

/// Executes the step over fresh inputs and returns the sorted `(lk, rk)` pairs.
std::vector<std::pair<UInt64, UInt64>> execute(IQueryPlanStep & step)
{
    /// `lk` in [0, 10), `rk` in [5, 1000): the join matches 5..9 once each.
    std::vector<UInt64> left_keys;
    for (UInt64 i = 0; i < 10; ++i)
        left_keys.push_back(i);
    std::vector<UInt64> right_keys;
    for (UInt64 i = 5; i < 1000; ++i)
        right_keys.push_back(i);

    QueryPipelineBuilders inputs;
    inputs.push_back(keyPipeline(left_header, left_keys));
    inputs.push_back(keyPipeline(right_header, right_keys));

    auto builder = step.updatePipeline(std::move(inputs), BuildQueryPipelineSettings(getContext().context));
    auto pipeline = QueryPipelineBuilder::getPipeline(std::move(*builder));
    PullingPipelineExecutor executor(pipeline);

    std::vector<std::pair<UInt64, UInt64>> rows;
    Block block;
    while (executor.pull(block))
        for (size_t i = 0; i < block.rows(); ++i)
            rows.emplace_back(block.getByName("lk").column->getUInt(i), block.getByName("rk").column->getUInt(i));
    std::sort(rows.begin(), rows.end());
    return rows;
}

const std::vector<std::pair<UInt64, UInt64>> expected_rows{{5, 5}, {6, 6}, {7, 7}, {8, 8}, {9, 9}};

}

TEST(JoinStepClone, ClonedJoinHasIndependentState)
{
    auto step = makeJoinStep();
    auto cloned = step->clone();
    auto & cloned_step = typeid_cast<JoinStep &>(*cloned);

    EXPECT_EQ(cloned_step.getOutputHeader()->getNames(), step->getOutputHeader()->getNames());

    /// The speculative build runs the clone, and the deferred build runs the original on its own: it gets
    /// the same rows instead of a second copy of the right side.
    EXPECT_EQ(execute(cloned_step), expected_rows);
    EXPECT_EQ(execute(*step), expected_rows);
}

TEST(JoinStepClone, StepCanBeExecutedTwice)
{
    /// Every pipeline gets its own join, so the second one does not see the right side of the first one.
    auto step = makeJoinStep();
    EXPECT_EQ(execute(*step), expected_rows);
    EXPECT_EQ(execute(*step), expected_rows);
}

TEST(JoinStepClone, CloneOfExecutedStep)
{
    auto step = makeJoinStep();
    EXPECT_EQ(execute(*step), expected_rows);
    EXPECT_EQ(execute(*step->clone()), expected_rows);
}

TEST(JoinStepClone, UnsupportedAlgorithmIsNotCloned)
{
    /// `MergeJoin` does not support cloning; the caller has to see `NOT_IMPLEMENTED` and take
    /// its non-clonable fallback rather than run two plans on one join.
    expectCloneNotImplemented(*makeJoinStep(PhysicalJoinAlgorithm::PartialMerge));
}

TEST(JoinStepClone, JoinWithRuntimeFiltersIsNotCloned)
{
    /// The clone of an optimized plan would keep the runtime filter keys of the original, so two runs
    /// would register one filter twice.
    auto step = makeJoinStep();
    LogicalJoinInfo logical_join_info;
    logical_join_info.has_runtime_filters = true;
    step->setLogicalJoinInfo(std::move(logical_join_info));
    expectCloneNotImplemented(*step);
}
