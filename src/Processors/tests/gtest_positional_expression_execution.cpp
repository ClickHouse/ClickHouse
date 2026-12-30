#include <gtest/gtest.h>

#include <random>

#include <Columns/ColumnsNumber.h>
#include <DataTypes/DataTypesNumber.h>
#include <Interpreters/ActionsDAG.h>
#include <Interpreters/ExpressionActions.h>
#include <Processors/Executors/PullingPipelineExecutor.h>
#include <Processors/QueryPlan/Optimizations/RuntimeDataflowStatistics.h>
#include <Processors/Sources/SourceFromChunks.h>
#include <Processors/Transforms/ExpressionTransform.h>
#include <Processors/Transforms/FilterTransform.h>
#include <QueryPipeline/QueryPipeline.h>
#include <Common/VectorWithMemoryTracking.h>

using namespace DB;

namespace
{

ColumnWithTypeAndName column(const String & name)
{
    auto type = DB::make_intrusive<DataTypeUInt64>();
    return {type->createColumn(), type, name};
}

/// Two columns of one name, so a name does not say which of them an input reads.
SharedHeader headerOfTwoX()
{
    return std::make_shared<const Block>(Block{column("x"), column("x")});
}

/// Sends one chunk with the columns `values` through `transform` and returns the columns that come out.
std::vector<std::vector<UInt64>> run(SharedHeader header, std::shared_ptr<IProcessor> transform, const std::vector<std::vector<UInt64>> & values)
{
    Columns columns;
    for (const auto & column_values : values)
    {
        auto data = ColumnUInt64::create();
        for (UInt64 value : column_values)
            data->insertValue(value);
        columns.push_back(std::move(data));
    }

    Chunks chunks;
    chunks.emplace_back(std::move(columns), values.front().size());
    auto source = std::make_shared<SourceFromChunks>(header, std::move(chunks));
    connect(source->getPort(), transform->getInputs().front());

    auto * output_port = &transform->getOutputs().front();
    auto processors = std::make_shared<Processors>();
    processors->emplace_back(std::move(source));
    processors->emplace_back(std::move(transform));

    QueryPipeline pipeline(QueryPlanResourceHolder{}, processors, output_port);
    PullingPipelineExecutor executor(pipeline);

    std::vector<std::vector<UInt64>> result;
    Chunk chunk;
    while (executor.pull(chunk))
    {
        result.resize(chunk.getNumColumns());
        for (size_t position = 0; position < chunk.getNumColumns(); ++position)
            for (size_t row = 0; row < chunk.getNumRows(); ++row)
                result[position].push_back(chunk.getColumns()[position]->getUInt(row));
    }
    return result;
}

RuntimeDataflowStatisticsCacheUpdaterPtr makeStatisticsUpdater()
{
    /// The cache of the statistics is process-wide, so the test takes keys of its own.
    std::mt19937_64 generator{std::random_device{}()};
    auto block = std::make_shared<RuntimeDataflowStatisticsBlock>(
        generator() | 1, /*total_rows_to_read_=*/ 100, /*max_counted_ranges_=*/ 0, generator() | 1);
    return std::make_shared<RuntimeDataflowStatisticsCacheUpdater>(std::move(block));
}

}

/// The only input is named `x` and reads the second column of that name. The rule of names would give it the first.
TEST(PositionalExpressionExecution, ExpressionReadsTheColumnOfItsPosition)
{
    const auto header = headerOfTwoX();

    for (bool with_statistics : {false, true})
    {
        ActionsDAG dag;
        dag.getOutputs() = {&dag.addAlias(dag.addInput(column("x")), "y")};
        const ActionsDAG::InputPositions positions{1};

        auto transformed_header = std::make_shared<const Block>(dag.updateHeader(*header, positions));
        ASSERT_EQ(transformed_header->getNames(), Names({"y", "x"}));

        auto expression = std::make_shared<ExpressionActions>(std::move(dag));
        auto transform = std::make_shared<ExpressionTransform>(
            header, transformed_header, expression, positions, with_statistics ? makeStatisticsUpdater() : nullptr);

        /// `y` is the second column, and the first column passes through.
        EXPECT_EQ(run(header, transform, {{10}, {30}}), (std::vector<std::vector<UInt64>>{{30}, {10}})) << with_statistics;
    }
}

/// Both outputs are named `f`. The filter column is the second one, which is the second `x`. The filter removes it
/// and keeps the first `f`. By the name, the filter column would be the first output.
TEST(PositionalExpressionExecution, FilterUsesTheOutputOfItsIndex)
{
    const auto header = headerOfTwoX();

    ActionsDAG dag;
    const auto & reads_second = dag.addInput(column("x"));
    const auto & reads_first = dag.addInput(column("x"));
    dag.getOutputs() = {&dag.addAlias(reads_first, "f"), &dag.addAlias(reads_second, "f")};
    const ActionsDAG::InputPositions positions{1, 0};

    auto transformed_header = std::make_shared<const Block>(dag.updateHeader(*header, positions));
    auto expression = std::make_shared<ExpressionActions>(std::move(dag));
    auto transform = std::make_shared<FilterTransform>(
        header, transformed_header, expression, positions, /*filter_output_=*/ 1, /*remove_filter_column_=*/ true);
    ASSERT_EQ(transform->getOutputs().front().getHeader().getNames(), Names({"f"}));

    /// Only the first row has a non-zero value in the second `x`.
    EXPECT_EQ(run(header, transform, {{5, 7}, {1, 0}}), (std::vector<std::vector<UInt64>>{{5}}));
}
