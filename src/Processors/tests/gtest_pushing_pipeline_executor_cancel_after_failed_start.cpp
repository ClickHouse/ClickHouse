#include <gtest/gtest.h>

#include <Columns/ColumnsNumber.h>
#include <Common/Exception.h>
#include <Common/FailPoint.h>
#include <DataTypes/DataTypesNumber.h>
#include <Processors/Executors/PushingPipelineExecutor.h>
#include <Processors/Sinks/SinkToStorage.h>
#include <QueryPipeline/Chain.h>
#include <QueryPipeline/QueryPipeline.h>

using namespace DB;

namespace DB::ErrorCodes
{
    extern const int MEMORY_LIMIT_EXCEEDED;
}

/// An owner that gets the exception of a failed `start` outside a catch handler (as `AliasSink::onException`
/// does) cancels the executor and destroys it. `cancel` must finalize it even though `start` failed before the
/// pipeline executor was created; otherwise the destructor aborts in debug and sanitizer builds.
TEST(PushingPipelineExecutor, CancelFinalizesAfterFailedStart)
{
    auto header = std::make_shared<const Block>(
        Block{ColumnWithTypeAndName(ColumnUInt64::create(), std::make_shared<DataTypeUInt64>(), "x")});
    QueryPipeline pipeline(Chain(std::make_shared<NullSinkToStorage>(header)));
    auto executor = std::make_unique<PushingPipelineExecutor>(pipeline);

    FailPointInjection::enableFailPoint("executing_graph_build_fail");
    try
    {
        executor->start();
        FailPointInjection::disableFailPoint("executing_graph_build_fail");
        FAIL() << "start did not fail";
    }
    catch (const Exception & e)
    {
        FailPointInjection::disableFailPoint("executing_graph_build_fail");
        EXPECT_EQ(e.code(), ErrorCodes::MEMORY_LIMIT_EXCEEDED);
    }

    executor->cancel();
    executor.reset();
}
