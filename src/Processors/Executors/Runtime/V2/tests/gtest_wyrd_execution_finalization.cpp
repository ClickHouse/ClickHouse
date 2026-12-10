#include <Processors/Executors/Runtime/V2/PipelineExecutor.h>
#include <Processors/Executors/Runtime/V2/tests/Toolkit/RunPipeline.h>
#include <Processors/Executors/Runtime/V2/tests/Toolkit/Scripted.h>
#include <Processors/Executors/Runtime/V2/tests/Toolkit/Topology.h>
#include <Processors/Formats/LazyOutputFormat.h>
#include <Common/Wyrd/Testing/Test.h>

#include <memory>
#include <stdexcept>

using namespace DB;
using namespace DB::Runtime;
using namespace DB::Runtime::V2;

WYRD_TEST(RuntimeV2, OutputFormatWritesItsEpilogue, .runs = 1000)
{
    auto source = makeSource("source", {emit(1), emit(2)});
    auto format = std::make_shared<LazyOutputFormat>(makeHeader());
    chain({source, format});

    EXPECT_NO_THROW(runPipeline({source, format}, 1));

    EXPECT_EQ(format->getChunk(0).getNumRows(), 1u);
    EXPECT_EQ(format->getChunk(0).getNumRows(), 1u);
    EXPECT_TRUE(format->isFinished());
}

WYRD_TEST(RuntimeV2, FailedStepExecutionThrowsOnce, .runs = 1000)
{
    auto source = makeSource("source", {emit(1), work([](auto &) { throw std::runtime_error("scripted failure"); })});
    auto sink = makeSink("sink", {});
    chain({source, sink});

    PipelineExecutor executor(std::make_shared<Processors>(Processors{source, sink}), nullptr);
    EXPECT_THROW(executor.executeUntil(nullptr), std::runtime_error);
    EXPECT_FALSE(executor.executeUntil(nullptr));
}
