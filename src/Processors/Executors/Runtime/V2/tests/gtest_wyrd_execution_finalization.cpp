#include <Processors/Executors/Runtime/V2/PipelineExecutor.h>
#include <Processors/Executors/Runtime/V2/tests/Toolkit/Processors.h>
#include <Processors/Executors/Runtime/V2/tests/Toolkit/RunPipeline.h>
#include <Processors/Executors/Runtime/V2/tests/Toolkit/Topology.h>
#include <Columns/IColumn.h>
#include <Processors/Formats/LazyOutputFormat.h>
#include <Processors/Formats/PullingOutputFormat.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/Wyrd/Facade/Random.h>
#include <Common/Wyrd/Testing/Test.h>

#include <atomic>
#include <chrono>
#include <memory>

using namespace DB;
using namespace DB::Runtime;
using namespace DB::Runtime::V2;
using namespace std::chrono_literals;

WYRD_TEST(RuntimeV2, OutputFormatWritesItsEpilogue, .runs = 1000, .adversary = {.watchdog_timeout = 10s})
{
    auto source = makeSource(1, 2);
    auto format = std::make_shared<LazyOutputFormat>(makeHeader());
    chain({source, format});

    EXPECT_NO_THROW(runPipeline({source, format}, 1));

    EXPECT_EQ(format->getChunk(0).getNumRows(), 1u);
    EXPECT_EQ(format->getChunk(0).getNumRows(), 1u);
    EXPECT_TRUE(format->isFinished());
}

WYRD_TEST(RuntimeV2, StepByStepDeliversEveryChunk, .runs = 1000, .adversary = {.watchdog_timeout = 10s})
{
    const size_t chunks = Wyrd::randomNumberBetween(1, 8);
    std::atomic_bool has_data{false};

    auto source = makeSource(1, chunks);
    auto transform = makeTransform();
    auto format = std::make_shared<PullingOutputFormat>(makeHeader(), has_data);
    chain({source, transform, format});

    PipelineExecutor executor(std::make_shared<Processors>(Processors{source, transform, format}), nullptr);

    VectorWithMemoryTracking<UInt64> values;
    while (executor.executeUntil(&has_data))
    {
        if (Chunk chunk = format->getChunk())
            values.push_back(chunk.getColumns().front()->getUInt(0));
    }

    VectorWithMemoryTracking<UInt64> expected;
    for (size_t index = 0; index < chunks; ++index)
        expected.push_back(1 + index);

    EXPECT_EQ(values, expected);
}
