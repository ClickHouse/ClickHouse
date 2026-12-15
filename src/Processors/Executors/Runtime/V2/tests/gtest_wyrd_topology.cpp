#include <Processors/Executors/Runtime/V2/tests/Toolkit/Processors.h>
#include <Processors/Executors/Runtime/V2/tests/Toolkit/RunPipeline.h>
#include <Processors/Executors/Runtime/V2/tests/Toolkit/Topology.h>
#include <Processors/Port.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/Wyrd/Facade/Random.h>
#include <Common/Wyrd/Testing/Test.h>

#include <algorithm>
#include <chrono>

using namespace DB;
using namespace DB::Runtime;
using namespace DB::Runtime::V2;
using namespace std::chrono_literals;

namespace
{

VectorWithMemoryTracking<UInt64> values(UInt64 first_value, size_t count)
{
    VectorWithMemoryTracking<UInt64> result;
    for (size_t index = 0; index < count; ++index)
        result.push_back(first_value + index);
    return result;
}

VectorWithMemoryTracking<UInt64> sorted(VectorWithMemoryTracking<UInt64> result)
{
    std::ranges::sort(result);
    return result;
}

VectorWithMemoryTracking<UInt64> receivedByAll(const VectorWithMemoryTracking<ProcessorPtr> & sinks)
{
    VectorWithMemoryTracking<UInt64> result;
    for (const auto & sink : sinks)
        result.append_range(received(*sink));
    return result;
}

}

WYRD_TEST(RuntimeV2, ChainOfTransformsKeepsTheOrder, .runs = 300, .adversary = {.watchdog_timeout = 10s})
{
    const size_t chunks = Wyrd::randomNumberBetween(1, 8);
    const size_t transforms = Wyrd::randomNumberBetween(0, 5);

    VectorWithMemoryTracking<ProcessorPtr> stages{makeSource(1, chunks)};
    for (size_t index = 0; index < transforms; ++index)
        stages.push_back(makeTransform());
    auto sink = makeSink();
    stages.push_back(sink);
    chain(stages);

    const size_t threads = Wyrd::randomNumberBetween(1, 4);
    EXPECT_NO_THROW(runPipeline(Processors(stages.begin(), stages.end()), threads));
    EXPECT_EQ(received(*sink), values(1, chunks));
}

WYRD_TEST(RuntimeV2, FanInGathersEverySource, .runs = 300, .adversary = {.watchdog_timeout = 10s})
{
    const size_t sources_count = Wyrd::randomNumberBetween(1, 6);

    VectorWithMemoryTracking<ProcessorPtr> sources;
    VectorWithMemoryTracking<UInt64> expected;
    for (size_t index = 0; index < sources_count; ++index)
    {
        const size_t chunks = Wyrd::randomNumberBetween(1, 4);
        sources.push_back(makeSource(100 * (index + 1), chunks));
        expected.append_range(values(100 * (index + 1), chunks));
    }
    auto sink = makeSink();
    auto resize = fanIn(sources, sink);

    Processors processors(sources.begin(), sources.end());
    processors.push_back(resize);
    processors.push_back(sink);

    const size_t threads = Wyrd::randomNumberBetween(1, 4);
    EXPECT_NO_THROW(runPipeline(std::move(processors), threads));
    EXPECT_EQ(sorted(received(*sink)), expected);
}

WYRD_TEST(RuntimeV2, FanOutDeliversEachChunkToOneSink, .runs = 300, .adversary = {.watchdog_timeout = 10s})
{
    const size_t chunks = Wyrd::randomNumberBetween(1, 8);
    const size_t sinks_count = Wyrd::randomNumberBetween(1, 6);

    VectorWithMemoryTracking<ProcessorPtr> sinks;
    for (size_t index = 0; index < sinks_count; ++index)
        sinks.push_back(makeSink());

    auto source = makeSource(1, chunks);
    auto resize = fanOut(source, sinks);

    Processors processors{source, resize};
    processors.append_range(sinks);

    const size_t threads = Wyrd::randomNumberBetween(1, 4);
    EXPECT_NO_THROW(runPipeline(std::move(processors), threads));
    EXPECT_EQ(sorted(receivedByAll(sinks)), values(1, chunks));
}

WYRD_TEST(RuntimeV2, FanInThroughATransformIntoFanOut, .runs = 300, .adversary = {.watchdog_timeout = 10s})
{
    const size_t sources_count = Wyrd::randomNumberBetween(1, 4);
    const size_t sinks_count = Wyrd::randomNumberBetween(1, 4);

    VectorWithMemoryTracking<ProcessorPtr> sources;
    VectorWithMemoryTracking<UInt64> expected;
    for (size_t index = 0; index < sources_count; ++index)
    {
        const size_t chunks = Wyrd::randomNumberBetween(1, 4);
        sources.push_back(makeSource(100 * (index + 1), chunks));
        expected.append_range(values(100 * (index + 1), chunks));
    }
    VectorWithMemoryTracking<ProcessorPtr> sinks;
    for (size_t index = 0; index < sinks_count; ++index)
        sinks.push_back(makeSink());

    auto middle = makeTransform();
    auto join = fanIn(sources, middle);
    auto split = fanOut(middle, sinks);

    Processors processors(sources.begin(), sources.end());
    processors.push_back(join);
    processors.push_back(middle);
    processors.push_back(split);
    processors.append_range(sinks);

    const size_t threads = Wyrd::randomNumberBetween(1, 4);
    EXPECT_NO_THROW(runPipeline(std::move(processors), threads));
    EXPECT_EQ(sorted(receivedByAll(sinks)), expected);
}
