#include <Processors/Executors/Runtime/V2/tests/Toolkit/Processors.h>
#include <Processors/Executors/Runtime/V2/tests/Toolkit/RunPipeline.h>
#include <Processors/Executors/Runtime/V2/tests/Toolkit/Topology.h>
#include <Processors/ISource.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/Wyrd/Facade/Random.h>
#include <Common/Wyrd/Facade/Thread.h>
#include <Common/Wyrd/Testing/Gate.h>
#include <Common/Wyrd/Testing/Test.h>

#include <algorithm>
#include <chrono>
#include <optional>

using namespace DB;
using namespace DB::Runtime;
using namespace DB::Runtime::V2;
using namespace std::chrono_literals;

namespace
{

class PausingSource : public ISource
{
public:
    PausingSource(UInt64 first_value_, size_t count, size_t max_pause)
        : ISource(makeHeader(), /*enable_auto_progress=*/ false)
        , first_value(first_value_)
    {
        for (size_t index = 0; index < count; ++index)
            pauses.push_back(Wyrd::randomNumberBetween(0, max_pause));
    }

    [[nodiscard]] String getName() const override
    {
        return "PausingSource";
    }

protected:
    std::optional<Chunk> tryGenerate() override
    {
        if (produced == pauses.size())
            return std::nullopt;

        if (pauses[produced] > 0)
        {
            pauses[produced] -= 1;
            return Chunk();
        }

        const UInt64 value = first_value + produced;
        produced += 1;
        return makeChunk(value);
    }

private:
    const UInt64 first_value;
    VectorWithMemoryTracking<size_t> pauses;
    size_t produced = 0;
};

VectorWithMemoryTracking<UInt64> sorted(VectorWithMemoryTracking<UInt64> values)
{
    std::ranges::sort(values);
    return values;
}

}

WYRD_TEST(RuntimeV2, BurstsAndPausesFinishEveryChunk, .runs = 1000, .simulation = {.max_steps = 2'000'000}, .adversary = {.watchdog_timeout = 10s})
{
    const size_t sources_count = Wyrd::randomNumberBetween(1, 6);
    const size_t threads = Wyrd::randomNumberBetween(1, 4);
    const size_t max_pause = Wyrd::randomNumberBetween(0, 6);

    VectorWithMemoryTracking<ProcessorPtr> sources;
    VectorWithMemoryTracking<UInt64> expected;
    for (size_t index = 0; index < sources_count; ++index)
    {
        const size_t chunks = Wyrd::randomNumberBetween(1, 5);
        const UInt64 first_value = 100 * (index + 1);
        sources.push_back(std::make_shared<PausingSource>(first_value, chunks, max_pause));
        for (size_t chunk = 0; chunk < chunks; ++chunk)
            expected.push_back(first_value + chunk);
    }

    auto sink = makeSink();
    auto resize = fanIn(sources, sink);

    Processors processors(sources.begin(), sources.end());
    processors.push_back(resize);
    processors.push_back(sink);

    EXPECT_NO_THROW(runPipeline(std::move(processors), threads));
    EXPECT_EQ(sorted(received(*sink)), expected);
}

WYRD_TEST(RuntimeV2, WorkReleasedWhileOthersSleepWakesThem, .runs = 1000, .simulation = {.max_steps = 2'000'000}, .adversary = {.watchdog_timeout = 10s})
{
    const size_t threads = Wyrd::randomNumberBetween(2, 4);
    Wyrd::Gate gate;

    auto held = makeSource(1, 3, [&gate](size_t chunk)
    {
        if (chunk == 1)
            gate.pass();
    });
    auto transform = makeTransform();
    auto sink = makeSink();
    chain({held, transform, sink});

    Wyrd::Thread opener([&gate] { gate.open(); });
    EXPECT_NO_THROW(runPipeline({held, transform, sink}, threads));
    opener.join();

    EXPECT_EQ(received(*sink), (VectorWithMemoryTracking<UInt64>{1, 2, 3}));
}
