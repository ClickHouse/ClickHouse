#include <Processors/Executors/Runtime/V2/PipelineExecutor.h>
#include <Processors/Executors/Runtime/V2/tests/Toolkit/Processors.h>
#include <Processors/Executors/Runtime/V2/tests/Toolkit/RunPipeline.h>
#include <Processors/Executors/Runtime/V2/tests/Toolkit/Topology.h>
#include <Common/Exception.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/Wyrd/Facade/Atomic.h>
#include <Common/Wyrd/Facade/Random.h>
#include <Common/Wyrd/Testing/Test.h>

#include <chrono>
#include <memory>
#include <stdexcept>

using namespace DB;
using namespace DB::Runtime;
using namespace DB::Runtime::V2;
using namespace std::chrono_literals;

namespace DB::ErrorCodes
{
    extern const int BAD_ARGUMENTS;
}

namespace
{

String failureMessage(Processors processors)
{
    try
    {
        runPipeline(std::move(processors), 1);
    }
    catch (const Exception & exception)
    {
        return exception.message();
    }
    return {};
}

}

WYRD_TEST(RuntimeV2, FirstFailureIsRethrown, .runs = 1000, .adversary = {.watchdog_timeout = 10s})
{
    Wyrd::Atomic<bool> has_failed{false};

    auto failing = makeSource(1, 2, [](size_t chunk)
    {
        if (chunk == 1)
            throw std::runtime_error("first failure");
    });
    auto late = makeSource(100, 16, [&has_failed](size_t)
    {
        if (has_failed.load())
            throw std::logic_error("failure after the first one");
    });
    auto sink = makeSink();
    auto resize = fanIn({failing, late}, sink);

    const size_t threads = Wyrd::randomNumberBetween(2, 4);
    PipelineExecutor executor(std::make_shared<Processors>(Processors{failing, late, resize, sink}), nullptr);
    executor.setExceptionCallback([&has_failed] { has_failed.store(true); });

    EXPECT_THROW(executor.execute(threads, /*concurrency_control=*/ false), std::runtime_error);
}

WYRD_TEST(RuntimeV2, ExceptionCallbackRunsOnce, .runs = 1000, .adversary = {.watchdog_timeout = 10s})
{
    const auto fail = [](size_t) { throw std::runtime_error("failure"); };

    auto first = makeSource(1, 1, fail);
    auto second = makeSource(1, 1, fail);
    auto sink = makeSink();
    auto resize = fanIn({first, second}, sink);

    Wyrd::Atomic<size_t> calls{0};
    const size_t threads = Wyrd::randomNumberBetween(2, 4);
    PipelineExecutor executor(std::make_shared<Processors>(Processors{first, second, resize, sink}), nullptr);
    executor.setExceptionCallback([&calls] { calls.fetch_add(1); });

    EXPECT_THROW(executor.execute(threads, /*concurrency_control=*/ false), std::runtime_error);
    EXPECT_EQ(calls.load(), 1u);
}

WYRD_TEST(RuntimeV2, WorkErrorNamesTheProcessor, .runs = 300, .adversary = {.watchdog_timeout = 10s})
{
    auto source = makeSource(1, 1, [](size_t) { throw Exception(ErrorCodes::BAD_ARGUMENTS, "failure"); });
    auto sink = makeSink();
    chain({source, sink});

    EXPECT_EQ(failureMessage({source, sink}), "failure: While executing NumbersSource");
}

WYRD_TEST(RuntimeV2, FailedStepExecutionThrowsOnce, .runs = 1000, .adversary = {.watchdog_timeout = 10s})
{
    auto source = makeSource(1, 2, [](size_t chunk)
    {
        if (chunk == 1)
            throw std::runtime_error("failure");
    });
    auto sink = makeSink();
    chain({source, sink});

    PipelineExecutor executor(std::make_shared<Processors>(Processors{source, sink}), nullptr);
    EXPECT_THROW(executor.executeUntil(nullptr), std::runtime_error);
    EXPECT_FALSE(executor.executeUntil(nullptr));
}
