#include <Processors/Executors/Runtime/V2/tests/Toolkit/Processors.h>
#include <Processors/Executors/Runtime/V2/tests/Toolkit/RunPipeline.h>
#include <Processors/Executors/Runtime/V2/tests/Toolkit/Topology.h>
#include <Processors/Executors/Runtime/V2/PipelineExecutor.h>
#include <Processors/ISource.h>
#include <Common/EventFD.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/Wyrd/Facade/Random.h>
#include <Common/Wyrd/Facade/Thread.h>
#include <Common/Wyrd/Testing/Gate.h>
#include <Common/Wyrd/Testing/Test.h>

#include <chrono>

using namespace DB;
using namespace DB::Runtime;
using namespace DB::Runtime::V2;
using namespace std::chrono_literals;

namespace
{

class EventSource : public ISource
{
public:
    EventSource(UInt64 first_value_, size_t count_, int fd_, size_t wait_before_, Wyrd::Gate * waiting_)
        : ISource(makeHeader(), /*enable_auto_progress=*/ false)
        , first_value(first_value_)
        , count(count_)
        , fd(fd_)
        , wait_before(wait_before_)
        , waiting(waiting_)
    {
    }

    [[nodiscard]] String getName() const override
    {
        return "EventSource";
    }

    Status prepare() override
    {
        if (!has_input && produced == wait_before && !has_waited)
        {
            if (waiting && !is_waiting)
                waiting->open();

            is_waiting = true;
            return Status::Async;
        }

        return ISource::prepare();
    }

    int schedule() override
    {
        return fd;
    }

    void onAsyncJobReady() override
    {
        has_waited = true;
    }

protected:
    Chunk generate() override
    {
        if (produced == count)
            return {};

        const UInt64 value = first_value + produced;
        produced += 1;
        return makeChunk(value);
    }

private:
    const UInt64 first_value;
    const size_t count;
    const int fd;
    const size_t wait_before;
    Wyrd::Gate * waiting;
    size_t produced = 0;
    bool is_waiting = false;
    bool has_waited = false;
};

}

WYRD_ADVERSARY_TEST(RuntimeV2, EventWakesAnIdlePool, .runs = 100, .adversary = {.watchdog_timeout = 10s})
{
    const size_t threads = Wyrd::randomNumberBetween(1, 4);
    EventFD event;

    ProcessorPtr source = std::make_shared<EventSource>(1, 2, event.fd, /*wait_before_=*/ 1, /*waiting_=*/ nullptr);
    auto sink = makeSink();
    chain({source, sink});

    Wyrd::Thread writer([&event] { event.write(); });
    EXPECT_NO_THROW(runPipeline({source, sink}, threads));
    writer.join();

    EXPECT_EQ(received(*sink), (VectorWithMemoryTracking<UInt64>{1, 2}));
}

WYRD_ADVERSARY_TEST(RuntimeV2, EventIsSeenWhileWorkersAreBusy, .runs = 20, .adversary = {.watchdog_timeout = 30s})
{
    const size_t threads = Wyrd::randomNumberBetween(1, 3);
    const size_t busy_chunks = 5000;
    const UInt64 event_value = 1'000'000;
    EventFD event;
    event.write();

    auto busy = makeSource(0, busy_chunks);
    ProcessorPtr remote = std::make_shared<EventSource>(event_value, 1, event.fd, /*wait_before_=*/ 0, /*waiting_=*/ nullptr);
    auto sink = makeSink();
    auto resize = fanIn({busy, remote}, sink);

    EXPECT_NO_THROW(runPipeline({busy, remote, resize, sink}, threads));

    const auto values = received(*sink);
    EXPECT_EQ(values.size(), busy_chunks + 1);
    EXPECT_TRUE(!values.empty() && values.back() != event_value);
}

WYRD_ADVERSARY_TEST(RuntimeV2, CancelWakesTheBlockedWorker, .runs = 100, .adversary = {.watchdog_timeout = 10s})
{
    const size_t threads = Wyrd::randomNumberBetween(1, 4);
    EventFD event;
    Wyrd::Gate waiting;

    ProcessorPtr source = std::make_shared<EventSource>(1, 2, event.fd, /*wait_before_=*/ 1, &waiting);
    auto sink = makeSink();
    chain({source, sink});

    PipelineExecutor executor(std::make_shared<Processors>(Processors{source, sink}), nullptr);
    Wyrd::Thread canceller([&]
    {
        waiting.pass();
        executor.cancel(IProcessor::CancelReason::CancelledByUser);
    });
    EXPECT_NO_THROW(executor.execute(threads, /*concurrency_control=*/ false));
    canceller.join();
}

WYRD_ADVERSARY_TEST(RuntimeV2, WorkForABlockedWorker, .runs = 100, .adversary = {.watchdog_timeout = 10s})
{
    EventFD event;
    Wyrd::Gate start;
    Wyrd::Gate first_works;
    Wyrd::Gate second_works;

    ProcessorPtr remote = std::make_shared<EventSource>(100, 1, event.fd, /*wait_before_=*/ 0, /*waiting_=*/ nullptr);
    auto remote_sink = makeSink();
    chain({remote, remote_sink});

    auto held = makeSource(1, 2, [&start](size_t chunk)
    {
        if (chunk == 0)
            start.pass();
    });
    auto first = makeSink([&](UInt64)
    {
        first_works.open();
        second_works.pass();
        event.write();
    });
    auto second = makeSink([&](UInt64)
    {
        second_works.open();
        first_works.pass();
    });
    auto resize = fanOut(held, {first, second});

    Wyrd::Thread opener([&start] { start.open(); });
    EXPECT_NO_THROW(runPipeline({remote, remote_sink, held, resize, first, second}, 2));
    opener.join();

    EXPECT_EQ(received(*first).size(), 1u);
    EXPECT_EQ(received(*second).size(), 1u);
    EXPECT_EQ(received(*remote_sink), (VectorWithMemoryTracking<UInt64>{100}));
}
