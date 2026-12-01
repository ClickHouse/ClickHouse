#include <gtest/gtest.h>

#include <Columns/ColumnsNumber.h>
#include <Common/CoroutineStack.h>
#include <Common/Scheduler/CurrentCPULease.h>
#include <Common/StackfulCoroutine.h>
#include <DataTypes/DataTypesNumber.h>
#include <Processors/Executors/Runtime/V1/PipelineExecutor.h>
#include <Processors/ISource.h>
#include <Processors/Sinks/EmptySink.h>

#include <functional>
#include <thread>

using namespace DB;
using namespace DB::Runtime::V1;

namespace
{

class FakeLease : public ISlotLease
{
public:
    FakeLease() : ISlotLease(0) {}
    void startConsumption() override {}
    bool renew() override { return true; }
    bool park() override { return true; }
    void unpark() override {}
    bool isParkingEnabled() const override { return true; }
};

/// Suspends the coroutine that runs the pipeline in its first step, as a blocked socket write does
/// in `Connection::sendExternalTablesData` with `async_query_sending_for_remote`.
class SuspendingSource : public ISource
{
public:
    SuspendingSource(SharedHeader header, std::function<void()> suspend_)
        : ISource(std::move(header))
        , suspend(std::move(suspend_))
    {
    }

    String getName() const override { return "SuspendingSource"; }

protected:
    Chunk generate() override
    {
        if (generated)
            return {};
        generated = true;
        suspend();
        return Chunk(Columns{ColumnUInt8::create(1, static_cast<UInt8>(1))}, 1);
    }

private:
    std::function<void()> suspend;
    bool generated = false;
};

/// A single-threaded executor without concurrency control (so without a lease of its own) in a stackful coroutine.
StackfulCoroutine makeCoroutineWithNestedExecutor()
{
    return StackfulCoroutine(CoroutineStack(), [](auto & suspend)
    {
        SharedHeader header = std::make_shared<Block>(Block{ColumnWithTypeAndName(ColumnUInt8::create(), std::make_shared<DataTypeUInt8>(), "x")});
        auto source = std::make_shared<SuspendingSource>(header, [&suspend] { suspend(); });
        auto sink = std::make_shared<EmptySink>(source->getPort().getSharedHeader());
        connect(source->getPort(), sink->getPort());

        auto processors = std::make_shared<Processors>();
        processors->emplace_back(std::move(source));
        processors->emplace_back(std::move(sink));

        PipelineExecutor executor(processors, QueryStatusPtr{});
        executor.execute(1, /*concurrency_control=*/ false);
    });
}

/// Resumes the coroutine on a new thread whose current CPU lease is `lease`, returns that thread's current lease after it.
ISlotLease * resumeOnNewThread(StackfulCoroutine & coroutine, ISlotLease * lease)
{
    ISlotLease * lease_after = nullptr;
    std::thread thread([&]
    {
        setCurrentCPULease(lease);
        coroutine.resume();
        lease_after = getCurrentCPULease();
        setCurrentCPULease(nullptr);
    });
    thread.join();
    return lease_after;
}

}

TEST(PipelineExecutorCPULease, SuspendedNestedExecutorDoesNotMoveLeaseToAnotherWorker)
{
    FakeLease lease_a;
    FakeLease lease_b;
    StackfulCoroutine coroutine = makeCoroutineWithNestedExecutor();

    EXPECT_EQ(resumeOnNewThread(coroutine, &lease_a), &lease_a);
    ASSERT_TRUE(coroutine);

    EXPECT_EQ(resumeOnNewThread(coroutine, &lease_b), &lease_b);
    ASSERT_FALSE(coroutine);
}

/// The coroutine is finished by a thread without a lease, e.g. the one that cancels the query.
TEST(PipelineExecutorCPULease, SuspendedNestedExecutorDoesNotPoisonFinishingThread)
{
    FakeLease lease_a;
    StackfulCoroutine coroutine = makeCoroutineWithNestedExecutor();

    EXPECT_EQ(resumeOnNewThread(coroutine, &lease_a), &lease_a);
    ASSERT_TRUE(coroutine);

    EXPECT_EQ(resumeOnNewThread(coroutine, nullptr), nullptr);
    ASSERT_FALSE(coroutine);
}
