#include <gtest/gtest.h>

#include <Processors/Executors/Runtime/V2/PipelineExecutor.h>
#include <Processors/ISource.h>
#include <Processors/Sinks/EmptySink.h>
#include <Columns/ColumnsNumber.h>
#include <DataTypes/DataTypesNumber.h>
#include <Common/ConcurrencyControl.h>
#include <base/scope_guard.h>

#include <chrono>
#include <condition_variable>
#include <mutex>
#include <set>
#include <thread>

using namespace DB;
using namespace DB::Runtime::V2;

namespace
{

constexpr size_t num_streams = 4;
constexpr auto timeout = std::chrono::seconds(60);

struct LateSlotsState
{
    std::mutex mutex;
    std::condition_variable cv;

    bool first_step_started = false;
    bool slots_released = false;

    std::set<std::thread::id> threads;
    bool done = false;
    bool timed_out = false;
};

class LateSlotsSource : public ISource
{
public:
    LateSlotsSource(SharedHeader header, LateSlotsState & state_)
        : ISource(std::move(header))
        , state(state_)
    {
    }

    String getName() const override { return "LateSlotsSource"; }

protected:
    Chunk generate() override
    {
        std::unique_lock lock(state.mutex);
        if (!state.first_step_started)
        {
            state.first_step_started = true;
            state.cv.notify_all();
            state.cv.wait_for(lock, timeout, [&] { return state.slots_released; });
            return Chunk(Columns{ColumnUInt8::create(1, static_cast<UInt8>(1))}, 1);
        }

        if (!state.done)
        {
            state.threads.insert(std::this_thread::get_id());
            if (state.threads.size() >= num_streams)
                state.done = true;
            else if (!state.cv.wait_for(lock, timeout, [&] { return state.done; }))
                state.done = state.timed_out = true;
            state.cv.notify_all();
        }
        return {};
    }

private:
    LateSlotsState & state;
};

void checkThreadsForLateSlots(bool lazy_allocation)
{
    auto & concurrency_control = ConcurrencyControl::instance();
    const String prev_scheduler = concurrency_control.getScheduler();
    const bool prev_lazy_allocation = concurrency_control.getLazyAllocation();
    SCOPE_EXIT({
        concurrency_control.setMaxConcurrency(UnlimitedSlots);
        concurrency_control.setScheduler(prev_scheduler);
        concurrency_control.setLazyAllocation(prev_lazy_allocation);
    });
    concurrency_control.setScheduler("fair_round_robin");
    concurrency_control.setLazyAllocation(lazy_allocation);
    concurrency_control.setMaxConcurrency(num_streams);

    SlotAllocationPtr other_query = concurrency_control.allocate(0, num_streams);

    LateSlotsState state;
    SharedHeader header = std::make_shared<Block>(Block{ColumnWithTypeAndName(ColumnUInt8::create(), std::make_shared<DataTypeUInt8>(), "x")});
    auto processors = std::make_shared<Processors>();
    for (size_t i = 0; i < num_streams; ++i)
    {
        auto source = std::make_shared<LateSlotsSource>(header, state);
        auto sink = std::make_shared<EmptySink>(source->getPort().getSharedHeader());
        connect(source->getPort(), sink->getPort());
        processors->emplace_back(std::move(source));
        processors->emplace_back(std::move(sink));
    }

    PipelineExecutor executor(processors, nullptr);
    std::thread query([&] { executor.execute(num_streams, /*concurrency_control=*/ true); });

    {
        std::unique_lock lock(state.mutex);
        EXPECT_TRUE(state.cv.wait_for(lock, timeout, [&] { return state.first_step_started; })) << "The pipeline did not start";
    }

    other_query.reset();
    {
        std::lock_guard lock(state.mutex);
        state.slots_released = true;
    }
    state.cv.notify_all();

    query.join();

    std::lock_guard lock(state.mutex);
    EXPECT_FALSE(state.timed_out);
    EXPECT_EQ(state.threads.size(), num_streams);
}

}

TEST(RuntimeV2, ThreadsForSlotsGrantedAfterStart)
{
    checkThreadsForLateSlots(/*lazy_allocation=*/ true);
}

TEST(RuntimeV2, ThreadsForSlotsGrantedAfterStartEagerAllocation)
{
    checkThreadsForLateSlots(/*lazy_allocation=*/ false);
}
