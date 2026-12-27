#include <Interpreters/JIT/JITCompilationSlots.h>

#include <gtest/gtest.h>

#include <atomic>
#include <future>
#include <optional>
#include <stdexcept>
#include <thread>

using namespace DB;

namespace
{

constexpr auto check_period = std::chrono::milliseconds(1);

void notCancelled() {}

/// The first call tells that the compilation found no free slot, so it is waiting.
struct WaitSignal
{
    std::promise<void> waiting;
    bool signalled = false;

    void operator()()
    {
        if (!signalled)
        {
            signalled = true;
            waiting.set_value();
        }
    }
};

}

TEST(JITCompilationSlots, NoLimit)
{
    JITCompilationSlots slots;
    std::optional<JITCompilationSlots::Slot> first(slots.acquire(notCancelled, check_period));
    std::optional<JITCompilationSlots::Slot> second(slots.acquire(notCancelled, check_period));
    std::optional<JITCompilationSlots::Slot> third(slots.acquire(notCancelled, check_period));
    EXPECT_EQ(slots.getRunning(), 3u);

    first.reset();
    second.reset();
    third.reset();
    EXPECT_EQ(slots.getRunning(), 0u);
}

TEST(JITCompilationSlots, WaitsForFreeSlot)
{
    JITCompilationSlots slots;
    slots.setMaxConcurrent(1);

    std::optional<JITCompilationSlots::Slot> held(slots.acquire(notCancelled, check_period));

    WaitSignal signal;
    auto waiting = signal.waiting.get_future();
    std::atomic<bool> has_slot = false;
    std::thread waiter([&]
    {
        auto slot = slots.acquire(std::ref(signal), check_period);
        has_slot = true;
    });

    waiting.wait();
    /// It waits, and the only slot is held here.
    EXPECT_FALSE(has_slot);
    EXPECT_EQ(slots.getRunning(), 1u);

    held.reset();
    waiter.join();
    EXPECT_TRUE(has_slot);
    EXPECT_EQ(slots.getRunning(), 0u);
}

TEST(JITCompilationSlots, CancelledWait)
{
    JITCompilationSlots slots;
    slots.setMaxConcurrent(1);

    auto held = slots.acquire(notCancelled, check_period);

    size_t checks = 0;
    auto cancel_on_third_check = [&]
    {
        if (++checks == 3)
            throw std::runtime_error("cancelled");
    };
    EXPECT_THROW({ auto slot = slots.acquire(cancel_on_third_check, check_period); }, std::runtime_error);
    EXPECT_EQ(checks, 3u);
    /// The cancelled wait took no slot.
    EXPECT_EQ(slots.getRunning(), 1u);
}

TEST(JITCompilationSlots, RaisedLimitWakesWaiters)
{
    JITCompilationSlots slots;
    slots.setMaxConcurrent(1);

    auto held = slots.acquire(notCancelled, check_period);

    WaitSignal signal;
    auto waiting = signal.waiting.get_future();
    /// A long period: the wait ends by the notification of `setMaxConcurrent`, or on a timeout much later.
    std::thread waiter([&] { auto slot = slots.acquire(std::ref(signal), std::chrono::milliseconds(100)); });

    waiting.wait();
    slots.setMaxConcurrent(0);
    waiter.join();
    EXPECT_EQ(slots.getRunning(), 1u);
}

TEST(JITCompilationSlots, LoweredLimitAppliesToNewCompilations)
{
    JITCompilationSlots slots;
    std::optional<JITCompilationSlots::Slot> first(slots.acquire(notCancelled, check_period));
    std::optional<JITCompilationSlots::Slot> second(slots.acquire(notCancelled, check_period));

    /// Both running compilations keep their slots; a new one waits until fewer than one run.
    slots.setMaxConcurrent(1);
    EXPECT_EQ(slots.getRunning(), 2u);

    WaitSignal signal;
    auto waiting = signal.waiting.get_future();
    std::atomic<bool> has_slot = false;
    std::thread waiter([&]
    {
        auto slot = slots.acquire(std::ref(signal), check_period);
        has_slot = true;
    });

    waiting.wait();
    first.reset();
    /// One still runs, which is the limit.
    EXPECT_FALSE(has_slot);
    second.reset();
    waiter.join();
    EXPECT_TRUE(has_slot);
}
