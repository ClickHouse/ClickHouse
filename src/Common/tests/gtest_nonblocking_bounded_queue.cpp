#include <gtest/gtest.h>

#include <atomic>
#include <thread>
#include <vector>
#include <Common/NonblockingBoundedQueue.h>

TEST(NonblockingBoundedQueue, PopBatchSingleThread)
{
    constexpr size_t capacity = 4;
    NonblockingBoundedQueue<size_t> queue(capacity);
    ASSERT_EQ(queue.capacity(), capacity);

    std::vector<size_t> popped;
    auto pop_batch = [&](size_t max_count) { return queue.tryPopBatch(max_count, [&](size_t && value) noexcept { popped.push_back(value); }); };

    ASSERT_EQ(pop_batch(capacity), 0u);

    /// Several passes, so that positions go past the end of the slots.
    for (size_t pass = 0; pass < 10; ++pass)
    {
        const size_t first = pass * capacity;
        for (size_t i = 0; i < capacity; ++i)
        {
            size_t value = first + i;
            size_t size_after_push = 0;
            ASSERT_TRUE(queue.tryPush(value, &size_after_push));
            ASSERT_EQ(size_after_push, i + 1);
        }
        size_t value_for_full_queue = 0;
        ASSERT_FALSE(queue.tryPush(value_for_full_queue));

        popped.clear();
        ASSERT_EQ(pop_batch(0), 0u);
        ASSERT_EQ(pop_batch(1), 1u);
        /// A limit above the capacity pops what is there.
        ASSERT_EQ(pop_batch(capacity * 10), capacity - 1);
        ASSERT_EQ(pop_batch(capacity), 0u);
        ASSERT_EQ(popped, (std::vector<size_t>{first, first + 1, first + 2, first + 3}));
        ASSERT_EQ(queue.size(), 0u);
    }
}

TEST(NonblockingBoundedQueue, PopBatchConcurrentConsumers)
{
    /// Several consumers pop batches of different sizes at the same time, with no lock around them, from a queue small
    /// enough to be full and empty all the time. Every value is popped exactly once, and each consumer gets the values
    /// of one producer in the order they were pushed.
    constexpr size_t capacity = 8;
    /// One value at a time, less than the capacity, the capacity, and more than the capacity.
    const std::vector<size_t> max_batch_size_of_consumer{1, 3, 5, capacity, capacity * 2};
    const size_t consumers_count = max_batch_size_of_consumer.size();
    constexpr size_t producers_count = 4;
    constexpr size_t values_per_producer = 20000;
    constexpr size_t values_count = producers_count * values_per_producer;

    NonblockingBoundedQueue<size_t> queue(capacity);
    std::atomic<size_t> popped_count = 0;
    std::vector<std::vector<size_t>> popped_by_consumer(consumers_count);

    std::vector<std::thread> threads;
    for (size_t producer = 0; producer < producers_count; ++producer)
    {
        threads.emplace_back([&, producer]
        {
            for (size_t i = 0; i < values_per_producer; ++i)
            {
                size_t value = producer * values_per_producer + i;
                while (!queue.tryPush(value))
                    std::this_thread::yield();
            }
        });
    }
    for (size_t consumer = 0; consumer < consumers_count; ++consumer)
    {
        threads.emplace_back([&, consumer]
        {
            auto & popped = popped_by_consumer[consumer];
            const size_t max_batch_size = max_batch_size_of_consumer[consumer];
            while (popped_count.load() < values_count)
            {
                const size_t count = queue.tryPopBatch(max_batch_size, [&](size_t && value) noexcept { popped.push_back(value); });
                EXPECT_LE(count, max_batch_size);
                if (count)
                    popped_count += count;
                else
                    std::this_thread::yield();
            }
        });
    }
    for (auto & thread : threads)
        thread.join();

    ASSERT_EQ(popped_count.load(), values_count);
    ASSERT_EQ(queue.size(), 0u);

    std::vector<size_t> times_popped(values_count, 0);
    for (const auto & popped : popped_by_consumer)
    {
        std::vector<size_t> next_of_producer(producers_count, 0);
        for (size_t value : popped)
        {
            ASSERT_LT(value, values_count);
            ++times_popped[value];
            const size_t producer = value / values_per_producer;
            const size_t index = value % values_per_producer;
            ASSERT_GE(index, next_of_producer[producer]);
            next_of_producer[producer] = index + 1;
        }
    }
    for (size_t value = 0; value < values_count; ++value)
        ASSERT_EQ(times_popped[value], 1u) << "value " << value;
}
