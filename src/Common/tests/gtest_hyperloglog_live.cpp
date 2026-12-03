#include <Common/HyperLogLogCounter.h>
#include <IO/ReadBufferFromString.h>
#include <IO/WriteBufferFromString.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <string>
#include <thread>
#include <type_traits>
#include <vector>

#include <gtest/gtest.h>
#include <pcg_random.hpp>

namespace
{

using PackedCounter = HyperLogLogCounter<12, UInt32, FMix32Hash>;

/// The live mode adds no state to the packed counters, and they stay copyable.
static_assert(sizeof(HyperLogLogCounter<17, UInt32, TrivialHash, UInt32>) == 81996);
static_assert(sizeof(HyperLogLogCounter<17, UInt64, TrivialHash, UInt64>) == 98508);
static_assert(sizeof(HyperLogLogCounter<12>) == 2652);
static_assert(sizeof(HyperLogLogCounter<12, UInt64, TrivialHash, UInt64>) == 3292);
static_assert(sizeof(HyperLogLogCounter<20, UInt64, TrivialHash, UInt64>) == 786624);
static_assert(std::is_copy_constructible_v<HyperLogLogCounter<17, UInt32, TrivialHash, UInt32>>);

template <typename C>
std::string serialize(const C & counter)
{
    DB::WriteBufferFromOwnString out;
    counter.write(out);
    out.finalize();
    return out.str();
}

void appendLittleEndian(std::string & bytes, UInt64 value, size_t length)
{
    for (size_t i = 0; i < length; ++i)
        bytes.push_back(static_cast<char>(value >> (8 * i)));
}

template <typename C>
C fillThreeRegisters()
{
    C counter;
    counter.insert(0);                  /// Bucket 0, no bit above the bucket: the maximum rank.
    counter.insert((1ULL << 12) | 5);   /// Bucket 5, rank 1.
    counter.insert((8ULL << 12) | 7);   /// Bucket 7, rank 4.
    counter.insert((2ULL << 12) | 7);   /// Bucket 7, rank 2: below 4, no change.
    return counter;
}

template <typename C>
void expectRoundTrip(const C & counter, const std::string & state)
{
    C copy;
    DB::ReadBufferFromString in(state);
    copy.read(in);
    EXPECT_EQ(serialize(copy), state);
    EXPECT_EQ(copy.size(), counter.size());
}

}

TEST(HyperLogLogCounter, PackedStateBytes)
{
    {
        using C = HyperLogLogCounter<12, UInt64, TrivialHash>;
        auto counter = fillThreeRegisters<C>();
        std::string expected(2560, '\0');
        expected[0] = 21;       /// Register 0, bits 0 to 4.
        expected[3] = 1 << 1;   /// Register 5, bits 25 to 29.
        expected[4] = 4 << 3;   /// Register 7, bits 35 to 39.
        std::array<UInt32, 22> counts{};
        counts[0] = 4093;
        counts[1] = 1;
        counts[4] = 1;
        counts[21] = 1;
        for (UInt32 count : counts)
            appendLittleEndian(expected, count, 4);
        appendLittleEndian(expected, 4093, 2);
        EXPECT_EQ(serialize(counter), expected);
        expectRoundTrip(counter, expected);
    }

    {
        using C = HyperLogLogCounter<12, UInt64, TrivialHash, UInt64>;
        auto counter = fillThreeRegisters<C>();
        std::string expected(3072, '\0');
        expected[0] = 53;       /// Register 0, bits 0 to 5.
        expected[3] = 1 << 6;   /// Register 5, bits 30 to 35.
        expected[5] = 4 << 2;   /// Register 7, bits 42 to 47.
        std::array<UInt32, 54> counts{};
        counts[0] = 4093;
        counts[1] = 1;
        counts[4] = 1;
        counts[53] = 1;
        for (UInt32 count : counts)
            appendLittleEndian(expected, count, 4);
        appendLittleEndian(expected, 4093, 2);
        EXPECT_EQ(serialize(counter), expected);
        expectRoundTrip(counter, expected);
    }
}

TEST(LiveHyperLogLogCounter, SizeEqualsPackedSize)
{
    pcg64 rng(12);
    for (const bool sequential : {false, true})
    {
        LiveHyperLogLogCounter live;
        PackedCounter packed;
        ASSERT_EQ(live.size(), packed.size());
        size_t next_check = 1;
        for (size_t i = 1; i <= 4'000'000; ++i)
        {
            const UInt32 value = sequential ? static_cast<UInt32>(i) : static_cast<UInt32>(rng());
            live.insert(value);
            packed.insert(value);
            if (i == next_check)
            {
                ASSERT_EQ(live.size(), packed.size()) << (sequential ? "sequential" : "random") << ", " << i << " values";
                next_check += std::max<size_t>(1, i / 64);
            }
        }
    }
}

TEST(LiveHyperLogLogCounter, ConsumeChange)
{
    LiveHyperLogLogCounter counter;
    EXPECT_FALSE(counter.consumeChange());
    counter.insert(1);
    EXPECT_TRUE(counter.consumeChange());
    EXPECT_FALSE(counter.consumeChange());
    counter.insert(1);
    EXPECT_FALSE(counter.consumeChange()) << "the same value raises no register";

    LiveHyperLogLogCounter merged;
    merged.mergeLive(counter);
    EXPECT_TRUE(merged.consumeChange());
    merged.mergeLive(counter);
    EXPECT_FALSE(merged.consumeChange());
    EXPECT_EQ(merged.size(), counter.size());
}

TEST(LiveHyperLogLogCounter, MergeLiveWhileInserting)
{
    static constexpr size_t writers = 4;
    static constexpr size_t values_per_writer = 1'000'000;
    auto value = [](size_t writer, size_t i) { return static_cast<UInt32>(intHash64(writer * values_per_writer / 2 + i)); };

    std::array<LiveHyperLogLogCounter, writers> counters;
    LiveHyperLogLogCounter merged;

    std::atomic<size_t> finished = 0;
    std::vector<std::jthread> threads;
    for (size_t writer = 0; writer < writers; ++writer)
    {
        threads.emplace_back(
            [&, writer]
            {
                for (size_t i = 0; i < values_per_writer; ++i)
                    counters[writer].insert(value(writer, i));
                finished.fetch_add(1);
            });
    }

    /// The estimate can drop where linear counting ends, so live `size` is not asserted monotonic.
    size_t refreshes = 0;
    UInt64 largest_estimate = 0;
    while (finished.load() < writers)
    {
        for (auto & counter : counters)
        {
            largest_estimate = std::max(largest_estimate, counter.size());
            if (counter.consumeChange())
                merged.mergeLive(counter);
        }
        largest_estimate = std::max(largest_estimate, merged.size());
        ++refreshes;
    }
    for (auto & thread : threads)
        thread.join();
    for (auto & counter : counters)
        merged.mergeLive(counter);

    LiveHyperLogLogCounter serial;
    for (size_t writer = 0; writer < writers; ++writer)
        for (size_t i = 0; i < values_per_writer; ++i)
            serial.insert(value(writer, i));
    EXPECT_EQ(merged.size(), serial.size()) << refreshes << " refreshes, largest live estimate " << largest_estimate;
}
