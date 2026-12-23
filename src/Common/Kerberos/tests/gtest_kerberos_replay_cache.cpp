#include <Common/Exception.h>
#include <Common/Kerberos/GSSKerberosContext.h>
#include <Common/Kerberos/GSSReplayCache.h>
#include <Common/Kerberos/Keytab.h>
#include <Common/Kerberos/Types.h>
#include <Common/Kerberos/tests/KerberosTemporaryReplayCache.h>

#include <gtest/gtest.h>

#include <atomic>
#include <limits>
#include <thread>
#include <vector>

using namespace DB;
using namespace DB::Kerberos;

namespace
{

constexpr Int64 NOW = 1800000000;
constexpr UInt32 SKEW = 300;
constexpr Time START{NOW, 500000};

#define EXPECT_ERROR(statement, text) \
    do \
    { \
        try \
        { \
            statement; \
            ADD_FAILURE() << "no exception"; \
        } \
        catch (const DB::Exception & e) \
        { \
            EXPECT_NE(e.message().find(text), String::npos) << e.message(); \
        } \
    } while (false)

/// Records an authenticator stamped at `time` and checked at the same time.
void recordAt(GSSReplayCache & cache, std::string_view ciphertext, Time time)
{
    cache.record(ciphertext, time, SKEW, time);
}

}

TEST(KerberosReplayCache, ReplayRefused)
{
    GSSReplayCache cache(START);
    const Time time{NOW + 1, 0};
    recordAt(cache, "first", time);
    recordAt(cache, "second", time);
    EXPECT_ERROR(recordAt(cache, "first", time), "Request is a replay");
    /// Also later, within the skew, and at its last second.
    EXPECT_ERROR(cache.record("first", time, SKEW, Time{NOW + 1 + SKEW, 999999}), "Request is a replay");
    EXPECT_EQ(cache.size(), 2);
}

TEST(KerberosReplayCache, StampedBeforeStartRefused)
{
    GSSReplayCache cache(START);
    EXPECT_ERROR(recordAt(cache, "a", Time{NOW - 1, 999999}), "predates the start of this server");
    EXPECT_ERROR(recordAt(cache, "b", Time{NOW, 499999}), "predates the start of this server");
    /// The message names both times and the client clock lag.
    EXPECT_ERROR(recordAt(cache, "c", Time{NOW - 10, 7}), "20270115075950Z and 7 microseconds");
    EXPECT_ERROR(recordAt(cache, "c", Time{NOW - 10, 7}), "20270115080000Z and 500000 microseconds");
    EXPECT_ERROR(recordAt(cache, "c", Time{NOW - 10, 7}), "A client clock that is behind the server's");
    EXPECT_EQ(cache.size(), 0);
}

TEST(KerberosReplayCache, StampedAfterStartAccepted)
{
    GSSReplayCache cache(START);
    recordAt(cache, "a", Time{NOW, 500001});
    recordAt(cache, "b", Time{NOW + 1, 0});
    /// A client clock ahead of the server's.
    cache.record("c", Time{NOW + SKEW, 0}, SKEW, Time{NOW, 600000});
    EXPECT_EQ(cache.size(), 3);
}

/// The previous process may have used an authenticator stamped in the microsecond of the start.
TEST(KerberosReplayCache, StampedAtStartRefused)
{
    GSSReplayCache cache(START);
    EXPECT_ERROR(recordAt(cache, "a", START), "predates the start of this server");
    recordAt(cache, "a", Time{START.seconds, START.microseconds + 1});
}

/// The start time is fixed: after the clock of the server stepped back, authenticators stamped before it stay refused.
TEST(KerberosReplayCache, StartFixedWhenClockStepsBack)
{
    GSSReplayCache cache(START);
    EXPECT_ERROR(cache.record("a", Time{NOW - 100, 0}, SKEW, Time{NOW - 100, 0}), "predates the start of this server");
    EXPECT_EQ(cache.getStartTime().seconds, NOW);
    EXPECT_EQ(cache.getStartTime().microseconds, 500000);
}

TEST(KerberosReplayCache, ProcessWideInstance)
{
    const Time before = currentTime();
    GSSReplayCache::initializeProcessWide();
    const auto cache = GSSReplayCache::getProcessWide();
    EXPECT_EQ(cache, GSSReplayCache::getProcessWide());
    /// Created by this test or by an earlier one of the same process, never later than now.
    const Time start = cache->getStartTime();
    const Time after = currentTime();
    EXPECT_TRUE(start.seconds < after.seconds || (start.seconds == after.seconds && start.microseconds <= after.microseconds));
    EXPECT_TRUE(start.seconds <= before.seconds + 1);
}

TEST(KerberosReplayCache, FullRefusesAndExpiryFreesRoom)
{
    GSSReplayCache cache(START, 2);
    const Time time{NOW + 1, 0};
    recordAt(cache, "a", time);
    recordAt(cache, "b", Time{NOW + 2, 0});
    EXPECT_ERROR(recordAt(cache, "c", Time{NOW + 3, 0}), "The Kerberos replay cache is full");
    /// At the last second of the skew of `a` it still lives.
    EXPECT_ERROR(cache.record("c", Time{NOW + 3, 0}, SKEW, Time{NOW + 1 + SKEW, 0}), "is full");
    /// One second later `a` expired, so there is room for one.
    cache.record("c", Time{NOW + 3, 0}, SKEW, Time{NOW + 2 + SKEW, 0});
    EXPECT_EQ(cache.size(), 2);
    EXPECT_ERROR(cache.record("d", Time{NOW + 3, 0}, SKEW, Time{NOW + 2 + SKEW, 0}), "is full");
    /// After everything expired, the cache is empty but for the new entry.
    cache.record("e", Time{NOW + 1000, 0}, SKEW, Time{NOW + 1000, 0});
    EXPECT_EQ(cache.size(), 1);
}

/// A caller that checked the skew with an early `now` and stalled while the entry of the original was removed.
TEST(KerberosReplayCache, StalledCallerRefused)
{
    GSSReplayCache cache(START);
    const Time original{NOW + 10, 250};
    recordAt(cache, "a", original);
    /// Another caller later removes the entry of `a`.
    recordAt(cache, "b", Time{NOW + 10 + SKEW + 1, 0});
    EXPECT_EQ(cache.size(), 1);
    /// The replay of `a`, checked at the time of `a`, cannot be found any more, so it is refused.
    EXPECT_ERROR(cache.record("a", original, SKEW, original), "too old to check for a replay");
    /// So is anything stamped at or before it, also with a larger skew after a reload.
    EXPECT_ERROR(cache.record("x", Time{NOW + 10, 0}, 3 * SKEW, Time{NOW + 10 + SKEW + 1, 0}), "too old to check for a replay");
    /// An authenticator stamped after the removed one is checked as usual.
    recordAt(cache, "y", Time{NOW + 10, 251});
    EXPECT_ERROR(recordAt(cache, "y", Time{NOW + 10, 251}), "Request is a replay");
}

TEST(KerberosReplayCache, TimeOutOfRange)
{
    GSSReplayCache cache(START);
    const Time time{std::numeric_limits<Int64>::max() - 1, 0};
    EXPECT_ERROR(cache.record("a", time, SKEW, Time{NOW, 0}), "out of range");
}

TEST(KerberosReplayCache, ZeroEntriesRefused)
{
    EXPECT_ERROR(GSSReplayCache(START, 0), "at least one entry");
}

/// Every thread records its own authenticators and all threads the same shared ones: each is accepted exactly once.
TEST(KerberosReplayCache, Concurrent)
{
    GSSReplayCache cache(START);
    constexpr size_t threads = 8;
    constexpr size_t per_thread = 200;
    std::atomic<size_t> accepted_shared = 0;
    std::atomic<size_t> refused_own = 0;
    std::vector<std::thread> workers;
    for (size_t t = 0; t < threads; ++t)
    {
        workers.emplace_back(
            [&cache, &accepted_shared, &refused_own, t]
            {
                for (size_t i = 0; i < per_thread; ++i)
                {
                    const Time time{NOW + 1 + static_cast<Int64>(i % 10), static_cast<Int32>(i)};
                    try
                    {
                        recordAt(cache, fmt::format("own {} {}", t, i), time);
                    }
                    catch (const DB::Exception &)
                    {
                        ++refused_own;
                    }
                    try
                    {
                        recordAt(cache, fmt::format("shared {}", i), time);
                        ++accepted_shared;
                    }
                    catch (const DB::Exception & e)
                    {
                        EXPECT_NE(e.message().find("Request is a replay"), String::npos) << e.message();
                    }
                }
            });
    }
    for (auto & worker : workers)
        worker.join();
    EXPECT_EQ(refused_own.load(), 0);
    EXPECT_EQ(accepted_shared.load(), per_thread);
    EXPECT_EQ(cache.size(), threads * per_thread + per_thread);
}

/// The clock skew has no upper bound: the cache is bounded by entries, not by time.
TEST(KerberosReplayCache, LargeClockSkewAccepted)
{
    auto keytab = std::make_shared<const Keytab>(Keytab::parse(String("\x05\x02", 2)));
    GSSKerberosAcceptor(keytab, {}, 3600, TemporaryReplayCache::fresh());
}
