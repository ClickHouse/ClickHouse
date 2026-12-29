#include <gtest/gtest.h>

#include "config.h"

#if USE_AWS_S3

#include <IO/S3/RefreshableCredentialsProvider.h>

#include <Common/Exception.h>
#include <Common/ProfileEvents.h>
#include <base/scope_guard.h>

#include <Poco/Net/NetException.h>

#include <aws/core/utils/DateTime.h>

#include <atomic>
#include <chrono>
#include <future>
#include <memory>
#include <optional>
#include <string>
#include <thread>

namespace ProfileEvents
{
    extern const Event S3RefreshableCredentialsRefreshes;
    extern const Event S3RefreshableCredentialsRefreshFailures;
}

namespace DB::ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int MEMORY_LIMIT_EXCEEDED;
    extern const int POCO_EXCEPTION;
    extern const int QUERY_WAS_CANCELLED;
    extern const int S3_ERROR;
    extern const int TIMEOUT_EXCEEDED;
}

namespace
{

using namespace std::chrono_literals;
using DB::S3::RefreshableCredentialsProvider;
using TimePoint = std::chrono::system_clock::time_point;
using Duration = std::chrono::system_clock::duration;
using Credentials = std::optional<Aws::Auth::AWSCredentials>;

const TimePoint START{std::chrono::seconds(1'800'000'000)};
const TimePoint EXPIRATION = START + 1h;

/// Credentials whose values tell where they came from.
Aws::Auth::AWSCredentials makeCredentials(const std::string & name, std::optional<TimePoint> expiration = EXPIRATION)
{
    Aws::Auth::AWSCredentials result(Aws::String("key_id_" + name), Aws::String("secret_" + name), Aws::String("token_" + name));
    if (expiration)
        result.SetExpiration(Aws::Utils::DateTime(*expiration));
    return result;
}

UInt64 getEvent(ProfileEvents::Event event)
{
    return ProfileEvents::global_counters[event];
}

/// Fake system and monotonic clocks, which move only when the test moves them, and a source that counts the fetches.
/// The `n`-th fetch returns `next(n)`; by default, credentials named `fetched_<n>` that live for an hour.
class RefreshableCredentialsProviderTest : public ::testing::Test
{
protected:
    [[nodiscard]] TimePoint now() const { return START + system_elapsed.load(); }
    void advanceSystem(Duration duration) { system_elapsed.store(system_elapsed.load() + duration); }
    void advanceMonotonic(Duration duration) { monotonic_elapsed.store(monotonic_elapsed.load() + duration); }
    /// Both clocks.
    void advance(Duration duration)
    {
        advanceSystem(duration);
        advanceMonotonic(duration);
    }
    void set(TimePoint time) { advance(time - now()); }

    [[nodiscard]] Credentials fresh(size_t n, std::chrono::seconds lifetime = 1h) const
    {
        return makeCredentials("fetched_" + std::to_string(n), now() + lifetime);
    }

    std::unique_ptr<RefreshableCredentialsProvider>
    make(Aws::Auth::AWSCredentials initial = makeCredentials("initial"))
    {
        return std::make_unique<RefreshableCredentialsProvider>(
            std::move(initial),
            [this] { return next(++fetches); },
            [this] { return now(); },
            [this] { return std::chrono::steady_clock::time_point(1000s + monotonic_elapsed.load()); });
    }

    std::string key()
    {
        return std::string(provider->GetAWSCredentials().GetAWSAccessKeyId());
    }

    /// The message of the exception with `code` that `GetAWSCredentials` throws.
    std::string error(int code = DB::ErrorCodes::S3_ERROR)
    {
        try
        {
            (void)provider->GetAWSCredentials();
        }
        catch (const DB::Exception & e)
        {
            EXPECT_EQ(e.code(), code) << e.message();
            return e.message();
        }
        ADD_FAILURE() << "`GetAWSCredentials` did not throw";
        return {};
    }

    [[nodiscard]] UInt64 refreshes() const { return getEvent(ProfileEvents::S3RefreshableCredentialsRefreshes) - refreshes_before; }
    [[nodiscard]] UInt64 failures() const { return getEvent(ProfileEvents::S3RefreshableCredentialsRefreshFailures) - failures_before; }

    std::atomic<Duration> system_elapsed{};
    std::atomic<Duration> monotonic_elapsed{};
    std::atomic<size_t> fetches = 0;
    std::function<Credentials(size_t)> next = [this](size_t n) { return fresh(n); };
    std::unique_ptr<RefreshableCredentialsProvider> provider;
    const UInt64 refreshes_before = getEvent(ProfileEvents::S3RefreshableCredentialsRefreshes);
    const UInt64 failures_before = getEvent(ProfileEvents::S3RefreshableCredentialsRefreshFailures);
};

}

TEST_F(RefreshableCredentialsProviderTest, LongLivedCredentialsRefreshAtWindow)
{
    provider = make();
    /// The expiration follows the system clock.
    advanceMonotonic(2h);
    EXPECT_EQ(key(), "key_id_initial");
    set(EXPIRATION - 121s);
    EXPECT_EQ(key(), "key_id_initial");
    EXPECT_EQ(fetches, 0);

    set(EXPIRATION - 120s);
    EXPECT_EQ(key(), "key_id_fetched_1");
    EXPECT_EQ(key(), "key_id_fetched_1");
    EXPECT_EQ(fetches, 1);
    EXPECT_EQ(refreshes(), 1);
    EXPECT_EQ(failures(), 0);
}

/// Credentials that live shorter than the window are refreshed at half of their lifetime, not for every request.
TEST_F(RefreshableCredentialsProviderTest, ShortLivedCredentialsRefreshAtHalfLife)
{
    next = [this](size_t n) { return fresh(n, 60s); };
    provider = make(makeCredentials("initial", START + 60s));
    set(START + 29s);
    EXPECT_EQ(key(), "key_id_initial");
    set(START + 30s);
    EXPECT_EQ(key(), "key_id_fetched_1");

    /// A request every second for an hour: a fetch every 30 seconds.
    for (size_t i = 0; i < 3600; ++i)
    {
        advance(1s);
        (void)provider->GetAWSCredentials();
    }
    EXPECT_EQ(fetches, 121);
}

/// Credentials with a short remaining lifetime are not refreshed ahead of their expiration more often than the minimal interval.
/// Required refreshes ignore it.
TEST_F(RefreshableCredentialsProviderTest, MinimalIntervalBetweenProactiveFetches)
{
    next = [this](size_t n) { return fresh(n, 12s); };
    provider = make(makeCredentials("initial", START + 12s));
    set(START + 6s);
    EXPECT_EQ(key(), "key_id_fetched_1");

    /// The half of the lifetime of the fetched credentials: too early after the last fetch, by the monotonic clock.
    set(START + 12s);
    EXPECT_EQ(key(), "key_id_fetched_1");
    advanceSystem(3s);
    EXPECT_EQ(key(), "key_id_fetched_1");
    EXPECT_EQ(fetches, 1);
    advanceMonotonic(4s);
    EXPECT_EQ(key(), "key_id_fetched_2");

    advance(10s);
    provider->SetNeedRefresh();
    EXPECT_EQ(key(), "key_id_fetched_3");
    EXPECT_EQ(fetches, 3);
}

TEST_F(RefreshableCredentialsProviderTest, UnknownExpirationRefreshesOnlyWhenForced)
{
    next = [](size_t n) -> Credentials { return makeCredentials("fetched_" + std::to_string(n), std::nullopt); };
    provider = make(makeCredentials("initial", std::nullopt));
    advance(24h * 365);
    EXPECT_EQ(key(), "key_id_initial");
    EXPECT_EQ(fetches, 0);

    provider->SetNeedRefresh();
    EXPECT_EQ(key(), "key_id_fetched_1");
    EXPECT_EQ(key(), "key_id_fetched_1");
    EXPECT_EQ(fetches, 1);
}

/// A caching source gives the same keys with a later expiration: that is a refresh, after which nothing is fetched until the next
/// refresh point.
TEST_F(RefreshableCredentialsProviderTest, SameCredentialsWithLaterExpirationAreRefresh)
{
    next = [this](size_t) -> Credentials { return makeCredentials("initial", now() + 1h); };
    provider = make();
    set(EXPIRATION - 120s);
    EXPECT_EQ(key(), "key_id_initial");
    set(EXPIRATION + 10min);
    EXPECT_EQ(key(), "key_id_initial");
    EXPECT_EQ(fetches, 1);
    EXPECT_EQ(refreshes(), 1);
    EXPECT_EQ(failures(), 0);
}

/// A request signed with the replaced credentials is rejected after the refresh. The new ones are not fetched again and stay in use.
/// A rejection that comes later is about the new ones.
TEST_F(RefreshableCredentialsProviderTest, LateRejectionOfReplacedCredentialsIsIgnored)
{
    provider = make();
    provider->SetNeedRefresh();
    EXPECT_EQ(key(), "key_id_fetched_1");

    advance(10s - 1ms);
    provider->SetNeedRefresh();
    EXPECT_EQ(key(), "key_id_fetched_1");
    EXPECT_EQ(fetches, 1);

    advance(1ms);
    provider->SetNeedRefresh();
    EXPECT_EQ(key(), "key_id_fetched_2");
}

/// If the source gave the same credentials, the rejection is about them.
TEST_F(RefreshableCredentialsProviderTest, RejectionOfSameCredentialsIsNotIgnored)
{
    next = [this](size_t n) -> Credentials { return n == 1 ? makeCredentials("initial", now() + 1h) : fresh(n); };
    provider = make();
    provider->SetNeedRefresh();
    EXPECT_EQ(key(), "key_id_initial");
    provider->SetNeedRefresh();
    EXPECT_EQ(key(), "key_id_fetched_2");
}

/// A failed refresh ahead of the expiration keeps the current credentials, which are still valid. No credentials, empty and expired
/// ones are failures too. The next attempt is after the back-off, and not earlier than the minimal interval.
TEST_F(RefreshableCredentialsProviderTest, EarlyFailuresKeepCredentials)
{
    bool fail = true;
    next = [&](size_t n) -> Credentials
    {
        if (!fail)
            return fresh(n);
        switch (n % 4)
        {
            case 1: throw DB::Exception(DB::ErrorCodes::BAD_ARGUMENTS, "The catalog is unavailable");
            case 2: return std::nullopt;
            case 3: return makeCredentials("expired", now());
            default: return Aws::Auth::AWSCredentials();
        }
    };
    provider = make();

    TimePoint attempt_at = EXPIRATION - 120s;
    size_t expected_fetches = 0;
    for (const auto interval : {10s, 10s, 10s, 10s, 16s, 32s})
    {
        set(attempt_at);
        EXPECT_EQ(key(), "key_id_initial");
        EXPECT_EQ(fetches, ++expected_fetches);
        set(attempt_at + interval - 1ms);
        EXPECT_EQ(key(), "key_id_initial");
        EXPECT_EQ(fetches, expected_fetches);
        attempt_at += interval;
    }
    EXPECT_EQ(failures(), 6);
    EXPECT_EQ(refreshes(), 0);

    fail = false;
    set(attempt_at);
    EXPECT_EQ(key(), "key_id_fetched_7");
}

/// After a rejection a failed refresh fails the request. A `DB::Exception` of the source keeps its code. During the back-off a new
/// rejection fails with the same error without a fetch. The back-off doubles up to 60 s, and starts again after a success.
TEST_F(RefreshableCredentialsProviderTest, FailuresAfterRejectionBackOff)
{
    bool fail = true;
    next = [&](size_t n) -> Credentials
    {
        if (fail)
            throw DB::Exception(DB::ErrorCodes::BAD_ARGUMENTS, "The catalog refused");
        return fresh(n);
    };
    provider = make(makeCredentials("initial", std::nullopt));

    size_t expected_fetches = 0;
    for (const auto backoff : {1s, 2s, 4s, 8s, 16s, 32s, 60s, 60s})
    {
        provider->SetNeedRefresh();
        const auto message = error(DB::ErrorCodes::BAD_ARGUMENTS);
        EXPECT_NE(message.find("the storage rejected"), std::string::npos) << message;
        EXPECT_NE(message.find("The catalog refused"), std::string::npos) << message;
        EXPECT_EQ(fetches, ++expected_fetches);

        advance(backoff - 1ms);
        provider->SetNeedRefresh();
        EXPECT_EQ(error(DB::ErrorCodes::BAD_ARGUMENTS), message);
        EXPECT_EQ(fetches, expected_fetches);
        advance(1ms);
    }

    fail = false;
    provider->SetNeedRefresh();
    EXPECT_EQ(key(), "key_id_fetched_9");
    fail = true;
    advance(10s);
    provider->SetNeedRefresh();
    EXPECT_FALSE(error(DB::ErrorCodes::BAD_ARGUMENTS).empty());
    fail = false;
    advance(1s);
    provider->SetNeedRefresh();
    EXPECT_EQ(key(), "key_id_fetched_11");
}

/// A rejection may be about one object, as `AccessDenied`. If there are no new credentials, only the rejected request fails, and
/// the others go on with the current ones.
TEST_F(RefreshableCredentialsProviderTest, FailureAfterRejectionKeepsCredentialsForOtherRequests)
{
    next = [](size_t) -> Credentials { return std::nullopt; };
    provider = make();
    provider->SetNeedRefresh();
    EXPECT_NE(error().find("the source gave no credentials"), std::string::npos);
    EXPECT_EQ(key(), "key_id_initial");
    EXPECT_EQ(fetches, 1);
}

/// The back-off of failures ahead of the expiration does not delay the first fetch after a rejection.
TEST_F(RefreshableCredentialsProviderTest, FirstRequiredFetchIsNotBackedOff)
{
    bool fail = true;
    next = [&](size_t n) { return fail ? std::nullopt : fresh(n); };
    provider = make();
    set(EXPIRATION - 120s);
    EXPECT_EQ(key(), "key_id_initial");
    fail = false;
    advance(500ms);
    EXPECT_EQ(key(), "key_id_initial");
    EXPECT_EQ(fetches, 1);
    provider->SetNeedRefresh();
    EXPECT_EQ(key(), "key_id_fetched_2");
}

/// After the expiration a failed refresh fails the request, also during the back-off. The error names the cause and the expiration, never the credentials.
TEST_F(RefreshableCredentialsProviderTest, RefreshFailureAfterExpirationThrows)
{
    next = [](size_t) -> Credentials { throw Poco::Net::NetException("The catalog is unavailable"); };
    provider = make();
    set(EXPIRATION);
    const auto message = error(DB::ErrorCodes::POCO_EXCEPTION);
    EXPECT_NE(message.find("The catalog is unavailable"), std::string::npos) << message;
    const auto expiration = std::string(Aws::Utils::DateTime(EXPIRATION).ToGmtString(Aws::Utils::DateFormat::ISO_8601));
    EXPECT_NE(message.find(expiration), std::string::npos) << message;
    for (const auto * secret : {"key_id_initial", "secret_initial", "token_initial"})
        EXPECT_EQ(message.find(secret), std::string::npos) << message;

    advance(500ms);
    EXPECT_NE(error(DB::ErrorCodes::POCO_EXCEPTION).find("The catalog is unavailable"), std::string::npos);
    EXPECT_EQ(fetches, 1);
}

/// Cancellation, timeout and memory limit errors are not failures of the source: they propagate as they are, and change nothing.
TEST_F(RefreshableCredentialsProviderTest, CancellationTimeoutAndMemoryLimitPropagate)
{
    next = [this](size_t n) -> Credentials
    {
        if (n == 1)
            throw DB::Exception(DB::ErrorCodes::QUERY_WAS_CANCELLED, "Cancelled");
        if (n == 2)
            throw DB::Exception(DB::ErrorCodes::TIMEOUT_EXCEEDED, "Timeout exceeded");
        if (n == 3)
            throw DB::Exception(DB::ErrorCodes::MEMORY_LIMIT_EXCEEDED, "Memory limit exceeded");
        return fresh(n);
    };
    provider = make();
    set(EXPIRATION - 120s);
    EXPECT_FALSE(error(DB::ErrorCodes::QUERY_WAS_CANCELLED).empty());
    EXPECT_FALSE(error(DB::ErrorCodes::TIMEOUT_EXCEEDED).empty());
    EXPECT_FALSE(error(DB::ErrorCodes::MEMORY_LIMIT_EXCEEDED).empty());
    EXPECT_EQ(key(), "key_id_fetched_4");
    EXPECT_EQ(failures(), 0);
}

/// A cancelled required fetch leaves no failure: the next request fetches at once and does not get the cancellation.
TEST_F(RefreshableCredentialsProviderTest, CancellationOfRequiredFetchChangesNothing)
{
    next = [this](size_t n) -> Credentials
    {
        if (n == 1)
            throw DB::Exception(DB::ErrorCodes::QUERY_WAS_CANCELLED, "Cancelled");
        return fresh(n);
    };
    provider = make();
    provider->SetNeedRefresh();
    EXPECT_FALSE(error(DB::ErrorCodes::QUERY_WAS_CANCELLED).empty());
    EXPECT_EQ(key(), "key_id_fetched_2");
    EXPECT_EQ(failures(), 0);
}

/// While one request refreshes the credentials ahead of their expiration, the others use the current ones without waiting.
TEST_F(RefreshableCredentialsProviderTest, ConcurrentRequestsDuringProactiveRefresh)
{
    std::promise<void> fetch_started;
    std::promise<void> release_fetch;
    std::shared_future<void> fetch_released = release_fetch.get_future().share();
    next = [&](size_t n)
    {
        fetch_started.set_value();
        fetch_released.wait();
        return fresh(n);
    };
    provider = make();
    set(EXPIRATION - 120s);

    std::string refreshing_result;
    std::thread refreshing;
    bool released = false;
    SCOPE_EXIT({
        if (!released)
            release_fetch.set_value();
        if (refreshing.joinable())
            refreshing.join();
    });

    refreshing = std::thread([&] { refreshing_result = key(); });
    fetch_started.get_future().wait();
    EXPECT_EQ(key(), "key_id_initial");

    released = true;
    release_fetch.set_value();
    refreshing.join();
    EXPECT_EQ(refreshing_result, "key_id_fetched_1");
    EXPECT_EQ(key(), "key_id_fetched_1");
    EXPECT_EQ(fetches, 1);
}

#endif
