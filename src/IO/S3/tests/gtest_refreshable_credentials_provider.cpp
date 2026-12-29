#include <gtest/gtest.h>

#include "config.h"

#if USE_AWS_S3

#include <IO/S3/RefreshableCredentialsProvider.h>

#include <Common/Exception.h>

#include <Poco/Net/NetException.h>

#include <atomic>
#include <chrono>
#include <functional>
#include <future>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <vector>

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
using Credentials = std::optional<Aws::Auth::AWSCredentials>;

/// Credentials whose values tell where they came from.
Aws::Auth::AWSCredentials makeCredentials(const std::string & name)
{
    return Aws::Auth::AWSCredentials(Aws::String("key_id_" + name), Aws::String("secret_" + name), Aws::String("token_" + name));
}

/// A fake clock, which moves only when the test moves it, and a source that counts the fetches.
/// The `n`-th fetch returns `next(n)`; by default, credentials named `fetched_<n>`.
class RefreshableCredentialsProviderTest : public ::testing::Test
{
protected:
    std::string key() { return std::string(provider.GetAWSCredentials().GetAWSAccessKeyId()); }

    /// The message of the exception with `code` that `GetAWSCredentials` throws.
    std::string error(int code = DB::ErrorCodes::S3_ERROR)
    {
        try
        {
            (void)provider.GetAWSCredentials();
        }
        catch (const DB::Exception & e)
        {
            EXPECT_EQ(e.code(), code) << e.message();
            return e.message();
        }
        ADD_FAILURE() << "`GetAWSCredentials` did not throw";
        return {};
    }

    std::chrono::steady_clock::time_point now{1000s};
    std::atomic<size_t> fetches = 0;
    std::function<Credentials(size_t)> next = [](size_t n) -> Credentials { return makeCredentials("fetched_" + std::to_string(n)); };
    RefreshableCredentialsProvider provider{makeCredentials("initial"), [this] { return next(++fetches); }, [this] { return now; }};
};

}

TEST_F(RefreshableCredentialsProviderTest, RefreshesOnlyAfterRejection)
{
    EXPECT_EQ(key(), "key_id_initial");
    EXPECT_EQ(fetches, 0);

    provider.SetNeedRefresh();
    EXPECT_EQ(key(), "key_id_fetched_1");
    EXPECT_EQ(key(), "key_id_fetched_1");
    EXPECT_EQ(fetches, 1);
}

/// A failed refresh fails the requests until a fetch succeeds. A `DB::Exception` of the source keeps its code.
/// The back-off doubles up to 60 s, and starts from 1 s again after a success.
TEST_F(RefreshableCredentialsProviderTest, FailuresBackOff)
{
    const auto succeed = next;
    const auto fail = [](size_t) -> Credentials { throw DB::Exception(DB::ErrorCodes::BAD_ARGUMENTS, "The catalog refused"); };
    next = fail;
    provider.SetNeedRefresh();

    size_t expected_fetches = 0;
    for (const auto backoff : {1s, 2s, 4s, 8s, 16s, 32s, 60s, 60s})
    {
        EXPECT_NE(error(DB::ErrorCodes::BAD_ARGUMENTS).find("The catalog refused"), std::string::npos);
        EXPECT_EQ(fetches, ++expected_fetches);
        now += backoff - 1ms;
        EXPECT_NE(error(DB::ErrorCodes::BAD_ARGUMENTS).find("The catalog refused"), std::string::npos);
        EXPECT_EQ(fetches, expected_fetches);
        now += 1ms;
    }

    next = succeed;
    EXPECT_EQ(key(), "key_id_fetched_9");
    next = fail;
    provider.SetNeedRefresh();
    EXPECT_FALSE(error(DB::ErrorCodes::BAD_ARGUMENTS).empty());
    next = succeed;
    now += 1s;
    EXPECT_EQ(key(), "key_id_fetched_11");
}

/// A `Poco::Exception` of the source becomes a `DB::Exception`, which `S3::Client` does not retry as a network error of S3.
/// Missing and empty credentials are failures too. The error never has the credentials.
TEST_F(RefreshableCredentialsProviderTest, NoCredentialsAreFailure)
{
    next = [](size_t n) -> Credentials
    {
        if (n == 1)
            throw Poco::Net::NetException("The catalog is unavailable");
        if (n == 2)
            return std::nullopt;
        return Aws::Auth::AWSCredentials();
    };
    provider.SetNeedRefresh();
    const std::vector<std::pair<int, std::string>> expected = {
        {DB::ErrorCodes::POCO_EXCEPTION, "The catalog is unavailable"},
        {DB::ErrorCodes::S3_ERROR, "gave no credentials"},
        {DB::ErrorCodes::S3_ERROR, "gave empty credentials"}};
    for (const auto & [code, cause] : expected)
    {
        const auto message = error(code);
        EXPECT_NE(message.find(cause), std::string::npos) << message;
        EXPECT_EQ(message.find("_initial"), std::string::npos) << message;
        now += 60s;
    }
}

/// Cancellation, timeout and memory errors propagate as they are, and the next request fetches at once.
TEST_F(RefreshableCredentialsProviderTest, CancellationTimeoutAndMemoryErrorsPropagate)
{
    next = [](size_t n) -> Credentials
    {
        if (n == 1)
            throw DB::Exception(DB::ErrorCodes::QUERY_WAS_CANCELLED, "Cancelled");
        if (n == 2)
            throw DB::Exception(DB::ErrorCodes::TIMEOUT_EXCEEDED, "Timeout exceeded");
        if (n == 3)
            throw DB::Exception(DB::ErrorCodes::MEMORY_LIMIT_EXCEEDED, "Memory limit exceeded");
        return makeCredentials("fetched_" + std::to_string(n));
    };
    provider.SetNeedRefresh();
    EXPECT_EQ(error(DB::ErrorCodes::QUERY_WAS_CANCELLED), "Cancelled");
    EXPECT_EQ(error(DB::ErrorCodes::TIMEOUT_EXCEEDED), "Timeout exceeded");
    EXPECT_EQ(error(DB::ErrorCodes::MEMORY_LIMIT_EXCEEDED), "Memory limit exceeded");
    EXPECT_EQ(key(), "key_id_fetched_4");
}

/// Concurrent requests share one fetch, also if S3 rejects the old credentials again while it runs.
TEST_F(RefreshableCredentialsProviderTest, ConcurrentRequestsFetchOnce)
{
    std::promise<void> fetch_started;
    std::promise<void> release_fetch;
    next = [&](size_t n) -> Credentials
    {
        if (n == 1)
        {
            fetch_started.set_value();
            release_fetch.get_future().wait();
        }
        return makeCredentials("fetched_" + std::to_string(n));
    };
    provider.SetNeedRefresh();

    std::vector<std::future<std::string>> results;
    results.push_back(std::async(std::launch::async, [&] { return key(); }));
    fetch_started.get_future().wait();
    for (size_t i = 0; i < 4; ++i)
        results.push_back(std::async(std::launch::async, [&] { return key(); }));
    provider.SetNeedRefresh();
    release_fetch.set_value();

    for (auto & result : results)
        EXPECT_EQ(result.get(), "key_id_fetched_1");
    EXPECT_EQ(fetches, 1);
}

/// `refreshNow` fetches without a rejection. No credentials keep the current ones, and exceptions propagate as they are.
TEST_F(RefreshableCredentialsProviderTest, RefreshNow)
{
    EXPECT_TRUE(provider.refreshNow());
    EXPECT_EQ(key(), "key_id_fetched_1");

    next = [](size_t) -> Credentials { return std::nullopt; };
    EXPECT_FALSE(provider.refreshNow());
    EXPECT_EQ(key(), "key_id_fetched_1");

    next = [](size_t) -> Credentials { throw DB::Exception(DB::ErrorCodes::BAD_ARGUMENTS, "The catalog refused"); };
    EXPECT_THROW(provider.refreshNow(), DB::Exception);
    EXPECT_EQ(key(), "key_id_fetched_1");
    EXPECT_EQ(fetches, 3);
}

#endif
