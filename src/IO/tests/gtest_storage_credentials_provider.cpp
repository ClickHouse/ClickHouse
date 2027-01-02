#include <gtest/gtest.h>

#include <IO/StorageCredentialsProvider.h>
#include <Common/Exception.h>

#include <functional>
#include <thread>

using namespace DB;
using namespace std::chrono_literals;

namespace DB::ErrorCodes
{
    extern const int NETWORK_ERROR;
}

namespace
{

class TestSource final : public ICredentialsSource
{
public:
    explicit TestSource(std::function<std::optional<StorageCredentials>()> fetch_) : fetch_function(std::move(fetch_)) {}
    std::optional<StorageCredentials> fetch() override { return fetch_function(); }

private:
    const std::function<std::optional<StorageCredentials>()> fetch_function;
};

/// A provider with the token "first", whose source answers with `answer`. The time stands still unless a test moves `now`.
struct StorageCredentialsProviderTest : public testing::Test
{
    using TimePoint = StorageCredentialsProvider::TimePoint;

    StorageCredentialsProviderPtr createProvider(std::optional<TimePoint> expires_at)
    {
        return std::make_shared<StorageCredentialsProvider>(
            createToken("first", expires_at),
            std::make_shared<TestSource>([this]
            {
                ++fetches;
                return answer();
            }),
            [this] { return now; });
    }

    static StorageCredentials createToken(std::string_view token, std::optional<TimePoint> expires_at)
    {
        return {.value = BearerToken{SecretString(token)}, .expires_at = expires_at};
    }

    static String getToken(StorageCredentialsProvider & provider)
    {
        return String(std::get<BearerToken>(provider.get().value).token);
    }

    TimePoint now{std::chrono::hours(1'000)};
    size_t fetches = 0;
    std::function<std::optional<StorageCredentials>()> answer = [this] { return createToken("refreshed", now + 1h); };
};

}

TEST_F(StorageCredentialsProviderTest, RefreshesBeforeExpiration)
{
    auto provider = createProvider(now + 1h);

    now += 54min;
    EXPECT_EQ(getToken(*provider), "first");
    EXPECT_EQ(fetches, 0);

    now += 1min;
    EXPECT_EQ(getToken(*provider), "refreshed");
    EXPECT_EQ(provider->getGeneration(), 1);

    /// The next refresh depends on the expiration of the new credentials.
    now += 54min;
    EXPECT_EQ(getToken(*provider), "refreshed");
    EXPECT_EQ(fetches, 1);
    now += 1min;
    EXPECT_EQ(getToken(*provider), "refreshed");
    EXPECT_EQ(fetches, 2);
}

TEST_F(StorageCredentialsProviderTest, UnknownExpirationIsNotRefreshed)
{
    auto provider = createProvider(std::nullopt);
    now += 24h * 365;
    EXPECT_EQ(getToken(*provider), "first");
    EXPECT_EQ(fetches, 0);
}

/// Credentials that live shorter than the refresh window are not refreshed for every request.
TEST_F(StorageCredentialsProviderTest, ShortLivedCredentialsAreRefreshedInTheMiddle)
{
    auto provider = createProvider(now + 4min);
    now += 119s;
    EXPECT_EQ(getToken(*provider), "first");
    now += 1s;
    EXPECT_EQ(getToken(*provider), "refreshed");
}

/// The current credentials are valid until the expiration, so a failure of the source does not fail the requests.
TEST_F(StorageCredentialsProviderTest, FailedEarlyRefreshKeepsCredentials)
{
    const std::vector<std::function<std::optional<StorageCredentials>()>> failures{
        []() -> std::optional<StorageCredentials> { throw Exception(ErrorCodes::NETWORK_ERROR, "The catalog is not available"); },
        [] { return std::nullopt; },
        [] { return StorageCredentials{AWSKeys{}}; }};

    const auto good_answer = answer;
    for (const auto & failure : failures)
    {
        fetches = 0;
        auto provider = createProvider(now + 1h);
        now += 56min;

        answer = failure;
        EXPECT_EQ(getToken(*provider), "first");
        EXPECT_EQ(getToken(*provider), "first");
        EXPECT_EQ(fetches, 1);
        EXPECT_EQ(provider->getGeneration(), 0);

        /// The next attempt is in the middle of the remaining four minutes.
        now += 119s;
        EXPECT_EQ(getToken(*provider), "first");
        EXPECT_EQ(fetches, 1);
        now += 1s;
        answer = good_answer;
        EXPECT_EQ(getToken(*provider), "refreshed");
        EXPECT_EQ(fetches, 2);
    }
}

/// The source of the credentials can be a cache, which gives the same ones until they expire.
TEST_F(StorageCredentialsProviderTest, SourceWithSameCredentialsIsNotAskedForEveryRequest)
{
    const auto expires_at = now + 1h;
    answer = [&] { return createToken("first", expires_at); };
    auto provider = createProvider(expires_at);
    for (; now < expires_at + 1h; now += 1s)
        EXPECT_EQ(getToken(*provider), "first");
    EXPECT_LE(fetches, 8);
}

/// Only the storage decides that the credentials are not valid. Then an exception of the source propagates.
TEST_F(StorageCredentialsProviderTest, ExpiredCredentialsAreRefreshedAfterRejection)
{
    auto provider = createProvider(now - 1s);
    EXPECT_EQ(getToken(*provider), "first");
    EXPECT_EQ(fetches, 0);

    const auto good_answer = answer;
    answer = []() -> std::optional<StorageCredentials> { throw Exception(ErrorCodes::NETWORK_ERROR, "The catalog is not available"); };
    EXPECT_THROW((void)provider->refreshRejected(provider->getGeneration()), Exception);

    answer = good_answer;
    EXPECT_TRUE(provider->refreshRejected(provider->getGeneration()));
    EXPECT_EQ(getToken(*provider), "refreshed");
}

/// The requests that do not refresh the credentials keep using the current ones, without waiting for the source.
TEST_F(StorageCredentialsProviderTest, OtherRequestsDoNotWaitForEarlyRefresh)
{
    StorageCredentialsProviderPtr provider;
    String token_of_other_request;
    answer = [&]
    {
        std::thread other_request([&] { token_of_other_request = getToken(*provider); });
        other_request.join();
        return createToken("refreshed", now + 1h);
    };
    provider = createProvider(now + 1h);
    now += 56min;

    EXPECT_EQ(getToken(*provider), "refreshed");
    EXPECT_EQ(token_of_other_request, "first");
    EXPECT_EQ(fetches, 1);
}
