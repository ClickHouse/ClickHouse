#include <gtest/gtest.h>

#include <Common/ErrorCodes.h>
#include <Common/Exception.h>
#include <Common/OTLPHTTPClient.h>

#include <Poco/Net/NetException.h>

#include <atomic>
#include <chrono>
#include <memory>
#include <string>

namespace DB::ErrorCodes
{
extern const int TIMEOUT_EXCEEDED;
}

namespace
{

using Clock = std::chrono::steady_clock;
using namespace std::chrono_literals;

/// A lookup that ends when the test answers it; every lookup after the first one never ends. Counts its calls.
class AnsweredLookup
{
public:
    AnsweredLookup()
        : answer(promise.get_future().share()), never(never_promise.get_future().share()), count(std::make_shared<std::atomic<size_t>>(0))
    {
    }

    [[nodiscard]] DB::OTLPHostLookup::Lookup function() const
    {
        return [first_answer = answer, no_answer = never, calls = count]
        {
            auto call = calls->fetch_add(1);
            return call == 0 ? first_answer.get() : no_answer.get();
        };
    }

    [[nodiscard]] size_t calls() const { return count->load(); }

    void answerWith(const std::string & address) { promise.set_value(Poco::Net::IPAddress(address)); }

private:
    std::promise<Poco::Net::IPAddress> promise;
    std::shared_future<Poco::Net::IPAddress> answer;
    std::promise<Poco::Net::IPAddress> never_promise;
    std::shared_future<Poco::Net::IPAddress> never;
    std::shared_ptr<std::atomic<size_t>> count;
};

}

TEST(OTLPHostLookup, ALookupDoneInTimeIsReturned)
{
    AnsweredLookup lookup_source;
    DB::OTLPHostLookup lookup(lookup_source.function());
    lookup_source.answerWith("127.0.0.1");

    EXPECT_EQ(lookup.resolve(Clock::now() + 5s).toString(), "127.0.0.1");
    EXPECT_EQ(lookup_source.calls(), 1);
}

TEST(OTLPHostLookup, ASlowLookupIsGivenUpAtTheDeadline)
{
    AnsweredLookup lookup_source;
    DB::OTLPHostLookup lookup(lookup_source.function());
    const auto before = Clock::now();

    try
    {
        (void)lookup.resolve(before + 50ms);
        FAIL() << "the lookup was awaited";
    }
    catch (const DB::Exception & e)
    {
        EXPECT_EQ(e.code(), DB::ErrorCodes::TIMEOUT_EXCEEDED);
    }
    EXPECT_GE(Clock::now(), before + 50ms);
    EXPECT_LT(Clock::now(), before + 5s);
}

TEST(OTLPHostLookup, TheNextCallerAwaitsTheSameSlowLookup)
{
    AnsweredLookup lookup_source;
    DB::OTLPHostLookup lookup(lookup_source.function());
    try
    {
        (void)lookup.resolve(Clock::now() + 10ms);
        FAIL() << "the lookup was awaited";
    }
    catch (const DB::Exception & e)
    {
        EXPECT_EQ(e.code(), DB::ErrorCodes::TIMEOUT_EXCEEDED);
    }

    /// The lookup of the first caller is still the one of the second, wherever it is.
    lookup_source.answerWith("::1");
    EXPECT_EQ(lookup.resolve(Clock::now() + 5s).toString(), "::1");
    EXPECT_EQ(lookup_source.calls(), 1);
}

TEST(OTLPHostLookup, AFinishedLookupIsNotUsedAgain)
{
    AnsweredLookup lookup_source;
    DB::OTLPHostLookup lookup(lookup_source.function());
    lookup_source.answerWith("127.0.0.1");
    (void)lookup.resolve(Clock::now() + 5s);

    /// The next lookup is a new one: nothing answers it, so the deadline is met.
    try
    {
        (void)lookup.resolve(Clock::now() + 50ms);
        FAIL() << "the address of the finished lookup was returned again";
    }
    catch (const DB::Exception & e)
    {
        EXPECT_EQ(e.code(), DB::ErrorCodes::TIMEOUT_EXCEEDED);
    }
    EXPECT_EQ(lookup_source.calls(), 2);
}

TEST(OTLPHostLookup, TheErrorOfALookupIsRethrownAndTheNextLookupIsNew)
{
    size_t calls = 0;
    DB::OTLPHostLookup lookup([&calls]() -> Poco::Net::IPAddress
    {
        /// The first lookup fails, the others succeed.
        const bool first = calls == 0;
        ++calls;
        if (first)
            throw Poco::Net::DNSException("DNS error");
        return Poco::Net::IPAddress("127.0.0.1");
    });

    try
    {
        (void)lookup.resolve(Clock::now() + 5s);
        FAIL() << "the error of the lookup was not rethrown";
    }
    catch (const Poco::Net::DNSException & e)
    {
        EXPECT_STREQ(e.what(), "DNS error");
    }
    EXPECT_EQ(lookup.resolve(Clock::now() + 5s).toString(), "127.0.0.1");
    EXPECT_EQ(calls, 2);
}
