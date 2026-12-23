#include <Access/GSSAcceptor.h>
#include <Common/Exception.h>
#include <Common/Kerberos/GSSKerberosContext.h>
#include <Common/Kerberos/GSSReplayCache.h>
#include <Common/Kerberos/KDCClient.h>
#include <Common/Kerberos/Keytab.h>
#include <Common/Kerberos/Types.h>
#include <Common/Kerberos/tests/KerberosFakeKDC.h>
#include <Common/Kerberos/tests/KerberosTemporaryReplayCache.h>
#include <Common/Kerberos/tests/KerberosTestConfig.h>
#include <Common/Logger.h>
#include <base/scope_guard.h>

#include <gtest/gtest.h>

#include <atomic>
#include <filesystem>
#include <fstream>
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
    EXPECT_ERROR(cache.record("first", time, SKEW, Time{NOW + 1 + SKEW, 999999}), "Request is a replay");
    EXPECT_EQ(cache.size(), 2);
}

TEST(KerberosReplayCache, StampedBeforeStartRefused)
{
    GSSReplayCache cache(START);
    EXPECT_ERROR(recordAt(cache, "a", Time{NOW - 1, 999999}), "predates the start of this server");
    EXPECT_ERROR(recordAt(cache, "b", Time{NOW, 499999}), "predates the start of this server");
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
    EXPECT_ERROR(cache.record("c", Time{NOW + 3, 0}, SKEW, Time{NOW + 1 + SKEW, 0}), "is full");
    cache.record("c", Time{NOW + 3, 0}, SKEW, Time{NOW + 2 + SKEW, 0});
    EXPECT_EQ(cache.size(), 2);
    EXPECT_ERROR(cache.record("d", Time{NOW + 3, 0}, SKEW, Time{NOW + 2 + SKEW, 0}), "is full");
    cache.record("e", Time{NOW + 1000, 0}, SKEW, Time{NOW + 1000, 0});
    EXPECT_EQ(cache.size(), 1);
}

/// A caller that checked the skew with an early `now` and stalled while the entry of the original was removed.
TEST(KerberosReplayCache, StalledCallerRefused)
{
    GSSReplayCache cache(START);
    const Time original{NOW + 10, 250};
    recordAt(cache, "a", original);
    recordAt(cache, "b", Time{NOW + 10 + SKEW + 1, 0});
    EXPECT_EQ(cache.size(), 1);
    EXPECT_ERROR(cache.record("a", original, SKEW, original), "too old to check for a replay");
    EXPECT_ERROR(cache.record("x", Time{NOW + 10, 0}, 3 * SKEW, Time{NOW + 10 + SKEW + 1, 0}), "too old to check for a replay");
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

TEST(KerberosReplayCache, TicketOfAnotherServiceOfTheKeytabIsNotRecorded)
{
    /// With `principal` `HTTP`, a ticket for another service of the keytab is refused before its authenticator is recorded.
    const PrincipalName alice = PrincipalName::parse("alice@TEST.REALM");
    PrincipalName http = PrincipalName::parse("HTTP/host.test@TEST.REALM");
    PrincipalName other = PrincipalName::parse("svc/host.test@TEST.REALM");
    http.type = NameType::SRV_HST;
    other.type = NameType::SRV_HST;
    const EncryptionKey alice_key = generateRandomKey(FakeKDC::AES256);
    const EncryptionKey http_key = generateRandomKey(FakeKDC::AES256);
    const EncryptionKey other_key = generateRandomKey(FakeKDC::AES256);

    FakeKDC::FakeRealm realm{"TEST.REALM"};
    FakeKDC::FakeKDCServer server{[&](std::string_view request) { return realm.handle(request); }};
    const ScopedCurrentKerberosConfig kerberos_config{FakeKDC::makeConfig({{"TEST.REALM", {server.getPort()}}})};
    realm.addClientKey(alice, alice_key);
    realm.addServiceKey(http, http_key);
    realm.addServiceKey(other, other_key);

    String directory = (std::filesystem::temp_directory_path() / "kerberos_replay_cache_service_XXXXXX").string();
    ASSERT_NE(::mkdtemp(directory.data()), nullptr);
    SCOPE_EXIT({
        std::error_code error;
        std::filesystem::remove_all(directory, error);
    });
    const String keytab_bytes = FakeKDC::makeKeytab({{http, {http_key, 1}}, {other, {other_key, 1}}});
    const String keytab_path = directory + "/services.keytab";
    std::ofstream(keytab_path, std::ios::binary) << keytab_bytes;

    const KDCClient kdc_client(Config::getCurrent());
    const Credential ticket_granting_ticket
        = kdc_client.getInitialCredential(Keytab::parse(FakeKDC::makeKeytab({{alice, {alice_key, 1}}})), alice);
    /// The replay cache of the process refuses authenticators made before it existed.
    GSSReplayCache::getProcessWide();
    const String other_token = GSSKerberosInitiator(kdc_client.getServiceTicket(ticket_granting_ticket, other).ticket, GSSFlag::MUTUAL).step("");

    const auto log = getLogger("KerberosReplayCache");
    GSSAcceptorContext context({.principal = "HTTP", .realm = "", .keytab = keytab_path});
    context.processToken(other_token, log);
    EXPECT_TRUE(context.isFailed());
    /// The refusal did not record the authenticator: an acceptor of the other service still accepts it once.
    auto keytab = std::make_shared<const Keytab>(Keytab::parse(keytab_bytes));
    GSSKerberosAcceptor(keytab, other, SKEW, GSSReplayCache::getProcessWide()).step(other_token);
    EXPECT_ERROR(GSSKerberosAcceptor(keytab, other, SKEW, GSSReplayCache::getProcessWide()).step(other_token), "Request is a replay");

    context.processToken(GSSKerberosInitiator(kdc_client.getServiceTicket(ticket_granting_ticket, http).ticket, GSSFlag::MUTUAL).step(""), log);
    EXPECT_FALSE(context.isFailed());
    EXPECT_EQ(context.getUserName(), "alice");
}
