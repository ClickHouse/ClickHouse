#include <Common/Kerberos/KDCClient.h>

#include <Access/KerberosInit.h>
#include <Common/Exception.h>
#include <Common/Kerberos/Config.h>
#include <Common/Kerberos/CredentialCache.h>
#include <Common/Kerberos/Crypto.h>
#include <Common/Kerberos/KDCTransport.h>
#include <Common/Kerberos/Keytab.h>
#include <Common/Kerberos/tests/KerberosFakeKDC.h>
#include <Common/Kerberos/tests/KerberosTestConfig.h>
#include <Common/Stopwatch.h>
#include <base/scope_guard.h>

#include <gtest/gtest.h>

#include <chrono>
#include <filesystem>
#include <fstream>
#include <future>

#include <stdlib.h>

/// The timeouts of the KDC exchange (`request_timeout_seconds`, `KDCTransportSettings::request_timeout`).

using namespace DB;
using namespace DB::Kerberos;
using namespace DB::Kerberos::FakeKDC;

namespace DB::ErrorCodes
{
    extern const int NETWORK_ERROR;
}

namespace
{

std::filesystem::path makeTemporaryDirectory()
{
    String pattern = (std::filesystem::temp_directory_path() / "kerberos_kdc_timeout_XXXXXX").string();
    if (!::mkdtemp(pattern.data()))
        throw std::runtime_error("mkdtemp failed");
    return pattern;
}

/// A KDC that reads the request and never answers. `received` is set at the first request.
struct SilentKDC
{
    std::promise<void> received;
    std::atomic<bool> signalled{false};
    FakeKDCServer server{[this](std::string_view)
    {
        if (!signalled.exchange(true))
            received.set_value();
        return Response{{}, /* hold= */ true};
    }};
};

}

TEST(KerberosKDCTimeout, RequestTimeoutBoundsTheExchangeWithASilentKDC)
{
    SilentKDC kdc;
    const PrincipalName alice = PrincipalName::parse("alice@TEST.LOCAL");
    const Keytab keytab = Keytab::parse(makeKeytab({{alice, {generateRandomKey(AES256), 1}}}));
    const auto config = makeKerberosConfig(makeConfig({{"TEST.LOCAL", {kdc.server.getPort()}}}));
    KDCTransportSettings settings;
    settings.connect_timeout = Poco::Timespan(3600, 0);
    settings.exchange_timeout = Poco::Timespan(3600, 0);
    settings.request_timeout = std::chrono::milliseconds(100);

    /// Only the request timeout can end the exchange well before the deadline of `KDC_OPERATION_TIMEOUT_SECONDS`.
    Stopwatch watch;
    try
    {
        KDCClient(config, std::make_shared<KDCTCPTransport>(config, settings)).getInitialCredential(keytab, alice);
        ADD_FAILURE() << "No exception";
    }
    catch (const Exception & e)
    {
        EXPECT_EQ(e.code(), ErrorCodes::NETWORK_ERROR) << e.message();
        EXPECT_NE(e.message().find("timeout"), String::npos) << e.message();
    }
    EXPECT_LT(watch.elapsedSeconds(), KDC_OPERATION_TIMEOUT_SECONDS / 2);
}

TEST(KerberosKDCTimeout, LoginWaitingForASilentKDCDoesNotDelayOtherPrincipals)
{
    auto slow_kdc = std::make_unique<SilentKDC>();
    FakeRealm fast_realm("FAST.REALM");
    const PrincipalName fast = PrincipalName::parse("kdc-timeout-fast@FAST.REALM");
    const PrincipalName slow = PrincipalName::parse("kdc-timeout-slow@SLOW.REALM");
    const EncryptionKey fast_key = generateRandomKey(AES256);
    fast_realm.addClientKey(fast, fast_key);
    FakeKDCServer fast_kdc([&](std::string_view request) { return fast_realm.handle(request); });

    const std::filesystem::path directory = makeTemporaryDirectory();
    SCOPE_EXIT({
        std::error_code error;
        std::filesystem::remove_all(directory, error);
    });
    const ScopedCurrentKerberosConfig current_config(makeConfig({{"FAST.REALM", {fast_kdc.getPort()}}, {"SLOW.REALM", {slow_kdc->server.getPort()}}}));
    std::ofstream(directory / "fast.keytab", std::ios::binary) << makeKeytab({{fast, {fast_key, 1}}});
    std::ofstream(directory / "slow.keytab", std::ios::binary) << makeKeytab({{slow, {generateRandomKey(AES256), 1}}});

    const String slow_keytab = (directory / "slow.keytab").string();
    const String slow_name = slow.toString();
    auto slow_login = std::async(std::launch::async, [slow_keytab, slow_name]
    {
        kerberosInit(slow_keytab, slow_name, getKeytabLoginCacheName(slow_name), /* force= */ true);
    });
    ASSERT_EQ(slow_kdc->received.get_future().wait_for(std::chrono::seconds(10)), std::future_status::ready);

    /// The silent KDC holds the slow login until it is destroyed below, so the fast login ends while the slow one waits.
    kerberosInit((directory / "fast.keytab").string(), fast.toString(), getKeytabLoginCacheName(fast.toString()), /* force= */ true);
    EXPECT_EQ(slow_login.wait_for(std::chrono::seconds(0)), std::future_status::timeout);
    const auto contents = loadCredentialCache(getKeytabLoginCacheName(fast.toString()));
    ASSERT_TRUE(contents);
    EXPECT_EQ(contents->default_principal, fast);

    slow_kdc.reset();
    EXPECT_THROW(slow_login.get(), Exception);
}

TEST(KerberosKDCTimeout, RequestTimeoutLeavesTimeForTheNextKDC)
{
    SilentKDC silent_kdc;
    FakeRealm realm("TEST.LOCAL");
    const PrincipalName alice = PrincipalName::parse("alice@TEST.LOCAL");
    const EncryptionKey alice_key = generateRandomKey(AES256);
    realm.addClientKey(alice, alice_key);
    FakeKDCServer kdc([&](std::string_view request) { return realm.handle(request); });
    const Keytab keytab = Keytab::parse(makeKeytab({{alice, {alice_key, 1}}}));
    const auto config = makeKerberosConfig(makeConfig({{"TEST.LOCAL", {silent_kdc.server.getPort(), kdc.getPort()}}}));
    KDCTransportSettings settings;
    settings.exchange_timeout = Poco::Timespan(3600, 0);
    settings.request_timeout = std::chrono::milliseconds(200);
    settings.minimum_attempt_time = std::chrono::milliseconds(0);

    const Credential credential = KDCClient(config, std::make_shared<KDCTCPTransport>(config, settings)).getInitialCredential(keytab, alice);
    EXPECT_EQ(credential.client, alice);
    EXPECT_EQ(silent_kdc.received.get_future().wait_for(std::chrono::seconds(0)), std::future_status::ready);
}
