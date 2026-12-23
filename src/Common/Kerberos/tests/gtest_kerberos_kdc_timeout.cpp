#include <base/clickhouseGetEnv.h>
#include <Common/Kerberos/KDCClient.h>

#include <Access/KerberosInit.h>
#include <Common/Exception.h>
#include <Common/Kerberos/Config.h>
#include <Common/Kerberos/CredentialCache.h>
#include <Common/Kerberos/Crypto.h>
#include <Common/Kerberos/Keytab.h>
#include <Common/Kerberos/tests/KerberosFakeKDC.h>
#include <Common/Stopwatch.h>
#include <base/scope_guard.h>

#include <gtest/gtest.h>
#include <Common/tests/gtest_unset_environment_variable.h>

#include <chrono>
#include <filesystem>
#include <fstream>
#include <future>
#include <optional>

#include <stdlib.h>

/// The timeouts of the KDC exchange: `request_timeout` of `krb5.conf`, and that a login waiting for a silent KDC
/// does not delay the logins of other principals.

using namespace DB;
using namespace DB::Kerberos;
using namespace DB::Kerberos::FakeKDC;

namespace DB::ErrorCodes
{
    extern const int NETWORK_ERROR;
}

namespace
{

/// Sets an environment variable for the life of the object, and restores the previous value.
class EnvironmentVariableGuard
{
public:
    EnvironmentVariableGuard(const char * name_, const String & value) : name(name_)
    {
        if (const char * old = clickhouseGetEnv(name))
            saved = old;
        ::setenv(name, value.c_str(), 1); // NOLINT(concurrency-mt-unsafe)
    }

    ~EnvironmentVariableGuard()
    {
        if (saved)
            ::setenv(name, saved->c_str(), 1); // NOLINT(concurrency-mt-unsafe)
        else
            unsetEnvironmentVariable(name);
    }

private:
    const char * name;
    std::optional<String> saved;
};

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
    /// The exchange timeout of one KDC is 10 seconds; `request_timeout = 1s` makes MIT give up after one second.
    SilentKDC kdc;
    const PrincipalName alice = PrincipalName::parse("alice@TEST.LOCAL");
    const Keytab keytab = Keytab::parse(makeKeytab({{alice, {generateRandomKey(AES256), 1}}}));
    const auto config = Config::parse(makeConfig({{"TEST.LOCAL", {kdc.server.getPort()}}}, " request_timeout = 1s\n"));

    Stopwatch watch;
    try
    {
        KDCClient(config).getInitialCredential(keytab, alice);
        ADD_FAILURE() << "No exception";
    }
    catch (const Exception & e)
    {
        EXPECT_EQ(e.code(), ErrorCodes::NETWORK_ERROR) << e.message();
        EXPECT_NE(e.message().find("timeout"), String::npos) << e.message();
    }
    const double elapsed = watch.elapsedSeconds();
    EXPECT_GE(elapsed, 0.9);
    EXPECT_LT(elapsed, 3.0);
}

TEST(KerberosKDCTimeout, LoginWaitingForASilentKDCDoesNotDelayOtherPrincipals)
{
    /// The KDC of `SLOW.REALM` never answers, that of `FAST.REALM` answers at once. While the login of the first principal
    /// waits for its KDC, the login of the second one must not wait for it.
    SilentKDC slow_kdc;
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
    std::ofstream(directory / "krb5.conf")
        << makeConfig({{"FAST.REALM", {fast_kdc.getPort()}}, {"SLOW.REALM", {slow_kdc.server.getPort()}}}, " request_timeout = 4s\n");
    std::ofstream(directory / "fast.keytab", std::ios::binary) << makeKeytab({{fast, {fast_key, 1}}});
    std::ofstream(directory / "slow.keytab", std::ios::binary) << makeKeytab({{slow, {generateRandomKey(AES256), 1}}});
    EnvironmentVariableGuard krb5_config("KRB5_CONFIG", (directory / "krb5.conf").string());

    const String slow_keytab = (directory / "slow.keytab").string();
    const String slow_name = slow.toString();
    auto slow_login = std::async(std::launch::async, [slow_keytab, slow_name]
    {
        kerberosInit(slow_keytab, slow_name, getKeytabLoginCacheName(slow_name), /* force= */ true);
    });
    ASSERT_EQ(slow_kdc.received.get_future().wait_for(std::chrono::seconds(10)), std::future_status::ready);

    Stopwatch watch;
    kerberosInit((directory / "fast.keytab").string(), fast.toString(), getKeytabLoginCacheName(fast.toString()), /* force= */ true);
    EXPECT_LT(watch.elapsedSeconds(), 2.0);
    const auto contents = loadCredentialCache(getKeytabLoginCacheName(fast.toString()));
    ASSERT_TRUE(contents);
    EXPECT_EQ(contents->default_principal, fast);

    EXPECT_THROW(slow_login.get(), Exception);
}

TEST(KerberosKDCTimeout, RequestTimeoutLeavesTimeForTheNextKDC)
{
    /// The first KDC of the realm never answers. MIT tries the second one after a second and gets the reply there, well
    /// within `request_timeout`; the first attempt must not use the whole budget.
    SilentKDC silent_kdc;
    FakeRealm realm("TEST.LOCAL");
    const PrincipalName alice = PrincipalName::parse("alice@TEST.LOCAL");
    const EncryptionKey alice_key = generateRandomKey(AES256);
    realm.addClientKey(alice, alice_key);
    FakeKDCServer kdc([&](std::string_view request) { return realm.handle(request); });
    const Keytab keytab = Keytab::parse(makeKeytab({{alice, {alice_key, 1}}}));
    const auto config = Config::parse(
        makeConfig({{"TEST.LOCAL", {silent_kdc.server.getPort(), kdc.getPort()}}}, " request_timeout = 3s\n"));

    /// Two requests (the first one is answered with `PREAUTH_REQUIRED`), each within its own `request_timeout`.
    Stopwatch watch;
    const Credential credential = KDCClient(config).getInitialCredential(keytab, alice);
    EXPECT_EQ(credential.client, alice);
    EXPECT_LT(watch.elapsedSeconds(), 6.0);
    EXPECT_EQ(silent_kdc.received.get_future().wait_for(std::chrono::seconds(0)), std::future_status::ready);
}
