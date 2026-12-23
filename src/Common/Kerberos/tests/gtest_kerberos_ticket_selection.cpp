#include <Common/Kerberos/KDCClient.h>

#include <Common/Exception.h>
#include <Common/Kerberos/Config.h>
#include <Common/Kerberos/CredentialCache.h>
#include <Common/Kerberos/Crypto.h>
#include <Common/Kerberos/FileLock.h>
#include <Common/Kerberos/Keytab.h>
#include <Common/Kerberos/Messages.h>
#include <Common/Kerberos/tests/KerberosFakeKDC.h>
#include <Common/Kerberos/tests/KerberosTestConfig.h>

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <filesystem>
#include <fstream>
#include <functional>
#include <future>
#include <iterator>
#include <optional>
#include <thread>

#include <unistd.h>

/// How cached service tickets are selected and new ones stored, compared with MIT `krb5_get_credentials`
/// (`check_cache`, `k5_get_cached_cred`, `krb5_cc_retrieve_cred`), on synthetic caches and fake KDCs.

using namespace DB;
using namespace DB::Kerberos;
using namespace DB::Kerberos::FakeKDC;

namespace DB::ErrorCodes
{
    extern const int KERBEROS_ERROR;
}

namespace
{

/// The only place that builds a `Config` in this file, through the shared `makeKerberosConfig`.
/// Each realm with the port of its KDC. With `restrict_permitted`, only the AES SHA-1 types are permitted.
/// `extra` is more settings of the section.
std::shared_ptr<const Config> makeTestConfig(
    const VectorWithMemoryTracking<std::pair<String, UInt16>> & realms, bool restrict_permitted, const String & extra = "")
{
    String xml = "<default_realm>" + realms.front().first + "</default_realm>" + extra;
    if (restrict_permitted)
        xml += "<permitted_encryption_types>aes256-cts-hmac-sha1-96 aes128-cts-hmac-sha1-96</permitted_encryption_types>";
    xml += "<realms>";
    for (const auto & [name, port] : realms)
        xml += "<realm><name>" + name + "</name><kdc>127.0.0.1:" + std::to_string(port) + "</kdc></realm>";
    xml += "</realms>";
    return makeKerberosConfig(xml);
}

String readFile(const std::filesystem::path & path)
{
    std::ifstream in(path, std::ios::binary);
    return String(std::istreambuf_iterator<char>(in), std::istreambuf_iterator<char>());
}

/// The clock of `currentTime` for the life of the object, which starts at the time of the system and moves only when the
/// test moves it. It is read from any thread. `armFirstRead` gives a future that is ready at the next read.
class ScopedFakeClock
{
public:
    ScopedFakeClock()
        : state(std::make_shared<State>())
    {
        state->seconds = currentTime().seconds;
        setTimeSourceForTests([state_ = state]
        {
            if (state_->armed.exchange(false))
                state_->first_read.set_value();
            return Time{state_->seconds.load(), 0};
        });
    }

    ~ScopedFakeClock() { setTimeSourceForTests({}); }

    ScopedFakeClock(const ScopedFakeClock &) = delete;
    ScopedFakeClock & operator=(const ScopedFakeClock &) = delete;

    Int64 now() const { return state->seconds.load(); }
    void advance(Int64 seconds) { state->seconds += seconds; }

    std::future<void> armFirstRead()
    {
        std::future<void> result = state->first_read.get_future();
        state->armed = true;
        return result;
    }

private:
    struct State
    {
        std::atomic<Int64> seconds = 0;
        std::atomic<bool> armed = false;
        std::promise<void> first_read;
    };
    std::shared_ptr<State> state;
};

PrincipalName makeService(std::string_view realm)
{
    PrincipalName name = PrincipalName::parse("svc/host@X");
    name.realm = String(realm);
    name.type = NameType::SRV_HST;
    return name;
}

/// The raw cache fields of `Credential::cache_addresses_and_authorization_data`: no addresses, one element of
/// authorization data (`AD-IF-RELEVANT`, type 1) with four bytes.
String oneAuthorizationDataElement()
{
    return String("\0\0\0\0" "\0\0\0\1" "\0\1" "\0\0\0\4" "data", 18);
}

/// Two realms `R0` (of `alice`) and `R1`, each with a fake KDC; `R0` trusts `R1` and refers `svc/host` to it.
/// The cache holds the ticket granting ticket of `alice`.
class KerberosTicketSelectionTest : public ::testing::Test
{
protected:
    void SetUp() override
    {
        alice = PrincipalName::parse("alice@R0");
        EncryptionKey key = generateRandomKey(AES256);
        home.addClientKey(alice, key);
        keytab = Keytab::parse(makeKeytab({{alice, {key, 1}}}));
        EncryptionKey cross_realm_key = generateRandomKey(AES256);
        home.addServiceKey(PrincipalName::ticketGrantingService("R1", "R0"), cross_realm_key);
        foreign.addServiceKey(PrincipalName::ticketGrantingService("R1", "R0"), cross_realm_key);
        home.addReferral("svc/host", "R1");
        home_server = std::make_unique<FakeKDCServer>([this](std::string_view request)
        {
            if (before_home_reply)
                before_home_reply();
            return home.handle(request);
        });
        foreign_server = std::make_unique<FakeKDCServer>([this](std::string_view request) { return foreign.handle(request); });
        directory = std::filesystem::temp_directory_path() / ("kerberos_ticket_selection_test_" + std::to_string(getpid()) + "_"
            + ::testing::UnitTest::GetInstance()->current_test_info()->name());
        std::filesystem::create_directories(directory);
        cache_path = directory / "ccache";
        cache_name = "FILE:" + cache_path.string();
        configure(false);
    }

    void TearDown() override { std::filesystem::remove_all(directory); }

    /// A new configuration and a cache with only a new ticket granting ticket.
    void configure(bool restrict_permitted, const String & extra = "")
    {
        config = makeTestConfig({{"R0", home_server->getPort()}, {"R1", foreign_server->getPort()}}, restrict_permitted, extra);
        CredentialCacheContents contents;
        contents.default_principal = alice;
        contents.credentials.push_back(client().getInitialCredential(keytab, alice));
        storeCredentialCache(cache_name, contents);
        home.requests.clear();
        foreign.requests.clear();
    }

    KDCClient client() const { return KDCClient(config); }

    /// A synthetic service ticket of `alice` for `server`, issued at `now + issued_offset`; only its encryption type is real.
    Credential makeCachedTicket(const PrincipalName & server, Int64 issued_offset, Int32 session_key_type = AES256) const
    {
        Int64 now = currentTime().seconds;
        Credential credential;
        credential.client = alice;
        credential.server = server;
        credential.session_key = generateRandomKey(session_key_type);
        credential.auth_time = now - 3600;
        credential.start_time = now + issued_offset;
        credential.end_time = now + 3600;
        Ticket ticket;
        ticket.server = server;
        if (ticket.server.realm.empty())
            ticket.server.realm = "R1";
        ticket.encrypted_part.encryption_type = AES256;
        ticket.encrypted_part.key_version = 1;
        ticket.encrypted_part.cipher = randomBytes(64);
        credential.ticket = encodeTicket(ticket);
        return credential;
    }

    void appendToCache(const VectorWithMemoryTracking<Credential> & credentials) const
    {
        CredentialCacheContents contents = *loadCredentialCache(cache_name);
        for (const auto & credential : credentials)
            contents.credentials.push_back(credential);
        storeCredentialCache(cache_name, contents);
    }

    /// Called by the KDC of `R0` before it handles a request; set only while no request runs.
    std::function<void()> before_home_reply;
    FakeRealm home{"R0"};
    FakeRealm foreign{"R1"};
    std::unique_ptr<FakeKDCServer> home_server;
    std::unique_ptr<FakeKDCServer> foreign_server;
    PrincipalName alice;
    Keytab keytab;
    std::shared_ptr<const Config> config;
    std::filesystem::path directory;
    std::filesystem::path cache_path;
    String cache_name;
};

}

/// MIT `check_cache` looks up the requested name `svc/host@` first, and `krb5_cc_retrieve_cred` tries
/// `svc/host@R0` only if nothing matched it, whatever was issued later.
TEST_F(KerberosTicketSelectionTest, ReferralAliasIsSelectedBeforeTheTicketOfTheHomeRealm)
{
    Credential alias = makeCachedTicket(makeService(""), -100);
    Credential home_realm_ticket = makeCachedTicket(makeService("R0"), -10);
    appendToCache({alias, home_realm_ticket});

    Credential selected = getServiceTicketUsingCache(client(), cache_name, makeService(""));
    EXPECT_EQ(selected.session_key.value, alias.session_key.value);
    EXPECT_EQ(selected.ticket, alias.ticket);
    EXPECT_TRUE(home.requests.empty());

    /// The same for the retry of a connection.
    auto retry = getServiceTicketForRetry(client(), cache_name, makeService(""), nullptr, {});
    EXPECT_EQ(retry.ticket.ticket, alias.ticket);
    EXPECT_FALSE(retry.new_tickets);
}

/// Without a usable entry of the requested name, the ticket of the realm of the client is the fallback.
TEST_F(KerberosTicketSelectionTest, TicketOfTheHomeRealmIsTheFallbackForTheReferralAlias)
{
    Credential expired_alias = makeCachedTicket(makeService(""), -100);
    expired_alias.end_time = currentTime().seconds - 10;
    Credential home_realm_ticket = makeCachedTicket(makeService("R0"), -200);
    appendToCache({expired_alias, home_realm_ticket});

    Credential selected = getServiceTicketUsingCache(client(), cache_name, makeService(""));
    EXPECT_EQ(selected.ticket, home_realm_ticket.ticket);
    EXPECT_TRUE(home.requests.empty());
}

/// MIT `construct_matching_creds` sets `KRB5_TC_MATCH_AUTHDATA` with the authorization data of the request, which we
/// never have, so a cached ticket with authorization data is not selected, and does not stop a new ticket from being stored.
TEST_F(KerberosTicketSelectionTest, TicketWithAuthorizationDataIsNotSelected)
{
    Credential with_authorization_data = makeCachedTicket(makeService("R0"), 60);
    with_authorization_data.cache_addresses_and_authorization_data = oneAuthorizationDataElement();
    appendToCache({with_authorization_data});
    home.addServiceKey(makeService("R0"), generateRandomKey(AES256));

    Credential first = getServiceTicketUsingCache(client(), cache_name, makeService("R0"));
    EXPECT_NE(first.ticket, with_authorization_data.ticket);
    EXPECT_EQ(home.requests.size(), 1);

    /// The new ticket was stored although an entry of the same name with a later start time is there.
    Credential second = getServiceTicketUsingCache(client(), cache_name, makeService("R0"));
    EXPECT_EQ(second.ticket, first.ticket);
    EXPECT_EQ(home.requests.size(), 1);

    /// Kept byte for byte.
    auto contents = loadCredentialCache(cache_name);
    size_t kept = 0;
    for (const auto & credential : contents->credentials)
    {
        if (credential.ticket == with_authorization_data.ticket)
        {
            EXPECT_EQ(credential.cache_addresses_and_authorization_data, oneAuthorizationDataElement());
            ++kept;
        }
    }
    EXPECT_EQ(kept, 1);
}

/// Of a plain ticket and a later one with authorization data, the plain one is selected.
TEST_F(KerberosTicketSelectionTest, PlainTicketIsSelectedOverOneWithAuthorizationData)
{
    Credential plain = makeCachedTicket(makeService("R0"), -100);
    Credential with_authorization_data = makeCachedTicket(makeService("R0"), -10);
    with_authorization_data.cache_addresses_and_authorization_data = oneAuthorizationDataElement();
    appendToCache({plain, with_authorization_data});

    Credential selected = getServiceTicketUsingCache(client(), cache_name, makeService("R0"));
    EXPECT_EQ(selected.ticket, plain.ticket);
    EXPECT_TRUE(home.requests.empty());

    /// Addresses alone do not matter: MIT does not match them.
    Credential with_address = makeCachedTicket(makeService("R0"), -5);
    with_address.cache_addresses_and_authorization_data = String("\0\0\0\1" "\0\2" "\0\0\0\4" "\x7f\0\0\1" "\0\0\0\0", 18);
    appendToCache({with_address});
    EXPECT_EQ(getServiceTicketUsingCache(client(), cache_name, makeService("R0")).ticket, with_address.ticket);
}

/// A new service ticket that the selection would refuse (here encrypted with a type that is not permitted) is an error,
/// and neither it nor the cross-realm ticket granting ticket of the way is stored: the cache file stays byte for byte.
TEST_F(KerberosTicketSelectionTest, RefusedNewTicketLeavesTheCacheUnchanged)
{
    foreign.addServiceKey(makeService("R1"), generateRandomKey(AES128_SHA2));
    configure(true);
    const String before = readFile(cache_path);

    for (size_t attempt = 0; attempt < 3; ++attempt)
    {
        try
        {
            getServiceTicketUsingCache(client(), cache_name, makeService(""));
            ADD_FAILURE() << "a ticket that the selection refuses was returned";
        }
        catch (const Exception & e)
        {
            EXPECT_EQ(e.code(), ErrorCodes::KERBEROS_ERROR) << e.message();
        }
        EXPECT_EQ(readFile(cache_path), before) << "attempt " << attempt;
    }

    /// The same for the retry of a connection, and for an explicit realm.
    EXPECT_THROW(getServiceTicketForRetry(client(), cache_name, makeService(""), nullptr, {}), Exception);
    EXPECT_THROW(getServiceTicketUsingCache(client(), cache_name, makeService("R1")), Exception);
    EXPECT_EQ(readFile(cache_path), before);
}

/// A new ticket that the selection accepts is stored and selected next time, with the alias of the requested name.
TEST_F(KerberosTicketSelectionTest, AcceptedNewTicketIsStoredOnce)
{
    foreign.addServiceKey(makeService("R1"), generateRandomKey(AES128));
    configure(true);

    Credential first = getServiceTicketUsingCache(client(), cache_name, makeService(""));
    EXPECT_EQ(first.server.realm, "R1");
    const String after_first = readFile(cache_path);
    Credential second = getServiceTicketUsingCache(client(), cache_name, makeService(""));
    EXPECT_EQ(second.ticket, first.ticket);
    EXPECT_EQ(readFile(cache_path), after_first);
}

/// A KDC that answers one second after the request was sent starts the ticket at that second. With a clock skew of 0
/// the new ticket is accepted, as the validation of the reply accepts it, by the normal acquisition and by the retry.
TEST_F(KerberosTicketSelectionTest, TicketStartedWhenTheKDCAnswersIsAccepted)
{
    home.addServiceKey(makeService("R0"), generateRandomKey(AES256));
    configure(false, "<clock_skew_seconds>0</clock_skew_seconds>");
    ScopedFakeClock clock;
    before_home_reply = [&clock] { clock.advance(1); };
    const Int64 start = clock.now();

    const Credential first = getServiceTicketUsingCache(client(), cache_name, makeService("R0"));
    EXPECT_EQ(first.start_time, start + 1);
    EXPECT_EQ(home.requests.size(), 1);

    auto retry = getServiceTicketForRetry(client(), cache_name, makeService("R0"), nullptr, {first.ticket});
    EXPECT_TRUE(retry.new_tickets);
    EXPECT_EQ(retry.ticket.start_time, start + 2);
    before_home_reply = {};
}

/// A new ticket that ends while its store waits for the lock of the cache is not appended: the store fails, and the
/// cache file stays byte for byte. The lock is held by this thread until the store has checked the ticket once.
TEST_F(KerberosTicketSelectionTest, TicketThatEndsWhileTheStoreWaitsForTheLockIsNotStored)
{
    home.addServiceKey(makeService("R0"), generateRandomKey(AES256));
    ScopedFakeClock clock;
    home.max_lifetime = 2;
    auto retry = getServiceTicketForRetry(client(), cache_name, makeService("R0"), nullptr, {});
    ASSERT_TRUE(retry.new_tickets);
    EXPECT_EQ(retry.ticket.end_time, clock.now() + 2);
    const String before = readFile(cache_path);

    std::optional<String> error;
    {
        std::optional<InProcessFileLock> lock(std::in_place, resolveSymbolicLinks(cache_path.string()));
        std::future<void> first_read = clock.armFirstRead();
        std::thread store([&]
        {
            try
            {
                storeServiceTicket(*config, cache_name, makeService("R0"), *retry.new_tickets);
            }
            catch (const Exception & e)
            {
                error = e.message();
            }
        });
        /// The store read the clock for its first check and now waits for the lock.
        EXPECT_EQ(first_read.wait_for(std::chrono::seconds(10)), std::future_status::ready);
        clock.advance(3);
        lock.reset();
        store.join();
    }
    ASSERT_TRUE(error) << "the ticket that ended was stored";
    EXPECT_NE(error->find("it has ended"), String::npos) << *error;
    EXPECT_EQ(readFile(cache_path), before);
}
