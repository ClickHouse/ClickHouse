#include <Common/Kerberos/Config.h>
#include <Common/Kerberos/Types.h>
#include <Common/Kerberos/fuzzers/KerberosFuzzerHelpers.h>

#include <cstdlib>

/// Parses `krb5.conf` text and calls the typed getters on the result. Inputs that mention `include` are skipped,
/// because the parser would read the file system. An input that starts with a zero byte is instead given to
/// the parsers of single values: durations, booleans and principal names.

using namespace DB;
using namespace DB::Kerberos;

namespace
{

void parseValues(std::string_view text)
{
    Fuzzing::runCatchingExpected([&] { parseDuration(text); });
    Fuzzing::runCatchingExpected([&] { parseBoolean(text); });
    Fuzzing::runCatchingExpected([&]
    {
        PrincipalName name = PrincipalName::parse(text, "DEFAULT.REALM");
        /// Printing and parsing must give the same name.
        PrincipalName again = PrincipalName::parse(name.toString(), "OTHER.REALM");
        if (!(again == name))
            abort();
        name.toStringWithoutRealm();
        name.isTicketGrantingService();
    });
    Fuzzing::runCatchingExpected([&] { encryptionTypeFromName(text); });
}

void callGetters(const Config & config)
{
    std::optional<String> default_realm;
    Fuzzing::runCatchingExpected([&] { default_realm = config.getDefaultRealm(); });
    VectorWithMemoryTracking<String> realms{"EXAMPLE.COM", "TEST.REALM", ""};
    if (default_realm)
        realms.push_back(*default_realm);

    for (const auto & realm : realms)
    {
        Fuzzing::runCatchingExpected([&] { config.getKDCs(realm); });
        Fuzzing::runCatchingExpected([&] { config.getTicketLifetime(realm); });
        Fuzzing::runCatchingExpected([&] { config.getRenewLifetime(realm); });
        Fuzzing::runCatchingExpected([&] { config.getValues({"realms", realm, "kdc"}); });
        Fuzzing::runCatchingExpected([&] { config.getEncryptedTimestampDisabledBy(realm); });
        Fuzzing::runCatchingExpected([&] { config.checkInitialCredentialPolicy(realm); });
    }
    for (std::string_view host : {"host.example.com", "HOST.Example.COM.", "a.b.c.d.e", "127.0.0.1", "::1", "nodots", "", "."})
    {
        Fuzzing::runCatchingExpected([&] { config.getRealmForHost(host); });
        Fuzzing::runCatchingExpected([&] { config.getFallbackRealmForHost(host); });
    }
    Fuzzing::runCatchingExpected([&] { config.shouldLookupKDCInDNS(); });
    Fuzzing::runCatchingExpected([&] { config.getClockSkew(); });
    Fuzzing::runCatchingExpected([&] { config.getPermittedEncryptionTypes(); });
    Fuzzing::runCatchingExpected([&] { config.getDefaultTicketEncryptionTypes(); });
    Fuzzing::runCatchingExpected([&] { config.getDefaultTGSEncryptionTypes(); });
    Fuzzing::runCatchingExpected([&] { config.getDefaultCredentialCacheName(); });
    Fuzzing::runCatchingExpected([&] { config.getDefaultKeytabName(); });
    Fuzzing::runCatchingExpected([&] { config.getIgnoreAcceptorHostname(); });
    Fuzzing::runCatchingExpected([&] { config.getString({"libdefaults", "default_realm"}); });
    Fuzzing::runCatchingExpected([&] { config.getBoolean({"libdefaults", "dns_lookup_kdc"}, false); });
    Fuzzing::runCatchingExpected([&] { config.getDuration({"libdefaults", "ticket_lifetime"}, 0); });
    Fuzzing::runCatchingExpected([&] { config.getValues({"a", "b", "c", "d"}); });
}

}

extern "C" int LLVMFuzzerTestOneInput(const uint8_t * data, size_t size)
{
    std::string_view text(reinterpret_cast<const char *>(data), size);
    if (!text.empty() && text[0] == '\0')
    {
        parseValues(text.substr(1));
        return 0;
    }
    if (text.find("include") != std::string_view::npos)
        return 0;

    std::shared_ptr<const Config> config;
    Fuzzing::runCatchingExpected([&] { config = Config::parse(text); });
    if (config)
        callGetters(*config);
    return 0;
}
