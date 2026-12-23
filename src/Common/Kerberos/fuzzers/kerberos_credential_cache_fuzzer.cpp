#include <Common/Kerberos/CredentialCache.h>
#include <Common/Kerberos/fuzzers/KerberosFuzzerHelpers.h>

#include <algorithm>
#include <cstdlib>

/// Parses a credential cache file. On success, the serialized contents must parse again to the same contents,
/// and the lookups and updates of the contents must work.

using namespace DB;
using namespace DB::Kerberos;

extern "C" int LLVMFuzzerTestOneInput(const uint8_t * data, size_t size)
{
    std::string_view bytes(reinterpret_cast<const char *>(data), size);
    std::optional<CredentialCacheContents> contents;
    Fuzzing::runCatchingExpected([&] { contents = parseCredentialCache(bytes); });
    if (!contents)
        return 0;

    /// Exceptions from here on are findings: what was read must be written and read back.
    const String serialized = serializeCredentialCache(*contents);
    const CredentialCacheContents reparsed = parseCredentialCache(serialized);
    if (reparsed.credentials.size() != contents->credentials.size() || !(reparsed.default_principal == contents->default_principal))
        abort();
    if (serializeCredentialCache(reparsed) != serialized)
        abort();

    contents->findTicketGrantingTicket();
    for (size_t i = 0; i < std::min<size_t>(contents->credentials.size(), 16); ++i)
    {
        const Credential & credential = contents->credentials[i];
        const Credential * found = contents->findCredential(credential.server, &credential.client);
        if (found && (found->is_user_to_user || !(found->server == credential.server)))
            abort();
        contents->findCredential(credential.server);
        if (credential.server.components.size() == 2)
            contents->findTicketGrantingTicket(credential.server.components[1]);
    }

    CredentialCacheContents updated = *contents;
    for (size_t i = 0; i < std::min<size_t>(contents->credentials.size(), 16); ++i)
    {
        updated.addOrReplace(contents->credentials[i]);
        updated.addOrReplaceIfNotOlder(contents->credentials[i]);
    }
    updated.removeExpired(Fuzzing::NOW);
    return 0;
}
