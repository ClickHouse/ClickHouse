#include <Common/Kerberos/Keytab.h>
#include <Common/Kerberos/fuzzers/KerberosFuzzerHelpers.h>

#include <algorithm>
#include <cstdlib>

/// Parses a keytab file and runs every lookup on the result.

using namespace DB;
using namespace DB::Kerberos;

extern "C" int LLVMFuzzerTestOneInput(const uint8_t * data, size_t size)
{
    std::string_view bytes(reinterpret_cast<const char *>(data), size);
    std::optional<Keytab> keytab;
    Fuzzing::runCatchingExpected([&] { keytab = Keytab::parse(bytes); });
    if (!keytab)
        return 0;

    keytab->hasAnySupportedKey();
    keytab->findAllKeys();
    const auto principals = keytab->getPrincipals();
    for (size_t i = 0; i < std::min<size_t>(principals.size(), 16); ++i)
    {
        const PrincipalName & principal = principals[i];
        principal.toString();
        keytab->hasSupportedKey(principal);
        keytab->getEncryptionTypes(principal);
        for (const KeytabEntry * entry : keytab->findKeys(principal))
        {
            if (!isSupportedEncryptionType(entry->key.type) || !(entry->principal == principal))
                abort();
        }
    }
    for (size_t i = 0; i < std::min<size_t>(keytab->getEntries().size(), 16); ++i)
    {
        const KeytabEntry & entry = keytab->getEntries()[i];
        for (const KeytabEntry * found : keytab->findKeys(entry.principal, entry.key.type, entry.kvno))
        {
            /// Type 0 means any type.
            if (entry.key.type != 0 && found->key.type != entry.key.type)
                abort();
        }
        keytab->findAllKeys(entry.key.type, entry.kvno);
    }
    return 0;
}
