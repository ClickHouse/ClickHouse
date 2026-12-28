#pragma once

#include <Common/Kerberos/Types.h>

#include <string_view>

namespace DB::Kerberos
{

struct KeytabEntry
{
    PrincipalName principal;
    UInt32 timestamp = 0;
    UInt32 kvno = 0;
    EncryptionKey key;
};

/// The content of a keytab file in the MIT krb5 format, version `0x0502`. Read only.
/// Entries with unsupported encryption types stay in the list, but the lookups skip them.
class Keytab
{
public:
    Keytab() = default;
    Keytab(const Keytab &) = default;
    Keytab(Keytab &&) noexcept = default;
    Keytab & operator=(const Keytab &) = default;
    Keytab & operator=(Keytab &&) noexcept = default;

    ~Keytab();

    /// Accepts a path or `FILE:path` (also `WRFILE:path`). Reads under a shared lock.
    /// Neither the owner nor the mode is checked, as in MIT krb5.
    static Keytab loadFromFile(const String & name);

    /// Throws on a malformed file and on any version but `0x0502`.
    static Keytab parse(std::string_view bytes);

    [[nodiscard]] const VectorWithMemoryTracking<KeytabEntry> & getEntries() const { return entries; }

    [[nodiscard]] VectorWithMemoryTracking<PrincipalName> getPrincipals() const;

    /// The supported keys of the principal, the highest key version first. 0 for `enctype` or `kvno` means any.
    /// A `kvno` matches exactly, else by its low 8 bits as in MIT krb5, else entries with key version 0.
    [[nodiscard]] VectorWithMemoryTracking<const KeytabEntry *> findKeys(const PrincipalName & principal, Int32 enctype = 0, UInt32 kvno = 0) const;

    /// The keys of all principals that match like in `findKeys`. For acceptors that accept any principal.
    [[nodiscard]] VectorWithMemoryTracking<const KeytabEntry *> findAllKeys(Int32 enctype = 0, UInt32 kvno = 0) const;

    /// Includes unsupported types, for error messages.
    [[nodiscard]] VectorWithMemoryTracking<Int32> getEncryptionTypes(const PrincipalName & principal) const;

    [[nodiscard]] bool hasSupportedKey(const PrincipalName & principal) const;
    [[nodiscard]] bool hasAnySupportedKey() const;

private:
    VectorWithMemoryTracking<KeytabEntry> entries;
};

}
