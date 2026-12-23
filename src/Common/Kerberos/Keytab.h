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

/// The content of a keytab file in the MIT format, version `0x0502`. Read only.
/// Entries with unsupported encryption types stay in the list, but the lookups return only supported ones.
class Keytab
{
public:
    Keytab() = default;
    Keytab(const Keytab &) = default;
    Keytab(Keytab &&) noexcept = default;
    Keytab & operator=(const Keytab &) = default;
    Keytab & operator=(Keytab &&) noexcept = default;

    /// Wipes the keys.
    ~Keytab();

    /// Accepts a path or `FILE:path` (also `WRFILE:path`). Other types are refused.
    /// Refuses names with a NUL byte and files that are not regular, and reads under a shared lock.
    /// Neither the owner nor the mode is checked, as in MIT.
    static Keytab loadFromFile(const String & name);

    /// Throws on a malformed or truncated file, on the obsolete version `0x0501` and on any other version.
    static Keytab parse(std::string_view bytes);

    const VectorWithMemoryTracking<KeytabEntry> & getEntries() const { return entries; }

    /// The distinct principals of all entries, in the order of the first appearance.
    VectorWithMemoryTracking<PrincipalName> getPrincipals() const;

    /// The supported keys of the principal, the highest key version first.
    /// `enctype` 0 means any type. `kvno` 0 means any version; otherwise the exact matches are returned,
    /// if there are none, the keys whose 8-bit key version equals the low 8 bits of `kvno`, as MIT does,
    /// and if there are none either, the entries with key version 0, which match every `kvno`.
    /// The pointers are valid while the keytab lives and is not changed.
    VectorWithMemoryTracking<const KeytabEntry *> findKeys(const PrincipalName & principal, Int32 enctype = 0, UInt32 kvno = 0) const;

    /// Every supported key of the keytab that matches `kvno` in one of the ways of `findKeys`: exact matches first,
    /// then truncated ones, then version 0, each the highest key version first. For acceptors that accept any principal.
    VectorWithMemoryTracking<const KeytabEntry *> findAllKeys(Int32 enctype = 0, UInt32 kvno = 0) const;

    /// The encryption types of all entries of the principal, including the unsupported ones, for error messages.
    VectorWithMemoryTracking<Int32> getEncryptionTypes(const PrincipalName & principal) const;

    bool hasSupportedKey(const PrincipalName & principal) const;
    bool hasAnySupportedKey() const;

private:
    VectorWithMemoryTracking<KeytabEntry> entries;
};

class Config;

/// `KRB5_KTNAME` from the environment, then `default_keytab_name` of `config`, then `FILE:/etc/krb5.keytab`.
/// `default_keytab_name` is read (and its tokens expanded) only if `KRB5_KTNAME` is not set.
String resolveDefaultKeytabName(const Config & config);

}
