#include <Common/Kerberos/Keytab.h>

#include <Common/ErrnoException.h>
#include <Common/Exception.h>
#include <Common/Kerberos/Config.h>
#include <Common/Kerberos/FileLock.h>
#include <Common/UnorderedSetWithMemoryTracking.h>

#include <IO/ReadBufferFromFile.h>

#include <base/clickhouseGetEnv.h>
#include <base/unaligned.h>

#include <algorithm>
#include <climits>
#include <optional>

#include <fcntl.h>
#include <openssl/crypto.h>
#include <sys/stat.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int CANNOT_FSTAT;
    extern const int INCORRECT_DATA;
    extern const int KERBEROS_ERROR;
    extern const int TOO_LARGE_SIZE_COMPRESSED;
    extern const int UNKNOWN_FORMAT_VERSION;
}

}

namespace DB::Kerberos
{

namespace
{

/// Keytabs are small, the limit only protects against a wrong file.
constexpr size_t MAX_KEYTAB_SIZE = 16 * 1024 * 1024;

/// Real principals have a few components; the bound keeps a small file from expanding into many strings.
constexpr UInt16 MAX_PRINCIPAL_COMPONENTS = 256;

/// Bounds checked reader of big-endian integers and byte strings.
class Reader
{
public:
    explicit Reader(std::string_view data_) : data(data_) {}

    size_t remaining() const { return data.size() - position; }

    UInt16 readUInt16()
    {
        require(2);
        UInt16 value = unalignedLoadBigEndian<UInt16>(data.data() + position);
        position += 2;
        return value;
    }

    UInt32 readUInt32()
    {
        require(4);
        UInt32 value = unalignedLoadBigEndian<UInt32>(data.data() + position);
        position += 4;
        return value;
    }

    UInt8 readUInt8()
    {
        require(1);
        return static_cast<UInt8>(data[position++]);
    }

    /// Reads the bytes after checking them against what remains, so nothing is allocated for a lying length.
    String readString(size_t size)
    {
        require(size);
        String result(data.substr(position, size));
        position += size;
        return result;
    }

private:
    void require(size_t size) const
    {
        if (size > remaining())
            throw Exception(ErrorCodes::INCORRECT_DATA, "Malformed keytab: unexpected end of data");
    }

    std::string_view data;
    size_t position = 0;
};

/// Waits for a shared lock until the deadline, as MIT `krb5_ktfileint_openr` does (without a deadline): its keytab
/// writers change the file in place under an exclusive lock. A writer that keeps the lock gives an exception instead of
/// blocking every HTTP `Negotiate` thread.
void lockForReading(int fd, const String & path, FileLockDeadline deadline)
{
    lockWholeFile(fd, F_RDLCK, path, "keytab file", deadline);
}

String readFileWithLimit(const String & path)
{
    /// The C library would stop at a NUL byte and open another file.
    if (path.find('\0') != String::npos)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Keytab file name contains a NUL byte");

    /// Without open file description locks, another thread that closes the same file would release our POSIX lock.
    /// Two names of one file (links) are not serialised; then only an in-place writer could change the bytes we read.
    const FileLockDeadline deadline = getFileLockDeadline();
    std::optional<InProcessFileLock> process_lock;
    if (!hasOpenFileDescriptionLocks())
        process_lock.emplace(path, deadline);

    /// Without `O_NONBLOCK` the open of a FIFO would wait for a writer; the file type is checked right after.
    /// Symbolic links are followed, as in MIT: keytabs are often mounted as links, for example Kubernetes secrets.
    /// There is no owner or mode check, as in MIT: the keytab is configured by the administrator.
    ReadBufferFromFile in(path, 4096, O_RDONLY | O_NONBLOCK | O_CLOEXEC);

    struct stat file_stat;
    if (::fstat(in.getFD(), &file_stat) != 0)
        ErrnoException::throwFromPath(ErrorCodes::CANNOT_FSTAT, path, "Cannot stat keytab file {}", path);
    if (!S_ISREG(file_stat.st_mode))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Keytab {} is not a regular file", path);
    lockForReading(in.getFD(), path, deadline);

    /// The size is taken after the lock, because a writer can change the file before it.
    if (::fstat(in.getFD(), &file_stat) != 0)
        ErrnoException::throwFromPath(ErrorCodes::CANNOT_FSTAT, path, "Cannot stat keytab file {}", path);
    if (static_cast<UInt64>(file_stat.st_size) > MAX_KEYTAB_SIZE)
        throw Exception(ErrorCodes::TOO_LARGE_SIZE_COMPRESSED, "Keytab file {} is larger than {} bytes", path, MAX_KEYTAB_SIZE);

    String content;
    content.resize(static_cast<size_t>(file_stat.st_size));
    /// A file that shrank since `fstat` gives a clean exception from `readStrict`; one that grew is read only up to its old size.
    try
    {
        in.readStrict(content.data(), content.size());
    }
    catch (...)
    {
        OPENSSL_cleanse(content.data(), content.size());
        throw;
    }
    return content;
}

/// Parses one record, which is limited to `record` bytes.
KeytabEntry parseEntry(std::string_view record)
{
    Reader reader(record);
    KeytabEntry entry;

    UInt16 component_count = reader.readUInt16();
    if (component_count == 0)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Malformed keytab: principal without components");
    if (component_count > MAX_PRINCIPAL_COMPONENTS)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Malformed keytab: {} principal components, at most {} are supported",
            component_count, MAX_PRINCIPAL_COMPONENTS);

    /// Every component needs at least 3 bytes (length and one byte), so the count cannot exceed the record.
    if (static_cast<size_t>(component_count) * 3 > reader.remaining())
        throw Exception(ErrorCodes::INCORRECT_DATA, "Malformed keytab: too many principal components");

    auto read_data = [&]() -> String
    {
        UInt16 size = reader.readUInt16();
        if (size == 0)
            throw Exception(ErrorCodes::INCORRECT_DATA, "Malformed keytab: empty principal name part");
        return reader.readString(size);
    };

    entry.principal.realm = read_data();
    entry.principal.components.reserve(component_count);
    for (UInt16 i = 0; i < component_count; ++i)
        entry.principal.components.push_back(read_data());

    entry.principal.type = static_cast<Int32>(reader.readUInt32());
    entry.timestamp = reader.readUInt32();
    entry.kvno = reader.readUInt8();
    entry.key.type = static_cast<Int16>(reader.readUInt16());

    UInt16 key_size = reader.readUInt16();
    if (key_size == 0)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Malformed keytab: empty key");
    entry.key.value = reader.readString(key_size);

    /// The 32-bit key version overrides the 8-bit one if four bytes remain and the value is not zero.
    /// A zero is zero fill of a record that replaced a hole.
    if (reader.remaining() >= 4)
    {
        UInt32 full_kvno = reader.readUInt32();
        if (full_kvno != 0)
            entry.kvno = full_kvno;
    }
    return entry;
}

bool isNameOfFileType(std::string_view type)
{
    return type == "FILE" || type == "WRFILE";
}

/// How well an entry matches a requested key version, best first, as in `krb5_ktfile_get_entry` of MIT.
enum class KeyVersionMatch
{
    /// The versions are equal, or any version was requested.
    Exact,
    /// The entry has the low 8 bits of the requested version: keytabs of old MIT versions stored only them.
    Truncated,
    /// The entry has the version 0, which matches every request.
    Wildcard,
    None,
};

KeyVersionMatch matchKeyVersion(const KeytabEntry & entry, UInt32 kvno)
{
    if (kvno == 0 || entry.kvno == kvno)
        return KeyVersionMatch::Exact;
    if (entry.kvno != 0 && entry.kvno < 256 && entry.kvno == (kvno & 0xff))
        return KeyVersionMatch::Truncated;
    if (entry.kvno == 0)
        return KeyVersionMatch::Wildcard;
    return KeyVersionMatch::None;
}

/// The entries of the best kind of match that exists, or with `all_kinds` the entries of every kind, better kinds first.
/// Within a kind the highest key version comes first.
template <typename Accept>
VectorWithMemoryTracking<const KeytabEntry *> findMatches(
    const VectorWithMemoryTracking<KeytabEntry> & entries, Int32 enctype, UInt32 kvno, bool all_kinds, Accept && accept)
{
    VectorWithMemoryTracking<const KeytabEntry *> exact;
    VectorWithMemoryTracking<const KeytabEntry *> truncated;
    VectorWithMemoryTracking<const KeytabEntry *> wildcard;
    for (const auto & entry : entries)
    {
        if (!isSupportedEncryptionType(entry.key.type) || (enctype != 0 && entry.key.type != enctype) || !accept(entry))
            continue;
        switch (matchKeyVersion(entry, kvno))
        {
            case KeyVersionMatch::Exact: exact.push_back(&entry); break;
            case KeyVersionMatch::Truncated: truncated.push_back(&entry); break;
            case KeyVersionMatch::Wildcard: wildcard.push_back(&entry); break;
            case KeyVersionMatch::None: break;
        }
    }

    auto by_version = [](const KeytabEntry * left, const KeytabEntry * right) { return left->kvno > right->kvno; };
    std::stable_sort(exact.begin(), exact.end(), by_version);
    std::stable_sort(truncated.begin(), truncated.end(), by_version);
    std::stable_sort(wildcard.begin(), wildcard.end(), by_version);
    if (!all_kinds)
        return !exact.empty() ? std::move(exact) : (!truncated.empty() ? std::move(truncated) : std::move(wildcard));
    exact.insert(exact.end(), truncated.begin(), truncated.end());
    exact.insert(exact.end(), wildcard.begin(), wildcard.end());
    return exact;
}

/// A byte string that is equal for two principals exactly when they compare equal: the name type is not part of it.
String principalKey(const PrincipalName & principal)
{
    String key;
    auto append = [&key](std::string_view part)
    {
        key += std::to_string(part.size());
        key += ':';
        key += part;
    };
    append(principal.realm);
    for (const auto & component : principal.components)
        append(component);
    return key;
}

}

Keytab::~Keytab()
{
    for (auto & entry : entries)
        OPENSSL_cleanse(entry.key.value.data(), entry.key.value.size());
}

Keytab Keytab::loadFromFile(const String & name)
{
    std::string_view path = name;
    size_t colon = path.find(':');
    /// A name starting with a slash is always a path, as in MIT.
    if (colon != std::string_view::npos && !path.starts_with('/'))
    {
        std::string_view type = path.substr(0, colon);
        if (!isNameOfFileType(type))
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS, "Unsupported keytab type '{}' in '{}', only FILE keytabs are supported", type, name);
        path = path.substr(colon + 1);
    }
    if (path.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Empty keytab file name in '{}'", name);

    String content = readFileWithLimit(String(path));
    try
    {
        Keytab result = parse(content);
        OPENSSL_cleanse(content.data(), content.size());
        return result;
    }
    catch (Exception & e)
    {
        OPENSSL_cleanse(content.data(), content.size());
        e.addMessage("while reading keytab {}", String(path));
        throw;
    }
}

Keytab Keytab::parse(std::string_view bytes)
{
    if (bytes.size() > MAX_KEYTAB_SIZE)
        throw Exception(ErrorCodes::TOO_LARGE_SIZE_COMPRESSED, "Keytab is larger than {} bytes", MAX_KEYTAB_SIZE);

    Reader header(bytes);
    if (bytes.size() < 2 || header.readUInt8() != 5)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Not a keytab file: the first byte must be 5");

    UInt8 version = header.readUInt8();
    if (version == 1)
        throw Exception(
            ErrorCodes::UNKNOWN_FORMAT_VERSION,
            "Keytab format version 0x0501 (native byte order, obsolete) is not supported, re-create the keytab in the version 0x0502");
    if (version != 2)
        throw Exception(ErrorCodes::UNKNOWN_FORMAT_VERSION, "Unsupported keytab format version 0x05{:02x}", static_cast<UInt32>(version));

    Keytab result;
    size_t position = 2;
    while (position < bytes.size())
    {
        Reader length_reader(bytes.substr(position));
        Int32 length = static_cast<Int32>(length_reader.readUInt32());
        position += 4;

        /// A zero length is the end of the entries, as in MIT; anything after it is ignored.
        if (length == 0)
            break;

        /// A negative length is a hole of that many bytes.
        if (length == INT_MIN)
            throw Exception(ErrorCodes::INCORRECT_DATA, "Malformed keytab: invalid record length");
        size_t record_size = length < 0 ? static_cast<size_t>(-static_cast<Int64>(length)) : static_cast<size_t>(length);
        if (record_size > bytes.size() - position)
            throw Exception(ErrorCodes::INCORRECT_DATA, "Malformed keytab: record of {} bytes exceeds the file", record_size);

        if (length > 0)
            result.entries.push_back(parseEntry(bytes.substr(position, record_size)));
        position += record_size;
    }
    return result;
}

VectorWithMemoryTracking<PrincipalName> Keytab::getPrincipals() const
{
    VectorWithMemoryTracking<PrincipalName> result;
    UnorderedSetWithMemoryTracking<String> seen;
    for (const auto & entry : entries)
    {
        if (seen.insert(principalKey(entry.principal)).second)
            result.push_back(entry.principal);
    }
    return result;
}

VectorWithMemoryTracking<const KeytabEntry *> Keytab::findKeys(const PrincipalName & principal, Int32 enctype, UInt32 kvno) const
{
    return findMatches(entries, enctype, kvno, /*all_kinds=*/ false, [&](const KeytabEntry & entry) { return entry.principal == principal; });
}

VectorWithMemoryTracking<const KeytabEntry *> Keytab::findAllKeys(Int32 enctype, UInt32 kvno) const
{
    /// The entries of different principals are not comparable, so every kind of match is returned.
    return findMatches(entries, enctype, kvno, /*all_kinds=*/ true, [](const KeytabEntry &) { return true; });
}

VectorWithMemoryTracking<Int32> Keytab::getEncryptionTypes(const PrincipalName & principal) const
{
    VectorWithMemoryTracking<Int32> result;
    UnorderedSetWithMemoryTracking<Int32> seen;
    for (const auto & entry : entries)
    {
        if (entry.principal == principal && seen.insert(entry.key.type).second)
            result.push_back(entry.key.type);
    }
    return result;
}

bool Keytab::hasSupportedKey(const PrincipalName & principal) const
{
    return std::any_of(entries.begin(), entries.end(), [&](const KeytabEntry & entry)
    {
        return entry.principal == principal && isSupportedEncryptionType(entry.key.type);
    });
}

bool Keytab::hasAnySupportedKey() const
{
    return std::any_of(entries.begin(), entries.end(), [](const KeytabEntry & entry)
    {
        return isSupportedEncryptionType(entry.key.type);
    });
}

String resolveDefaultKeytabName(const Config & config)
{
    /// Set but empty is an error, as MIT, which uses the empty name and fails, instead of another keytab.
    if (const char * from_environment = clickhouseGetEnv("KRB5_KTNAME"))
    {
        if (!*from_environment)
            throw Exception(ErrorCodes::KERBEROS_ERROR, "The environment variable KRB5_KTNAME is set but empty");
        return from_environment;
    }
    /// Expanded only when it is used: an unsupported token in it must not break `KRB5_KTNAME`.
    if (config.getString({"libdefaults", "default_keytab_name"}))
    {
        String configured_default = config.getDefaultKeytabName();
        if (configured_default.empty())
            throw Exception(ErrorCodes::KERBEROS_ERROR, "default_keytab_name of krb5.conf is empty");
        return configured_default;
    }
    return "FILE:/etc/krb5.keytab";
}

}
