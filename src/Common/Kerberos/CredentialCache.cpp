#include <Common/Kerberos/CredentialCache.h>

#include <Common/ErrnoException.h>
#include <Common/Exception.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/getRandomASCIIString.h>

#include <IO/ReadBufferFromFile.h>
#include <IO/WriteBufferFromFile.h>

#include <base/clickhouseGetEnv.h>
#include <base/scope_guard.h>
#include <base/unaligned.h>

#include <algorithm>
#include <limits>
#include <filesystem>
#include <mutex>

#include <fcntl.h>
#include <openssl/crypto.h>
#include <pwd.h>
#include <sys/stat.h>
#include <unistd.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int CANNOT_FCNTL;
    extern const int CANNOT_FSTAT;
    extern const int CANNOT_FSYNC;
    extern const int CANNOT_OPEN_FILE;
    extern const int CANNOT_WRITE_TO_FILE_DESCRIPTOR;
    extern const int INCORRECT_DATA;
    extern const int TOO_LARGE_SIZE_COMPRESSED;
    extern const int UNKNOWN_FORMAT_VERSION;
}

}

namespace DB::Kerberos
{

namespace
{

constexpr size_t MAX_CACHE_SIZE = 16 * 1024 * 1024;

/// Real principals have a few components; the bound keeps a small file from expanding into many strings.
constexpr UInt32 MAX_PRINCIPAL_COMPONENTS = 256;

/// Entries of one cache, configuration entries included. Real caches hold a few dozen.
constexpr size_t MAX_CACHE_ENTRIES = 65536;

constexpr std::string_view CONFIGURATION_REALM = "X-CACHECONF:";

class Reader
{
public:
    explicit Reader(std::string_view data_) : data(data_) {}

    size_t remaining() const { return data.size() - position; }
    bool atEnd() const { return position == data.size(); }

    UInt8 readUInt8()
    {
        require(1);
        return static_cast<UInt8>(data[position++]);
    }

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

    /// Length (32 bits) and the bytes, the length checked against what remains before anything is allocated.
    String readData()
    {
        UInt32 size = readUInt32();
        require(size);
        String result(data.substr(position, size));
        position += size;
        return result;
    }

    void skipData()
    {
        UInt32 size = readUInt32();
        require(size);
        position += size;
    }

    void skip(size_t size)
    {
        require(size);
        position += size;
    }

private:
    void require(size_t size) const
    {
        if (size > remaining())
            throw Exception(ErrorCodes::INCORRECT_DATA, "Malformed credential cache: unexpected end of data");
    }

    std::string_view data;
    size_t position = 0;
};

PrincipalName readPrincipal(Reader & reader)
{
    PrincipalName principal;
    principal.type = static_cast<Int32>(reader.readUInt32());
    UInt32 component_count = reader.readUInt32();

    /// Each component and the realm take at least 4 bytes of length.
    if (component_count > MAX_PRINCIPAL_COMPONENTS || static_cast<UInt64>(component_count) * 4 + 4 > reader.remaining())
        throw Exception(ErrorCodes::INCORRECT_DATA, "Malformed credential cache: too many principal components");

    principal.realm = reader.readData();
    principal.components.reserve(component_count);
    for (UInt32 i = 0; i < component_count; ++i)
        principal.components.push_back(reader.readData());
    return principal;
}

/// Reads one credential. Returns false for a configuration entry, which is not a ticket.
bool readCredential(Reader & reader, UInt16 version, Credential & credential)
{
    credential = {};
    credential.client = readPrincipal(reader);
    credential.server = readPrincipal(reader);

    credential.session_key.type = static_cast<Int16>(reader.readUInt16());
    /// The version 3 stores the type twice.
    if (version == 3)
        reader.skip(2);
    credential.session_key.value = reader.readData();

    credential.auth_time = reader.readUInt32();
    credential.start_time = reader.readUInt32();
    credential.end_time = reader.readUInt32();
    credential.renew_till = reader.readUInt32();
    credential.is_user_to_user = reader.readUInt8() != 0;
    credential.ticket_flags = reader.readUInt32();

    /// Addresses: count, then type (16 bits) and data for each. Every address takes at least 6 bytes.
    UInt32 address_count = reader.readUInt32();
    if (static_cast<UInt64>(address_count) * 6 > reader.remaining())
        throw Exception(ErrorCodes::INCORRECT_DATA, "Malformed credential cache: too many addresses");
    for (UInt32 i = 0; i < address_count; ++i)
    {
        reader.skip(2);
        reader.skipData();
    }

    /// Authorization data: the same layout.
    UInt32 authdata_count = reader.readUInt32();
    if (static_cast<UInt64>(authdata_count) * 6 > reader.remaining())
        throw Exception(ErrorCodes::INCORRECT_DATA, "Malformed credential cache: too many authorization data elements");
    for (UInt32 i = 0; i < authdata_count; ++i)
    {
        reader.skip(2);
        reader.skipData();
    }

    credential.ticket = reader.readData();
    /// The second ticket is not used.
    reader.skipData();

    return credential.server.realm != CONFIGURATION_REALM;
}

void writeUInt16(String & out, UInt16 value)
{
    char buffer[2];
    unalignedStoreBigEndian<UInt16>(buffer, value);
    out.append(buffer, 2);
}

void writeUInt32(String & out, UInt32 value)
{
    char buffer[4];
    unalignedStoreBigEndian<UInt32>(buffer, value);
    out.append(buffer, 4);
}

void writeData(String & out, std::string_view data)
{
    if (data.size() > std::numeric_limits<UInt32>::max())
        throw Exception(ErrorCodes::INCORRECT_DATA, "Value of {} bytes does not fit a credential cache", data.size());
    writeUInt32(out, static_cast<UInt32>(data.size()));
    out.append(data);
}

void writePrincipal(String & out, const PrincipalName & principal)
{
    writeUInt32(out, static_cast<UInt32>(principal.type));
    /// The reader refuses more.
    if (principal.components.size() > MAX_PRINCIPAL_COMPONENTS)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Too many principal components: {}", principal.components.size());
    writeUInt32(out, static_cast<UInt32>(principal.components.size()));
    writeData(out, principal.realm);
    for (const auto & component : principal.components)
        writeData(out, component);
}

void writeTime(String & out, Int64 seconds)
{
    if (seconds < 0 || seconds > std::numeric_limits<UInt32>::max())
        throw Exception(ErrorCodes::INCORRECT_DATA, "Time {} does not fit a credential cache", seconds);
    writeUInt32(out, static_cast<UInt32>(seconds));
}

/// The part of the name after the type, or the whole name if there is no type.
struct SplitName
{
    std::string_view type;
    std::string_view residual;
    bool is_file = false;
};

SplitName splitName(std::string_view name)
{
    SplitName result;
    size_t colon = name.find(':');
    /// A name starting with a slash is a path even if it has a colon.
    if (colon == std::string_view::npos || name.starts_with('/'))
    {
        result.type = "FILE";
        result.residual = name;
        result.is_file = true;
        return result;
    }
    result.type = name.substr(0, colon);
    result.residual = name.substr(colon + 1);
    result.is_file = result.type == "FILE";
    return result;
}

String currentUserName()
{
    uid_t effective_user = ::geteuid();
    struct passwd password_entry;
    struct passwd * found = nullptr;
    char buffer[4096];
    if (::getpwuid_r(effective_user, &password_entry, buffer, sizeof(buffer), &found) != 0 || !found)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot find the user name for uid {} to expand %{{username}}", effective_user);
    return found->pw_name;
}

/// The expansion of `%{token}` as in MIT: `uid` is the real user, `euid` the effective one.
String expandTokens(std::string_view name)
{
    String result;
    size_t position = 0;
    while (position < name.size())
    {
        size_t begin = name.find("%{", position);
        if (begin == std::string_view::npos)
        {
            result.append(name.substr(position));
            break;
        }
        result.append(name.substr(position, begin - position));
        size_t end = name.find('}', begin);
        if (end == std::string_view::npos)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Credential cache name '{}' has a variable without the closing brace", name);
        std::string_view token = name.substr(begin + 2, end - begin - 2);
        if (token == "uid")
            result += std::to_string(::getuid());
        else if (token == "euid")
            result += std::to_string(::geteuid());
        else if (token == "username")
            result += currentUserName();
        else
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unsupported variable '%{{{}}}' in the credential cache name '{}'", token, name);
        position = end + 1;
    }
    return result;
}

struct InMemoryStore
{
    std::mutex mutex;
    UnorderedMapWithMemoryTracking<String, CredentialCacheContents> caches;
};

InMemoryStore & inMemoryStore()
{
    static InMemoryStore store;
    return store;
}

/// Paths go to the C library, which would stop at a NUL byte and use another file.
void checkFileName(const String & path)
{
    if (path.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Empty credential cache file name");
    if (path.find('\0') != String::npos)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Credential cache file name contains a NUL byte");
}

/// Waits for the lock; `kinit` of MIT rewrites the file in place under an exclusive lock.
void lockFile(int fd, short type, const String & path)
{
    struct flock lock{};
    lock.l_type = type;
    lock.l_whence = SEEK_SET;
    lock.l_start = 0;
    lock.l_len = 0;
#if defined(F_OFD_SETLKW)
    /// Linux: a lock of the open file description, so that closing another descriptor of the same file in another
    /// thread does not release it, as it would for a POSIX lock. Both kinds conflict with each other.
    constexpr int lock_command = F_OFD_SETLKW;
#else
    constexpr int lock_command = F_SETLKW;
#endif
    while (::fcntl(fd, lock_command, &lock) != 0)
    {
        if (errno != EINTR)
            ErrnoException::throwFromPath(ErrorCodes::CANNOT_FCNTL, path, "Cannot lock the credential cache file {}", path);
    }
}

/// Makes the rename of a new cache durable.
void syncParentDirectory(const String & path)
{
    String directory = std::filesystem::path(path).parent_path().string();
    if (directory.empty())
        directory = ".";
    int fd = ::open(directory.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    if (fd < 0)
        ErrnoException::throwFromPath(
            ErrorCodes::CANNOT_OPEN_FILE, directory, "Cannot open the directory {} of the credential cache {}", directory, path);
    SCOPE_EXIT({ [[maybe_unused]] int closed = ::close(fd); });
    if (::fsync(fd) != 0)
        ErrnoException::throwFromPath(
            ErrorCodes::CANNOT_FSYNC, directory, "Cannot sync the directory {} of the credential cache {}", directory, path);
}

std::optional<CredentialCacheContents> loadFromFile(const String & path)
{
    checkFileName(path);

    /// Without `O_NONBLOCK` the open of a FIFO would wait for a writer; the file type is checked right after.
    /// Symbolic links are followed as in MIT: the owner and mode checks below apply to the file that was opened.
    std::optional<ReadBufferFromFile> in;
    try
    {
        in.emplace(path, 4096, O_RDONLY | O_NONBLOCK | O_CLOEXEC);
    }
    catch (const ErrnoException & e)
    {
        if (e.getErrno() == ENOENT)
            return std::nullopt;
        throw;
    }

    int fd = in->getFD();
    struct stat file_stat;
    if (::fstat(fd, &file_stat) != 0)
        ErrnoException::throwFromPath(ErrorCodes::CANNOT_FSTAT, path, "Cannot stat the credential cache file {}", path);

    /// Anybody can create files in `/tmp`, so a cache of another user would give them control over our identity.
    if (!S_ISREG(file_stat.st_mode))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Credential cache {} is not a regular file", path);
    if (file_stat.st_uid != ::geteuid() && file_stat.st_uid != 0)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Credential cache {} is owned by the user {}, refusing to use it", path, file_stat.st_uid);
    /// Others could put their tickets into it. Group or world readable caches are accepted, as in MIT.
    if ((file_stat.st_mode & (S_IWGRP | S_IWOTH)) != 0)
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "Credential cache {} is writable by the group or by others (mode {:o}), refusing to use it",
            path,
            static_cast<UInt32>(file_stat.st_mode & 07777));

    lockFile(fd, F_RDLCK, path);

    /// The size is taken after the lock, because a writer can change the file before it.
    if (::fstat(fd, &file_stat) != 0)
        ErrnoException::throwFromPath(ErrorCodes::CANNOT_FSTAT, path, "Cannot stat the credential cache file {}", path);
    if (static_cast<UInt64>(file_stat.st_size) > MAX_CACHE_SIZE)
        throw Exception(ErrorCodes::TOO_LARGE_SIZE_COMPRESSED, "Credential cache {} is larger than {} bytes", path, MAX_CACHE_SIZE);

    String content;
    content.resize(static_cast<size_t>(file_stat.st_size));
    try
    {
        in->readStrict(content.data(), content.size());
        auto result = parseCredentialCache(content);
        OPENSSL_cleanse(content.data(), content.size());
        return result;
    }
    catch (Exception & e)
    {
        OPENSSL_cleanse(content.data(), content.size());
        e.addMessage("while reading the credential cache {}", path);
        throw;
    }
}

void storeToFile(const String & path, const CredentialCacheContents & contents)
{
    checkFileName(path);

    String data = serializeCredentialCache(contents);
    SCOPE_EXIT(OPENSSL_cleanse(data.data(), data.size()));
    if (data.size() > MAX_CACHE_SIZE)
        throw Exception(
            ErrorCodes::TOO_LARGE_SIZE_COMPRESSED, "Credential cache of {} bytes would be larger than {} bytes", data.size(), MAX_CACHE_SIZE);

    String temporary_path = path + ".tmp." + getRandomASCIIString(16);

    /// Only a file this call created is removed on failure, never one that existed.
    bool created = false;
    try
    {
        WriteBufferFromFile out(temporary_path, 4096, O_WRONLY | O_CREAT | O_EXCL | O_CLOEXEC, /*throttler_=*/ {}, 0600);
        created = true;
        out.write(data.data(), data.size());
        /// A rename of an unsynced file can leave an empty cache after a power loss.
        out.sync();
        out.finalize();
    }
    catch (...)
    {
        if (created)
        {
            std::error_code ignored;
            std::filesystem::remove(temporary_path, ignored);
        }
        throw;
    }

    if (::rename(temporary_path.c_str(), path.c_str()) != 0)
    {
        int error = errno;
        std::error_code ignored;
        std::filesystem::remove(temporary_path, ignored);
        ErrnoException::throwFromPathWithErrno(
            ErrorCodes::CANNOT_WRITE_TO_FILE_DESCRIPTOR, path, error, "Cannot replace the credential cache file {}", path);
    }
    syncParentDirectory(path);
}

}

const Credential * CredentialCacheContents::findCredential(const PrincipalName & server, const PrincipalName * client) const
{
    const Credential * best = nullptr;
    for (const auto & credential : credentials)
    {
        if (credential.is_user_to_user || !(credential.server == server) || (client && !(credential.client == *client)))
            continue;
        if (!best || credential.end_time > best->end_time)
            best = &credential;
    }
    return best;
}

const Credential * CredentialCacheContents::findTicketGrantingTicket(std::string_view realm) const
{
    PrincipalName server = PrincipalName::ticketGrantingService(
        realm.empty() ? std::string_view(default_principal.realm) : realm, default_principal.realm);
    return findCredential(server, &default_principal);
}

void CredentialCacheContents::addOrReplace(Credential credential)
{
    for (auto & existing : credentials)
    {
        if (existing.client == credential.client && existing.server == credential.server)
        {
            existing = std::move(credential);
            return;
        }
    }
    credentials.push_back(std::move(credential));
}

void CredentialCacheContents::removeExpired(Int64 now)
{
    std::erase_if(credentials, [now](const Credential & credential) { return credential.end_time <= now; });
}

CredentialCacheContents parseCredentialCache(std::string_view bytes)
{
    if (bytes.size() > MAX_CACHE_SIZE)
        throw Exception(ErrorCodes::TOO_LARGE_SIZE_COMPRESSED, "Credential cache is larger than {} bytes", MAX_CACHE_SIZE);

    Reader reader(bytes);
    if (reader.remaining() < 2 || reader.readUInt8() != 5)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Not a credential cache: the first byte must be 5");

    UInt8 version = reader.readUInt8();
    if (version == 1 || version == 2)
        throw Exception(
            ErrorCodes::UNKNOWN_FORMAT_VERSION,
            "Credential cache format version 0x05{:02x} (native byte order, obsolete) is not supported", static_cast<UInt32>(version));
    if (version != 3 && version != 4)
        throw Exception(ErrorCodes::UNKNOWN_FORMAT_VERSION, "Unsupported credential cache format version 0x05{:02x}", static_cast<UInt32>(version));

    if (version == 4)
    {
        /// Tagged header fields; all are ignored, including the time offset of the KDC.
        UInt16 fields_size = reader.readUInt16();
        while (fields_size > 0)
        {
            if (fields_size < 4)
                throw Exception(ErrorCodes::INCORRECT_DATA, "Malformed credential cache: bad header field");
            reader.skip(2);
            UInt16 field_length = reader.readUInt16();
            if (field_length > fields_size - 4)
                throw Exception(ErrorCodes::INCORRECT_DATA, "Malformed credential cache: bad header field length");
            reader.skip(field_length);
            fields_size = static_cast<UInt16>(fields_size - 4 - field_length);
        }
    }

    CredentialCacheContents contents;
    contents.default_principal = readPrincipal(reader);

    /// There is no count of credentials, they last until the end of the data.
    for (size_t entries = 0; !reader.atEnd(); ++entries)
    {
        if (entries >= MAX_CACHE_ENTRIES)
            throw Exception(ErrorCodes::INCORRECT_DATA, "Malformed credential cache: more than {} entries", MAX_CACHE_ENTRIES);
        Credential credential;
        if (readCredential(reader, version, credential))
            contents.credentials.push_back(std::move(credential));
    }
    return contents;
}

String serializeCredentialCache(const CredentialCacheContents & contents)
{
    String out;
    out.push_back(5);
    out.push_back(4);
    /// The header without fields.
    writeUInt16(out, 0);
    writePrincipal(out, contents.default_principal);

    for (const auto & credential : contents.credentials)
    {
        writePrincipal(out, credential.client);
        writePrincipal(out, credential.server);
        writeUInt16(out, static_cast<UInt16>(static_cast<Int16>(credential.session_key.type)));
        writeData(out, credential.session_key.value);
        writeTime(out, credential.auth_time);
        writeTime(out, credential.start_time);
        writeTime(out, credential.end_time);
        writeTime(out, credential.renew_till);
        out.push_back(credential.is_user_to_user ? 1 : 0);
        writeUInt32(out, credential.ticket_flags);
        /// No addresses and no authorization data.
        writeUInt32(out, 0);
        writeUInt32(out, 0);
        writeData(out, credential.ticket);
        /// No second ticket.
        writeData(out, {});
    }
    return out;
}

String resolveCredentialCacheName(std::string_view explicit_name, std::string_view configured_default)
{
    if (!explicit_name.empty())
        return expandTokens(explicit_name);
    if (const char * from_environment = clickhouseGetEnv("KRB5CCNAME"); from_environment && *from_environment)
        return expandTokens(from_environment);
    if (!configured_default.empty())
        return expandTokens(configured_default);
    return expandTokens("FILE:/tmp/krb5cc_%{uid}");
}

std::optional<CredentialCacheContents> loadCredentialCache(const String & name)
{
    SplitName split = splitName(name);
    if (split.is_file)
        return loadFromFile(String(split.residual));

    auto & store = inMemoryStore();
    std::lock_guard lock(store.mutex);
    auto it = store.caches.find(name);
    if (it == store.caches.end())
        return std::nullopt;
    return it->second;
}

void storeCredentialCache(const String & name, const CredentialCacheContents & contents)
{
    SplitName split = splitName(name);
    if (split.is_file)
    {
        storeToFile(String(split.residual), contents);
        return;
    }

    auto & store = inMemoryStore();
    /// The copy is made before the lock, so that the stored value is replaced by a move that cannot fail halfway.
    CredentialCacheContents copy = contents;
    std::lock_guard lock(store.mutex);
    store.caches.insert_or_assign(name, std::move(copy));
}

}
