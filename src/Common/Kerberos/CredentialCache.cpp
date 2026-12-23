#include <Common/Kerberos/CredentialCache.h>

#include <Common/ErrnoException.h>
#include <Common/Exception.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/getRandomASCIIString.h>
#include <Common/Kerberos/Config.h>
#include <Common/Kerberos/FileLock.h>

#include <base/clickhouseGetEnv.h>
#include <base/scope_guard.h>
#include <base/unaligned.h>

#include <algorithm>
#include <filesystem>
#include <limits>
#include <memory>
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
    extern const int CANNOT_FSTAT;
    extern const int CANNOT_FSYNC;
    extern const int CANNOT_LINK;
    extern const int CANNOT_OPEN_FILE;
    extern const int CANNOT_READ_FROM_FILE_DESCRIPTOR;
    extern const int CANNOT_WRITE_TO_FILE_DESCRIPTOR;
    extern const int INCORRECT_DATA;
    extern const int KERBEROS_ERROR;
    extern const int LOGICAL_ERROR;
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
    size_t getPosition() const { return position; }
    /// The bytes read since the position `begin`.
    std::string_view readSince(size_t begin) const { return data.substr(begin, position - begin); }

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
    credential.cache_is_skey = reader.readUInt8();
    credential.is_user_to_user = credential.cache_is_skey != 0;
    credential.ticket_flags = reader.readUInt32();

    /// Addresses: count, then type (16 bits) and data for each. Every address takes at least 6 bytes.
    const size_t unused_fields_begin = reader.getPosition();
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
    /// Not used, but written back as they were. Both counts zero, the common case, is written so without the copy.
    if (address_count || authdata_count)
        credential.cache_addresses_and_authorization_data = reader.readSince(unused_fields_begin);

    credential.ticket = reader.readData();
    /// The second ticket is not used either.
    credential.cache_second_ticket = reader.readData();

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

/// One credential in the layout of the format `version`, 3 or 4: the version 3 writes the key type twice, as MIT does.
void writeCredential(String & out, const Credential & credential, UInt8 version = 4)
{
    writePrincipal(out, credential.client);
    writePrincipal(out, credential.server);
    writeUInt16(out, static_cast<UInt16>(static_cast<Int16>(credential.session_key.type)));
    if (version == 3)
        writeUInt16(out, static_cast<UInt16>(static_cast<Int16>(credential.session_key.type)));
    writeData(out, credential.session_key.value);
    writeTime(out, credential.auth_time);
    writeTime(out, credential.start_time);
    writeTime(out, credential.end_time);
    writeTime(out, credential.renew_till);
    if (!credential.is_user_to_user)
        out.push_back(0);
    else
        out.push_back(static_cast<char>(credential.cache_is_skey ? credential.cache_is_skey : 1));
    writeUInt32(out, credential.ticket_flags);
    /// The addresses and the authorization data as they were read, else none.
    if (credential.cache_addresses_and_authorization_data.empty())
    {
        writeUInt32(out, 0);
        writeUInt32(out, 0);
    }
    else
        out.append(credential.cache_addresses_and_authorization_data);
    writeData(out, credential.ticket);
    writeData(out, credential.cache_second_ticket);
}

/// What an update that is not an initialization means.
enum class UpdateKind
{
    /// An initialization, or a store of the credentials that the update added, appended as MIT `krb5_cc_store_cred`
    /// does. Removals and replacements made by the update take effect only at an initialization.
    INITIALIZE_OR_STORE,
    /// The contents as the update set them, always as an initialization: the caller gave the whole cache.
    REPLACE,
};

/// The serialized credentials of a cache, to compare them byte for byte. They hold session keys and are wiped at the end.
class SerializedCredentials
{
public:
    explicit SerializedCredentials(const std::optional<CredentialCacheContents> & contents)
    {
        if (!contents)
            return;
        /// Reserved, so that the views of `index` stay valid.
        credentials.reserve(contents->credentials.size());
        index.reserve(contents->credentials.size());
        for (const auto & credential : contents->credentials)
        {
            writeCredential(credentials.emplace_back(), credential);
            index.insert(credentials.back());
        }
    }

    SerializedCredentials(const SerializedCredentials &) = delete;
    SerializedCredentials & operator=(const SerializedCredentials &) = delete;

    ~SerializedCredentials()
    {
        for (auto & credential : credentials)
            OPENSSL_cleanse(credential.data(), credential.size());
    }

    bool contains(const Credential & credential) const
    {
        String bytes;
        SCOPE_EXIT(OPENSSL_cleanse(bytes.data(), bytes.size()));
        writeCredential(bytes, credential);
        return index.contains(bytes);
    }

private:
    VectorWithMemoryTracking<String> credentials;
    /// The same bytes, so that a lookup does not scan a cache of 65536 entries for each of its entries.
    UnorderedSetWithMemoryTracking<std::string_view> index;
};

/// Whether writing `contents` over `old_contents` initializes the cache, as `krb5_cc_initialize` of MIT does for `kinit`,
/// a keytab login and a renewal: there was no cache, the default principal changes, or a ticket granting ticket of the
/// home realm of the default principal is stored that the cache did not have. Anything else, such as a new service
/// ticket, is a store into the existing cache, as `krb5_cc_store_cred` of MIT does.
bool isInitialization(
    const std::optional<CredentialCacheContents> & old_contents, const SerializedCredentials & old_credentials,
    const CredentialCacheContents & contents)
{
    if (!old_contents || !(old_contents->default_principal == contents.default_principal))
        return true;
    const PrincipalName & principal = contents.default_principal;
    const PrincipalName home_service = PrincipalName::ticketGrantingService(principal.realm, principal.realm);
    return std::ranges::any_of(contents.credentials, [&](const Credential & credential)
    {
        return !credential.is_user_to_user && credential.client == principal && credential.server == home_service
            && !old_credentials.contains(credential);
    });
}

/// How the result of an update is written.
struct PreparedUpdate
{
    bool initialization = false;
    /// For a store: the credentials to append, those of the update that the old cache does not have byte for byte.
    VectorWithMemoryTracking<Credential> appended;
};

/// Decides between an initialization and a store. Nothing of the old cache survives an initialization, as in MIT,
/// where the new cache holds only the credentials and configuration entries stored after `krb5_cc_initialize`: the old
/// credentials (also those of other services, which the next request gets from the KDC again), configuration entries
/// and header fields are dropped from `contents`. A store keeps every old entry, and duplicates of a name too: the
/// selection of a ticket prefers the one issued later.
PreparedUpdate prepareUpdate(
    const std::optional<CredentialCacheContents> & old_contents, CredentialCacheContents & contents, UpdateKind kind)
{
    const SerializedCredentials old_credentials(old_contents);
    PreparedUpdate result;
    result.initialization = kind == UpdateKind::REPLACE || isInitialization(old_contents, old_credentials, contents);
    if (result.initialization)
    {
        if (kind == UpdateKind::REPLACE || !old_contents)
            return result;
        contents.header_fields.clear();
        std::erase_if(contents.credentials, [&](const Credential & credential) { return old_credentials.contains(credential); });
        std::erase_if(contents.configuration_entries, [&](const String & entry)
        {
            return std::ranges::find(old_contents->configuration_entries, entry) != old_contents->configuration_entries.end();
        });
        return result;
    }
    for (const auto & credential : contents.credentials)
    {
        if (!old_credentials.contains(credential))
            result.appended.push_back(credential);
    }
    return result;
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

/// One cache in memory, with its own mutex, so that an update of one cache does not wait for another.
struct InMemoryCache
{
    std::mutex mutex;
    std::optional<CredentialCacheContents> contents;
};

struct InMemoryStore
{
    /// Only for the lookup: a cache, once created, stays for the life of the process (the names come from the
    /// configuration and the configured principals).
    std::mutex mutex;
    UnorderedMapWithMemoryTracking<String, std::shared_ptr<InMemoryCache>> caches;
};

/// The cache of the name, created if `create`, else nullptr if there is none.
std::shared_ptr<InMemoryCache> findInMemory(const String & name, bool create)
{
    static InMemoryStore store;
    std::lock_guard lock(store.mutex);
    auto it = store.caches.find(name);
    if (it != store.caches.end())
        return it->second;
    if (!create)
        return nullptr;
    return store.caches.emplace(name, std::make_shared<InMemoryCache>()).first->second;
}

/// Paths go to the C library, which would stop at a NUL byte and use another file.
void checkFileName(const String & path)
{
    if (path.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Empty credential cache file name");
    if (path.find('\0') != String::npos)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Credential cache file name contains a NUL byte");
}

/// Waits for the lock until the deadline; MIT takes the same locks: `kvno` appends to the file under an exclusive lock.
void lockFile(int fd, short type, const String & path, FileLockDeadline deadline)
{
    lockWholeFile(fd, type, path, "credential cache file", deadline);
}

/// Closes the descriptor, which releases its lock.
class FileDescriptor
{
public:
    explicit FileDescriptor(int fd_) : fd(fd_) {}

    FileDescriptor(const FileDescriptor &) = delete;
    FileDescriptor & operator=(const FileDescriptor &) = delete;

    ~FileDescriptor()
    {
        if (fd >= 0)
        {
            [[maybe_unused]] int closed = ::close(fd);
        }
    }

    int get() const { return fd; }

    int release()
    {
        int result = fd;
        fd = -1;
        return result;
    }

private:
    int fd;
};

/// How many times a file replaced while waiting for its lock is opened again before giving up.
constexpr size_t MAX_OPEN_ATTEMPTS = 100;

/// Anybody can create files in `/tmp`, so a cache of another user would give them control over our identity.
void checkOpenedFile(int fd, const String & path)
{
    struct stat file_stat;
    if (::fstat(fd, &file_stat) != 0)
        ErrnoException::throwFromPath(ErrorCodes::CANNOT_FSTAT, path, "Cannot stat the credential cache file {}", path);
    if (!S_ISREG(file_stat.st_mode))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Credential cache {} is not a regular file", path);
    if (file_stat.st_uid != ::geteuid() && file_stat.st_uid != 0)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Credential cache {} is owned by the user {}, refusing to use it", path, file_stat.st_uid);
    /// Others could put their tickets into it. Group or world readable caches are accepted, as in MIT. With an ACL the
    /// group bits are its mask, so a named user or group that may write is refused too.
    if ((file_stat.st_mode & (S_IWGRP | S_IWOTH)) != 0)
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "Credential cache {} is writable by the group or by others (mode {:o}), refusing to use it",
            path,
            static_cast<UInt32>(file_stat.st_mode & 07777));
}

/// Whether the locked file is still the one at the path: `kinit` of MIT removes the file and creates a new one without
/// waiting for our lock.
bool isStillAtPath(int fd, const String & path)
{
    struct stat opened;
    if (::fstat(fd, &opened) != 0)
        ErrnoException::throwFromPath(ErrorCodes::CANNOT_FSTAT, path, "Cannot stat the credential cache file {}", path);
    struct stat current;
    if (::stat(path.c_str(), &current) != 0)
    {
        if (errno == ENOENT)
            return false;
        ErrnoException::throwFromPath(ErrorCodes::CANNOT_FSTAT, path, "Cannot stat the credential cache file {}", path);
    }
    return opened.st_dev == current.st_dev && opened.st_ino == current.st_ino;
}

/// Reads the whole locked file. The size is taken after the lock, because a writer can change the file before it.
/// The caller wipes the result.
String readLockedFile(int fd, const String & path)
{
    struct stat file_stat;
    if (::fstat(fd, &file_stat) != 0)
        ErrnoException::throwFromPath(ErrorCodes::CANNOT_FSTAT, path, "Cannot stat the credential cache file {}", path);
    if (static_cast<UInt64>(file_stat.st_size) > MAX_CACHE_SIZE)
        throw Exception(ErrorCodes::TOO_LARGE_SIZE_COMPRESSED, "Credential cache {} is larger than {} bytes", path, MAX_CACHE_SIZE);

    String content;
    content.resize(static_cast<size_t>(file_stat.st_size));
    bool complete = false;
    SCOPE_EXIT({
        if (!complete)
            OPENSSL_cleanse(content.data(), content.size());
    });
    size_t done = 0;
    while (done < content.size())
    {
        ssize_t res = ::pread(fd, content.data() + done, content.size() - done, static_cast<off_t>(done));
        if (res < 0 && errno == EINTR)
            continue;
        if (res < 0)
            ErrnoException::throwFromPath(
                ErrorCodes::CANNOT_READ_FROM_FILE_DESCRIPTOR, path, "Cannot read the credential cache file {}", path);
        if (res == 0)
            throw Exception(ErrorCodes::CANNOT_READ_FROM_FILE_DESCRIPTOR, "Credential cache file {} became shorter while locked", path);
        done += static_cast<size_t>(res);
    }
    complete = true;
    return content;
}

/// An empty file is the placeholder of a writer that died before it wrote the cache, or of a writer that crashed after it
/// truncated the file for a rewrite: it is a missing cache, which `kerberosInit` creates again.
CredentialCacheContents parseWithEntryCount(std::string_view bytes, size_t & entry_count);

/// `entry_count`: the entries of the file as the reader counts them, also the dropped configuration entries of the
/// version 3, for the limit of an append.
std::optional<CredentialCacheContents> parseFile(const String & content, const String & path, size_t * entry_count = nullptr)
{
    if (content.empty())
        return std::nullopt;
    try
    {
        size_t count = 0;
        auto contents = parseWithEntryCount(content, count);
        if (entry_count)
            *entry_count = count;
        return contents;
    }
    catch (Exception & e)
    {
        e.addMessage("while reading the credential cache {}", path);
        throw;
    }
}

std::optional<CredentialCacheContents> loadFromFile(const String & name)
{
    checkFileName(name);
    /// Symbolic links are followed as in MIT, here explicitly, so that readers and writers lock the same path.
    /// The owner and mode checks apply to the target.
    const String path = resolveSymbolicLinks(name);

    /// Without open file description locks, a reader in another thread would replace or release the lock of a writer.
    /// One deadline for all the waits of this read.
    const FileLockDeadline deadline = getFileLockDeadline();
    std::optional<InProcessFileLock> process_lock;
    if (!hasOpenFileDescriptionLocks())
        process_lock.emplace(path, deadline);

    /// Writers, ours and MIT's, change the file in place under an exclusive lock, so the shared lock gives a whole file.
    for (size_t attempt = 0; attempt < MAX_OPEN_ATTEMPTS; ++attempt)
    {
        /// Without `O_NONBLOCK` the open of a FIFO would wait for a writer; the file type is checked right after.
        /// `O_NOFOLLOW`: the path was resolved above, a link that appeared since is an error.
        FileDescriptor file(::open(path.c_str(), O_RDONLY | O_NONBLOCK | O_NOFOLLOW | O_CLOEXEC));
        if (file.get() < 0)
        {
            if (errno == ENOENT)
                return std::nullopt;
            ErrnoException::throwFromPath(ErrorCodes::CANNOT_OPEN_FILE, path, "Cannot open the credential cache file {}", path);
        }
        checkOpenedFile(file.get(), path);
        lockFile(file.get(), F_RDLCK, path, deadline);
        if (!isStillAtPath(file.get(), path))
            continue;
        String content = readLockedFile(file.get(), path);
        SCOPE_EXIT(OPENSSL_cleanse(content.data(), content.size()));
        return parseFile(content, path);
    }
    throw Exception(
        ErrorCodes::CANNOT_OPEN_FILE, "Credential cache file {} was replaced {} times while waiting for its lock", path, MAX_OPEN_ATTEMPTS);
}

/// Writes all of `data` at `offset`. Returns false with `errno` set on failure.
bool writeAt(int fd, std::string_view data, size_t offset)
{
    size_t done = 0;
    while (done < data.size())
    {
        ssize_t res = ::pwrite(fd, data.data() + done, data.size() - done, static_cast<off_t>(offset + done));
        if (res < 0 && errno == EINTR)
            continue;
        if (res < 0)
            return false;
        if (res == 0)
        {
            errno = EIO;
            return false;
        }
        done += static_cast<size_t>(res);
    }
    return true;
}

/// Appends `tail` to the locked file of `old_size` bytes, as MIT `fcc_store` does, so that the file keeps its inode,
/// owner, mode and ACL, and the old bytes are not touched. A crash in the middle leaves a partial last entry, which the
/// reader refuses; if the write fails, the tail is cut off again.
void appendTail(int fd, const String & path, size_t old_size, std::string_view tail)
{
    try
    {
        if (!writeAt(fd, tail, old_size))
            ErrnoException::throwFromPath(
                ErrorCodes::CANNOT_WRITE_TO_FILE_DESCRIPTOR, path, "Cannot write the credential cache file {}", path);
        if (::fsync(fd) != 0)
            ErrnoException::throwFromPath(ErrorCodes::CANNOT_FSYNC, path, "Cannot sync the credential cache file {}", path);
    }
    catch (...)
    {
        /// Errors are ignored: the exception of the write propagates.
        if (0 == ::ftruncate(fd, static_cast<off_t>(old_size)))
        {
            [[maybe_unused]] int synced = ::fsync(fd);
        }
        throw;
    }
}

/// The directory of `path`, opened to sync its entries. A directory that can be searched but not read cannot be
/// opened so, which is found before anything is changed.
int openDirectoryOf(const String & path)
{
    String directory = std::filesystem::path(path).parent_path().string();
    if (directory.empty())
        directory = ".";
    int fd = ::open(directory.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    if (fd < 0)
        ErrnoException::throwFromPath(
            ErrorCodes::CANNOT_OPEN_FILE, directory, "Cannot open the directory {} of the credential cache {}", directory, path);
    return fd;
}

void syncDirectory(int directory_fd, const String & path)
{
    if (::fsync(directory_fd) != 0)
        ErrnoException::throwFromPath(ErrorCodes::CANNOT_FSYNC, path, "Cannot sync the directory of the credential cache {}", path);
}

/// The cache initialized for another principal, or in an existing empty file, is a new file with the mode `0600` and no
/// ACL, renamed over the path
/// while the old file is locked, as `kinit` of MIT makes a new file: readers that keep a descriptor of the old file do
/// not see the new tickets. Returns false if the path no longer refers to the locked file, then nothing is changed.
bool replaceFile(int locked_fd, const String & path, std::string_view data)
{
    FileDescriptor directory(openDirectoryOf(path));
    /// A temporary file left by a crash is not reused: every attempt has a new name.
    const String temporary_path = path + ".tmp." + getRandomASCIIString(16);
    FileDescriptor file(::open(temporary_path.c_str(), O_RDWR | O_CREAT | O_EXCL | O_NOFOLLOW | O_CLOEXEC, 0600));
    if (file.get() < 0)
        ErrnoException::throwFromPath(
            ErrorCodes::CANNOT_OPEN_FILE, temporary_path, "Cannot create the credential cache file {}", temporary_path);
    bool renamed = false;
    SCOPE_EXIT({
        if (!renamed)
        {
            [[maybe_unused]] int removed = ::unlink(temporary_path.c_str());
        }
    });

    /// Against a umask such as `0277`, as MIT does.
    if (::fchmod(file.get(), S_IRUSR | S_IWUSR) != 0)
        ErrnoException::throwFromPath(
            ErrorCodes::CANNOT_WRITE_TO_FILE_DESCRIPTOR, temporary_path, "Cannot set the mode of the file {}", temporary_path);
    if (!writeAt(file.get(), data, 0))
        ErrnoException::throwFromPath(
            ErrorCodes::CANNOT_WRITE_TO_FILE_DESCRIPTOR, temporary_path, "Cannot write the credential cache file {}", temporary_path);
    if (::fsync(file.get()) != 0)
        ErrnoException::throwFromPath(ErrorCodes::CANNOT_FSYNC, temporary_path, "Cannot sync the file {}", temporary_path);

    /// `kinit` of MIT does not wait for our lock. The check and the rename are not atomic, a window of a system call.
    if (!isStillAtPath(locked_fd, path))
        return false;
    if (::rename(temporary_path.c_str(), path.c_str()) != 0)
        ErrnoException::throwFromPath(
            ErrorCodes::CANNOT_WRITE_TO_FILE_DESCRIPTOR, path, "Cannot replace the credential cache file {}", path);
    renamed = true;
    syncDirectory(directory.get(), path);
    return true;
}

/// Removes the placeholder this process created if it is still at the path. Errors are ignored: this runs while
/// another exception propagates, and an empty file left behind is read as a missing cache by the next writer.
void removePlaceholder(int fd, const String & path) noexcept
{
    struct stat opened;
    struct stat current;
    if (::fstat(fd, &opened) == 0 && ::stat(path.c_str(), &current) == 0 && opened.st_dev == current.st_dev
        && opened.st_ino == current.st_ino)
    {
        [[maybe_unused]] int removed = ::unlink(path.c_str());
    }
}

/// Creates an empty file with the mode `0600` at the path that is locked before anybody can open it: it is locked under
/// a temporary name and then linked to the path. Returns -1 if the path exists by then.
int createLockedPlaceholder(const String & path, FileLockDeadline deadline)
{
    String temporary_path = path + ".lock." + getRandomASCIIString(16);
    int fd = ::open(temporary_path.c_str(), O_RDWR | O_CREAT | O_EXCL | O_CLOEXEC, 0600);
    if (fd < 0)
        ErrnoException::throwFromPath(
            ErrorCodes::CANNOT_OPEN_FILE, temporary_path, "Cannot create the credential cache file {}", temporary_path);
    FileDescriptor file(fd);
    SCOPE_EXIT({ [[maybe_unused]] int removed = ::unlink(temporary_path.c_str()); });

    /// A umask such as `0277` would leave a file that the next writer cannot open, as MIT does.
    if (::fchmod(file.get(), S_IRUSR | S_IWUSR) != 0)
        ErrnoException::throwFromPath(
            ErrorCodes::CANNOT_WRITE_TO_FILE_DESCRIPTOR, temporary_path, "Cannot set the mode of the file {}", temporary_path);
    lockFile(file.get(), F_WRLCK, temporary_path, deadline);
    FileDescriptor directory(openDirectoryOf(path));
    if (::link(temporary_path.c_str(), path.c_str()) != 0)
    {
        if (errno == EEXIST)
            return -1;
        ErrnoException::throwFromPath(ErrorCodes::CANNOT_LINK, path, "Cannot create the credential cache file {}", path);
    }
    try
    {
        syncDirectory(directory.get(), path);
    }
    catch (...)
    {
        removePlaceholder(file.get(), path);
        throw;
    }
    /// The descriptor and its lock now belong to the caller.
    return file.release();
}

enum class UpdateResult
{
    NOTHING_WRITTEN,
    WRITTEN,
    /// The file was removed or replaced by then, the update is done again on the new file.
    FILE_REPLACED,
};

void checkCacheLimits(size_t bytes, size_t entries)
{
    if (bytes > MAX_CACHE_SIZE)
        throw Exception(
            ErrorCodes::TOO_LARGE_SIZE_COMPRESSED, "Credential cache of {} bytes would be larger than {} bytes", bytes, MAX_CACHE_SIZE);
    if (entries > MAX_CACHE_ENTRIES)
        throw Exception(
            ErrorCodes::TOO_LARGE_SIZE_COMPRESSED, "Credential cache of {} entries would have more than {} entries", entries,
            MAX_CACHE_ENTRIES);
}

/// Appends `credentials` to the locked file that holds `old_data` (`old_entry_count` entries), in the layout of its
/// version, which `parseFile` accepted only for the versions 3 and 4 (the second byte). Returns false if there is
/// nothing to append.
bool appendCredentials(
    int fd, const String & path, const String & old_data, size_t old_entry_count, const VectorWithMemoryTracking<Credential> & credentials)
{
    if (credentials.empty())
        return false;
    const UInt8 version = static_cast<UInt8>(old_data[1]);
    if (version != 3 && version != 4)
        throw Exception(
            ErrorCodes::LOGICAL_ERROR, "Cannot append to the credential cache {} of the version {}", path, static_cast<UInt32>(version));
    String tail;
    SCOPE_EXIT(OPENSSL_cleanse(tail.data(), tail.size()));
    for (const auto & credential : credentials)
        writeCredential(tail, credential, version);
    checkCacheLimits(old_data.size() + tail.size(), old_entry_count + credentials.size());
    appendTail(fd, path, old_data.size(), tail);
    return true;
}

/// Runs the update on the locked file and writes the result into it.
/// `created`: the file is the placeholder this call made, new and readable only by its owner.
UpdateResult updateLockedFile(int fd, const String & path, bool created, const CredentialCacheUpdate & update, UpdateKind kind)
{
    String old_data = readLockedFile(fd, path);
    SCOPE_EXIT(OPENSSL_cleanse(old_data.data(), old_data.size()));
    size_t old_entry_count = 0;
    const std::optional<CredentialCacheContents> old_contents = parseFile(old_data, path, &old_entry_count);
    std::optional<CredentialCacheContents> contents = old_contents;

    if (!update(contents))
        return UpdateResult::NOTHING_WRITTEN;
    if (!contents)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Update of the credential cache {} left no contents to write", path);
    const PreparedUpdate prepared = prepareUpdate(old_contents, *contents, kind);

    if (!prepared.initialization)
    {
        if (!appendCredentials(fd, path, old_data, old_entry_count, prepared.appended))
            return UpdateResult::NOTHING_WRITTEN;
        /// `kinit` of MIT may have removed the file while we wrote it, then the update was lost.
        return isStillAtPath(fd, path) ? UpdateResult::WRITTEN : UpdateResult::FILE_REPLACED;
    }

    String data = serializeCredentialCache(*contents);
    SCOPE_EXIT(OPENSSL_cleanse(data.data(), data.size()));
    checkCacheLimits(data.size(), 0);

    /// An initialization is a new file, readable only by its owner, as after MIT `kinit`: descriptors of the old file,
    /// opened when its mode allowed it, never see the new tickets. Only the placeholder this call created is written
    /// directly: nobody could open it before.
    if (!created)
        return replaceFile(fd, path, data) ? UpdateResult::WRITTEN : UpdateResult::FILE_REPLACED;
    appendTail(fd, path, 0, data);
    return isStillAtPath(fd, path) ? UpdateResult::WRITTEN : UpdateResult::FILE_REPLACED;
}

void updateFile(const String & name, const CredentialCacheUpdate & update, UpdateKind kind)
{
    checkFileName(name);
    /// The lock, the read and the write refer to the target of a symbolic link, as in MIT.
    const String path = resolveSymbolicLinks(name);

    /// The writers of this process wait here first, per cache. With open file description locks they would exclude
    /// each other anyway, but a POSIX lock (macOS, FreeBSD) is owned by the process and does not exclude its threads.
    /// One deadline for all the waits of this update.
    const FileLockDeadline deadline = getFileLockDeadline();
    InProcessFileLock process_lock(path, deadline);

    for (size_t attempt = 0; attempt < MAX_OPEN_ATTEMPTS; ++attempt)
    {
        /// `fcntl` locks need a descriptor open for writing to be exclusive.
        int fd = ::open(path.c_str(), O_RDWR | O_NONBLOCK | O_NOFOLLOW | O_CLOEXEC);
        bool created = false;
        if (fd < 0)
        {
            if (errno != ENOENT)
                ErrnoException::throwFromPath(
                    ErrorCodes::CANNOT_OPEN_FILE, path, "Cannot open the credential cache file {} for writing", path);
            fd = createLockedPlaceholder(path, deadline);
            if (fd < 0)
                continue;
            created = true;
        }
        FileDescriptor file(fd);

        if (!created)
        {
            checkOpenedFile(file.get(), path);
            lockFile(file.get(), F_WRLCK, path, deadline);
            if (!isStillAtPath(file.get(), path))
                continue;
        }

        UpdateResult result;
        try
        {
            result = updateLockedFile(file.get(), path, created, update, kind);
        }
        catch (...)
        {
            if (created)
                removePlaceholder(file.get(), path);
            throw;
        }
        if (result == UpdateResult::FILE_REPLACED)
            continue;
        /// A placeholder that got no contents is not left behind.
        if (created && result == UpdateResult::NOTHING_WRITTEN)
            removePlaceholder(file.get(), path);
        return;
    }
    throw Exception(
        ErrorCodes::CANNOT_OPEN_FILE, "Credential cache file {} was replaced {} times while waiting for its lock", path, MAX_OPEN_ATTEMPTS);
}

bool appendToExistingFile(const String & name, const CredentialCacheAppend & select)
{
    checkFileName(name);
    const String path = resolveSymbolicLinks(name);
    const FileLockDeadline deadline = getFileLockDeadline();
    InProcessFileLock process_lock(path, deadline);

    for (size_t attempt = 0; attempt < MAX_OPEN_ATTEMPTS; ++attempt)
    {
        /// A missing cache is not created and the path is not touched: `kinit` of MIT may publish a new cache there.
        FileDescriptor file(::open(path.c_str(), O_RDWR | O_NONBLOCK | O_NOFOLLOW | O_CLOEXEC));
        if (file.get() < 0)
        {
            if (errno == ENOENT)
                return false;
            ErrnoException::throwFromPath(ErrorCodes::CANNOT_OPEN_FILE, path, "Cannot open the credential cache file {} for writing", path);
        }
        checkOpenedFile(file.get(), path);
        lockFile(file.get(), F_WRLCK, path, deadline);
        if (!isStillAtPath(file.get(), path))
            continue;

        String old_data = readLockedFile(file.get(), path);
        SCOPE_EXIT(OPENSSL_cleanse(old_data.data(), old_data.size()));
        size_t old_entry_count = 0;
        const std::optional<CredentialCacheContents> contents = parseFile(old_data, path, &old_entry_count);
        /// An empty file is a missing cache.
        if (!contents)
            return false;
        if (!appendCredentials(file.get(), path, old_data, old_entry_count, select(*contents)))
            return false;
        if (isStillAtPath(file.get(), path))
            return true;
    }
    throw Exception(
        ErrorCodes::CANNOT_OPEN_FILE, "Credential cache file {} was replaced {} times while waiting for its lock", path, MAX_OPEN_ATTEMPTS);
}

}

const Credential * CredentialCacheContents::findCredential(const PrincipalName & server, const PrincipalName * client) const
{
    const Credential * best = nullptr;
    for (const auto & credential : credentials)
    {
        if (credential.is_user_to_user || !(credential.server == server) || (client && !(credential.client == *client)))
            continue;
        /// Stores append, so the later of two entries issued at the same time was stored last.
        auto issued = [](const Credential & entry) { return entry.start_time ? entry.start_time : entry.auth_time; };
        if (!best || issued(credential) >= issued(*best))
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
    auto same_name = [&](const Credential & existing)
    {
        return existing.is_user_to_user == credential.is_user_to_user && existing.client == credential.client
            && existing.server == credential.server;
    };
    auto first = std::find_if(credentials.begin(), credentials.end(), same_name);
    if (first == credentials.end())
    {
        credentials.push_back(std::move(credential));
        return;
    }
    /// The first one keeps its place, the duplicates after it are removed.
    credentials.erase(std::remove_if(first + 1, credentials.end(), same_name), credentials.end());
    *first = std::move(credential);
}

bool CredentialCacheContents::addOrReplaceIfNotOlder(Credential credential)
{
    auto issued = [](const Credential & c) { return c.start_time ? c.start_time : c.auth_time; };
    for (auto & existing : credentials)
    {
        /// A user to user ticket and an ordinary one for the same server are different entries.
        if (existing.is_user_to_user == credential.is_user_to_user && existing.client == credential.client
            && existing.server == credential.server)
        {
            if (issued(credential) < issued(existing))
                return false;
            existing = std::move(credential);
            return true;
        }
    }
    credentials.push_back(std::move(credential));
    return true;
}

bool CredentialCacheContents::containsExactly(const Credential & credential) const
{
    String bytes;
    SCOPE_EXIT(OPENSSL_cleanse(bytes.data(), bytes.size()));
    writeCredential(bytes, credential);
    String other;
    SCOPE_EXIT(OPENSSL_cleanse(other.data(), other.size()));
    for (const auto & existing : credentials)
    {
        OPENSSL_cleanse(other.data(), other.size());
        other.clear();
        writeCredential(other, existing);
        if (other == bytes)
            return true;
    }
    return false;
}

void CredentialCacheContents::removeExpired(Int64 now)
{
    /// User to user tickets are not ours, other readers of the cache decide about them.
    std::erase_if(credentials, [now](const Credential & credential) { return !credential.is_user_to_user && credential.end_time <= now; });
}

namespace
{

CredentialCacheContents parseWithEntryCount(std::string_view bytes, size_t & entry_count)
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

    CredentialCacheContents contents;
    if (version == 4)
    {
        /// Tagged header fields; all are ignored, including the time offset of the KDC, but kept for a rewrite.
        UInt16 fields_size = reader.readUInt16();
        contents.header_fields = String(bytes.substr(reader.getPosition(), std::min<size_t>(fields_size, reader.remaining())));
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

    contents.default_principal = readPrincipal(reader);

    /// There is no count of credentials, they last until the end of the data.
    size_t entries = 0;
    for (; !reader.atEnd(); ++entries)
    {
        if (entries >= MAX_CACHE_ENTRIES)
            throw Exception(ErrorCodes::INCORRECT_DATA, "Malformed credential cache: more than {} entries", MAX_CACHE_ENTRIES);
        Credential credential;
        const size_t begin = reader.getPosition();
        if (readCredential(reader, version, credential))
            contents.credentials.push_back(std::move(credential));
        else if (version == 4)
            /// A configuration entry is kept as it is, for MIT tools that share the cache. The version 3 entries
            /// have another layout and are dropped, because the cache is written in the version 4.
            contents.configuration_entries.emplace_back(bytes.substr(begin, reader.getPosition() - begin));
    }
    entry_count = entries;
    return contents;
}

}

CredentialCacheContents parseCredentialCache(std::string_view bytes)
{
    size_t entry_count = 0;
    return parseWithEntryCount(bytes, entry_count);
}

String serializeCredentialCache(const CredentialCacheContents & contents)
{
    /// The reader refuses more.
    const size_t entries = contents.credentials.size() + contents.configuration_entries.size();
    if (entries > MAX_CACHE_ENTRIES)
        throw Exception(
            ErrorCodes::TOO_LARGE_SIZE_COMPRESSED, "Credential cache of {} entries would have more than {} entries",
            entries, MAX_CACHE_ENTRIES);
    if (contents.header_fields.size() > std::numeric_limits<UInt16>::max())
        throw Exception(ErrorCodes::INCORRECT_DATA, "Credential cache header fields of {} bytes do not fit", contents.header_fields.size());

    String out;
    /// The session keys written so far are wiped if a later entry throws.
    bool complete = false;
    SCOPE_EXIT({
        if (!complete)
            OPENSSL_cleanse(out.data(), out.size());
    });
    out.push_back(5);
    out.push_back(4);
    /// The header fields as they were read.
    writeUInt16(out, static_cast<UInt16>(contents.header_fields.size()));
    out.append(contents.header_fields);
    writePrincipal(out, contents.default_principal);
    for (const auto & entry : contents.configuration_entries)
        out.append(entry);

    for (const auto & credential : contents.credentials)
        writeCredential(out, credential);
    complete = true;
    return out;
}

bool isKeytabLoginCacheName(std::string_view name)
{
    return name.starts_with(KEYTAB_LOGIN_CACHE_PREFIX);
}

namespace
{

/// A name from a source that users or administrators set must not reach the private caches of keytab logins, so that
/// a connection without a principal never uses the tickets of a login.
String checkUserFacingName(String name, std::string_view source, KeytabLoginCache keytab_login_cache)
{
    if (isKeytabLoginCacheName(name) && keytab_login_cache == KeytabLoginCache::REFUSE)
        throw Exception(ErrorCodes::KERBEROS_ERROR,
            "The credential cache name {} of {} is reserved for the keytab logins of ClickHouse", name, source);
    return name;
}

/// `KRB5CCNAME` if it is set, also if it is empty, as MIT `krb5_cc_default_name` uses it then.
std::optional<String> getEnvironmentCacheName()
{
    const char * from_environment = clickhouseGetEnv("KRB5CCNAME");
    if (!from_environment)
        return std::nullopt;
    if (!*from_environment)
        throw Exception(ErrorCodes::KERBEROS_ERROR, "The environment variable KRB5CCNAME is set but empty");
    /// Literal, as in MIT, which expands only the value of `default_ccache_name`.
    return checkUserFacingName(from_environment, "the environment variable KRB5CCNAME", KeytabLoginCache::REFUSE);
}

}

String resolveCredentialCacheName(std::string_view explicit_name, std::string_view configured_default)
{
    if (!explicit_name.empty())
        return checkUserFacingName(String(explicit_name), "the configuration", KeytabLoginCache::REFUSE);
    if (auto from_environment = getEnvironmentCacheName())
        return std::move(*from_environment);
    if (!configured_default.empty())
        return checkUserFacingName(expandTokens(configured_default), "default_ccache_name", KeytabLoginCache::REFUSE);
    return expandTokens("FILE:/tmp/krb5cc_%{uid}");
}

String resolveCredentialCacheName(std::string_view explicit_name, const Config & config, KeytabLoginCache keytab_login_cache)
{
    /// `default_ccache_name` is expanded only when it is used: an unsupported token in it must not break a name that
    /// has priority over it.
    if (!explicit_name.empty())
        return checkUserFacingName(String(explicit_name), "the configuration", keytab_login_cache);
    if (auto from_environment = getEnvironmentCacheName())
        return std::move(*from_environment);
    if (config.getString({"libdefaults", "default_ccache_name"}))
    {
        /// Expanded once, by `Config`, as MIT `k5_expand_path_tokens` does.
        String configured = config.getDefaultCredentialCacheName();
        if (configured.empty())
            throw Exception(ErrorCodes::KERBEROS_ERROR, "default_ccache_name of krb5.conf is empty");
        return checkUserFacingName(std::move(configured), "default_ccache_name", KeytabLoginCache::REFUSE);
    }
    return expandTokens("FILE:/tmp/krb5cc_%{uid}");
}

std::optional<CredentialCacheContents> loadCredentialCache(const String & name)
{
    SplitName split = splitName(name);
    if (split.is_file)
        return loadFromFile(String(split.residual));

    auto cache = findInMemory(name, false);
    if (!cache)
        return std::nullopt;
    std::lock_guard lock(cache->mutex);
    return cache->contents;
}

namespace
{

void updateCache(const String & name, const CredentialCacheUpdate & update, UpdateKind kind)
{
    SplitName split = splitName(name);
    if (split.is_file)
    {
        updateFile(String(split.residual), update, kind);
        return;
    }

    auto cache = findInMemory(name, true);
    std::lock_guard lock(cache->mutex);
    std::optional<CredentialCacheContents> & old_contents = cache->contents;
    std::optional<CredentialCacheContents> contents = old_contents;
    if (!update(contents))
        return;
    if (!contents)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Update of the credential cache {} left no contents to write", name);
    const PreparedUpdate prepared = prepareUpdate(old_contents, *contents, kind);
    if (prepared.initialization)
    {
        old_contents = std::move(contents);
        return;
    }
    for (const auto & credential : prepared.appended)
        old_contents->credentials.push_back(credential);
}

}

void updateCredentialCache(const String & name, const CredentialCacheUpdate & update)
{
    updateCache(name, update, UpdateKind::INITIALIZE_OR_STORE);
}

bool appendToCredentialCache(const String & name, const CredentialCacheAppend & select)
{
    SplitName split = splitName(name);
    if (split.is_file)
        return appendToExistingFile(String(split.residual), select);

    auto cache = findInMemory(name, false);
    if (!cache)
        return false;
    std::lock_guard lock(cache->mutex);
    if (!cache->contents)
        return false;
    VectorWithMemoryTracking<Credential> appended = select(*cache->contents);
    if (appended.empty())
        return false;
    /// Nobody else reads a cache in memory and no format has to be kept, so it does not grow: expired tickets go, and
    /// so do the entries of the same names that were not issued after the new ones.
    const Int64 now = currentTime().seconds;
    auto issued = [](const Credential & credential) { return credential.start_time ? credential.start_time : credential.auth_time; };
    auto & credentials = cache->contents->credentials;
    auto is_dropped = [&](const Credential & existing)
    {
        if (existing.is_user_to_user)
            return false;
        if (existing.end_time <= now)
            return true;
        return std::ranges::any_of(appended, [&](const Credential & credential)
        {
            return !credential.is_user_to_user && existing.client == credential.client && existing.server == credential.server
                && issued(existing) <= issued(credential);
        });
    };
    /// Checked before anything is dropped, so that a refused append leaves the cache as it was.
    const size_t kept = credentials.size() - static_cast<size_t>(std::ranges::count_if(credentials, is_dropped));
    checkCacheLimits(0, kept + cache->contents->configuration_entries.size() + appended.size());
    credentials.reserve(std::max(credentials.size(), kept + appended.size()));
    std::erase_if(credentials, is_dropped);
    for (auto & credential : appended)
        credentials.push_back(std::move(credential));
    return true;
}

void storeCredentialCache(const String & name, const CredentialCacheContents & contents)
{
    updateCache(
        name,
        [&](std::optional<CredentialCacheContents> & current)
        {
            current = contents;
            return true;
        },
        UpdateKind::REPLACE);
}

}
