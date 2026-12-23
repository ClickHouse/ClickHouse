#include <Common/Kerberos/GSSReplayCache.h>

#include <Common/Exception.h>
#include <Common/Kerberos/Config.h>
#include <Common/Kerberos/Crypto.h>
#include <Common/Kerberos/FileLock.h>
#include <Common/Kerberos/Messages.h>
#include <Common/Kerberos/Types.h>
#include <Common/SipHash.h>
#include <IO/PlatformFileIO.h>
#include <base/clickhouseGetEnv.h>
#include <base/errnoToString.h>
#include <base/scope_guard.h>
#include <base/unaligned.h>

#include <algorithm>
#include <cerrno>
#include <cstring>
#include <limits>
#include <optional>

#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int KERBEROS_ERROR;
}

namespace Kerberos
{

namespace
{

/// The constants of MIT `rc_file2.c`.
constexpr size_t SEED_SIZE = 16;
constexpr size_t TAG_SIZE = 12;
constexpr size_t RECORD_SIZE = TAG_SIZE + 4;
constexpr Int64 FIRST_TABLE_RECORDS = 1023;
constexpr Int64 MAX_FILE_SIZE = std::numeric_limits<Int32>::max();

/// The directory of `dfl` when neither `KRB5RCACHEDIR` nor `TMPDIR` is set, `RCTMPDIR` of MIT.
constexpr std::string_view DEFAULT_DIRECTORY = "/var/tmp";

/// The next table after the one at `offset`, as MIT `next_table`. `offset` is -1 before the first table.
void nextTable(Int64 & offset, Int64 & records, const String & path)
{
    if (-1 == offset)
    {
        offset = SEED_SIZE;
        records = FIRST_TABLE_RECORDS;
    }
    else if (static_cast<Int64>(SEED_SIZE) == offset)
    {
        offset += records * RECORD_SIZE;
        records = (FIRST_TABLE_RECORDS + 1) * 2;
    }
    else
    {
        offset += records * RECORD_SIZE;
        records *= 2;
    }

    /// MIT returns `EOVERFLOW`: the file may not grow beyond 2 GiB.
    if (records > MAX_FILE_SIZE / static_cast<Int64>(RECORD_SIZE) || offset > MAX_FILE_SIZE - records * static_cast<Int64>(RECORD_SIZE))
        throw Exception(ErrorCodes::KERBEROS_ERROR, "The Kerberos replay cache file {} is full, the authenticator is refused", path);
}

/// Reads up to `size` bytes at `offset`, fewer only at the end of the file. Returns the number of bytes read.
size_t readAt(int fd, char * data, size_t size, off_t offset, const String & path)
{
    size_t done = 0;
    while (done < size)
    {
        ssize_t result = ::pread(fd, data + done, size - done, offset + static_cast<off_t>(done));
        if (result < 0 && EINTR == errno)
            continue;
        if (result < 0)
            throw Exception(ErrorCodes::KERBEROS_ERROR, "Cannot read the Kerberos replay cache file {}: {}", path, errnoToString());
        if (0 == result)
            break;
        done += static_cast<size_t>(result);
    }
    return done;
}

void writeAt(int fd, const char * data, size_t size, off_t offset, const String & path)
{
    while (size > 0)
    {
        ssize_t result = ::pwrite(fd, data, size, offset);
        if (result < 0 && EINTR == errno)
            continue;
        if (result <= 0)
            throw Exception(ErrorCodes::KERBEROS_ERROR, "Cannot write the Kerberos replay cache file {}: {}", path, errnoToString());
        data += result;
        size -= static_cast<size_t>(result);
        offset += result;
    }
}

void writeRecord(int fd, Int64 offset, const char * tag, UInt32 now, const String & path)
{
    char record[RECORD_SIZE];
    memcpy(record, tag, TAG_SIZE);
    unalignedStoreBigEndian<UInt32>(record + TAG_SIZE, now);
    writeAt(fd, record, RECORD_SIZE, static_cast<off_t>(offset), path);
}

void unlockWholeFile(int fd)
{
    struct flock lock{};
    lock.l_type = F_UNLCK;
    lock.l_whence = SEEK_SET;
#if defined(F_OFD_SETLK)
    [[maybe_unused]] const int result = ::fcntl(fd, F_OFD_SETLK, &lock);
#else
    [[maybe_unused]] const int result = ::fcntl(fd, F_SETLK, &lock);
#endif
}

void syncDirectoryOf(const String & path)
{
    const size_t slash = path.rfind('/');
    const String directory = String::npos == slash ? "." : (0 == slash ? "/" : path.substr(0, slash));
    const int fd = platformOpenDirectory(directory);
    if (fd < 0)
        throw Exception(ErrorCodes::KERBEROS_ERROR, "Cannot open the directory {} of the Kerberos replay cache: {}", directory, errnoToString());
    const int sync_result = platformFDataSync(fd);
    const int sync_errno = errno;
    const int close_result = ::close(fd);
    if (0 != sync_result || 0 != close_result)
        throw Exception(
            ErrorCodes::KERBEROS_ERROR,
            "Cannot sync the directory {} of the Kerberos replay cache: {}",
            directory,
            errnoToString(0 != sync_result ? sync_errno : errno));
}

/// Only on the path of an exception, which already refuses the authenticator.
void closeDescriptor(int fd)
{
    [[maybe_unused]] const int result = ::close(fd);
}

}

GSSReplayCache::GSSReplayCache()
    : type(Type::Default)
{
}

GSSReplayCache::GSSReplayCache(String path_)
    : type(Type::File)
    , path(std::move(path_))
{
    if (path.empty())
        throw Exception(ErrorCodes::KERBEROS_ERROR, "The file name of the Kerberos replay cache `file2:` is empty");
}

std::shared_ptr<GSSReplayCache> GSSReplayCache::resolve(std::string_view name, std::string_view setting)
{
    const size_t colon = name.find(':');
    if (std::string_view::npos == colon)
        throw Exception(
            ErrorCodes::KERBEROS_ERROR, "Invalid Kerberos replay cache name '{}' in {}: expected `type:residual`", name, setting);
    const std::string_view type_name = name.substr(0, colon);
    const std::string_view residual = name.substr(colon + 1);
    if ("dfl" == type_name)
        return std::make_shared<GSSReplayCache>();
    if ("file2" == type_name)
        return std::make_shared<GSSReplayCache>(String(residual));
    if ("none" == type_name)
        throw Exception(
            ErrorCodes::KERBEROS_ERROR,
            "The Kerberos replay cache `none` of {} disables replay detection, so the authentication is refused",
            setting);
    throw Exception(
        ErrorCodes::KERBEROS_ERROR,
        "Unsupported Kerberos replay cache type `{}` in {}: `dfl` and `file2` are supported",
        type_name,
        setting);
}

std::shared_ptr<GSSReplayCache> GSSReplayCache::resolveDefault(const Config & config)
{
    if (const char * name = clickhouseGetEnv("KRB5RCACHENAME"))
        return resolve(name, "the environment variable `KRB5RCACHENAME`");
    if (const char * type_name = clickhouseGetEnv("KRB5RCACHETYPE"))
        return resolve(String(type_name) + ":", "the environment variable `KRB5RCACHETYPE`");
    if (auto name = config.getDefaultReplayCacheName())
        return resolve(*name, "`default_rcache_name` of the Kerberos configuration");
    return std::make_shared<GSSReplayCache>();
}

String GSSReplayCache::getPath() const
{
    if (Type::File == type)
        return path;
    const char * directory = clickhouseGetEnv("KRB5RCACHEDIR");
    if (!directory)
        directory = clickhouseGetEnv("TMPDIR");
    const std::string_view directory_view = directory ? std::string_view(directory) : DEFAULT_DIRECTORY;
    return fmt::format("{}/krb5_{}.rcache2", directory_view, ::geteuid());
}

UInt64 GSSReplayCache::sipHash(std::string_view data, const UInt8 * seed)
{
    SipHash hash(unalignedLoadLittleEndian<UInt64>(seed), unalignedLoadLittleEndian<UInt64>(seed + 8));
    hash.update(data.data(), data.size());
    return hash.get64();
}

void GSSReplayCache::record(Int32 encryption_type, std::string_view authenticator_ciphertext, Int64 authenticator_time, UInt32 clock_skew) const
{
    /// MIT `k5_rc_tag_from_ciphertext`: the integrity tag at the end of the ciphertext. It covers a fresh random
    /// confounder, so two authenticators never share it, and the ciphertext was already decrypted and verified.
    const size_t checksum_size = checksumSize(encryption_type);
    if (authenticator_ciphertext.size() < checksum_size)
        throw Exception(ErrorCodes::KERBEROS_ERROR, "The authenticator ciphertext is shorter than its checksum");
    const std::string_view tag = authenticator_ciphertext.substr(authenticator_ciphertext.size() - checksum_size);

    /// MIT lets a slot be reused when `now > stamp + clockskew`, where `stamp` is the time of the store. But the
    /// authenticator accepted at `stamp` may have a time up to `stamp + clockskew`, so it passes the time check until
    /// `stamp + 2 * clockskew`. We reuse slots only after that; the choice of a slot is local to one store, so the file
    /// stays compatible, but an MIT process may still overwrite a record that we would keep.
    const UInt64 reuse_after = 2 * static_cast<UInt64>(clock_skew);

    /// The path the descriptor really refers to: the in-process lock and the directory sync use it. `dfl` does not
    /// follow a link, so its path is the file.
    const String file = Type::Default == type ? getPath() : resolveSymbolicLinks(getPath());

    /// Without open file description locks the lock belongs to the process, and closing any descriptor of the file
    /// releases it: the threads of this process are serialised from before the open to after the close.
    std::optional<InProcessFileLock> in_process_lock;
    if (!hasOpenFileDescriptionLocks())
        in_process_lock.emplace(file);

    int flags = O_CREAT | O_RDWR | O_CLOEXEC;
    /// MIT `dfl` refuses a link: the directory is usually shared, like `/var/tmp`.
    if (Type::Default == type)
        flags |= O_NOFOLLOW;
    int fd = ::open(file.c_str(), flags, 0600);
    if (fd < 0)
        throw Exception(ErrorCodes::KERBEROS_ERROR, "Cannot open the Kerberos replay cache file {}: {}", file, errnoToString());
    SCOPE_EXIT(
    {
        if (fd >= 0)
            closeDescriptor(fd);
    });

    struct stat status{};
    if (0 != ::fstat(fd, &status))
        throw Exception(ErrorCodes::KERBEROS_ERROR, "Cannot stat the Kerberos replay cache file {}: {}", file, errnoToString());
    /// MIT does not check the kind of a `file2` file; a pipe or a device would block or lose the records.
    if (!S_ISREG(status.st_mode))
        throw Exception(ErrorCodes::KERBEROS_ERROR, "The Kerberos replay cache file {} is not a regular file", file);
    /// MIT `dfl`: another user may have created the file in the shared directory.
    if (Type::Default == type && status.st_uid != ::geteuid())
        throw Exception(ErrorCodes::KERBEROS_ERROR, "The Kerberos replay cache file {} is not owned by uid {}", file, ::geteuid());

    lockWholeFile(fd, F_WRLCK, file, "replay cache file");
    bool locked = true;
    SCOPE_EXIT(
    {
        if (locked)
            unlockWholeFile(fd);
    });

    /// The time of the acceptor was checked before the lock was taken, and the wait for it can be long: a duplicate
    /// that waited while another writer reused the slot of the original must not pass. So the time is checked again
    /// with the clock sample that decides which slots may be reused.
    const Int64 now = currentTime().seconds;
    if (authenticator_time - now > clock_skew || now - authenticator_time > clock_skew)
        throw Exception(
            ErrorCodes::KERBEROS_ERROR,
            "{}: the authenticator time is {} seconds since the epoch, the time here is {}, the allowed skew is {} seconds",
            errorCodeText(ErrorCode::KRB_AP_ERR_SKEW),
            authenticator_time,
            now,
            clock_skew);
    /// The file stores 32 bit unsigned times, and zero means an empty slot.
    if (now <= 0 || now > std::numeric_limits<UInt32>::max())
        throw Exception(ErrorCodes::KERBEROS_ERROR, "The time {} cannot be stored in the Kerberos replay cache", now);

    storeLocked(fd, file, tag, static_cast<UInt32>(now), static_cast<UInt32>(std::min<UInt64>(reuse_after, std::numeric_limits<UInt32>::max())));

    /// The directory entry of a new file must survive a power loss too, or the synced record is lost with it. Every
    /// store syncs it under the lock, which costs one more sync per authentication: the writer that created the file
    /// may have been an MIT process, which does not sync.
    syncDirectoryOf(file);

    locked = false;
    unlockWholeFile(fd);
    const int result = ::close(fd);
    fd = -1;
    if (0 != result)
        throw Exception(ErrorCodes::KERBEROS_ERROR, "Cannot close the Kerberos replay cache file {}: {}", file, errnoToString());
}

void GSSReplayCache::store(int fd, const String & path, std::string_view tag, UInt32 now, UInt32 reuse_after)
{
    lockWholeFile(fd, F_WRLCK, path, "replay cache file");
    SCOPE_EXIT(unlockWholeFile(fd));
    storeLocked(fd, path, tag, now, reuse_after);
}

void GSSReplayCache::storeLocked(int fd, const String & path, std::string_view tag, UInt32 now, UInt32 reuse_after)
{
    /// MIT `k5_rcfile2_store`: a shorter tag is padded with zeros, a longer one is truncated.
    char padded_tag[TAG_SIZE] = {};
    memcpy(padded_tag, tag.data(), std::min(tag.size(), TAG_SIZE));

    /// Every writer of the format writes the seed and whole records, so another length is a store that was cut off or
    /// damage. MIT continues on such a file (it writes a new seed after a short one and ignores a partial record,
    /// so records can be missed); we refuse instead. An empty file is new.
    struct stat status{};
    if (0 != ::fstat(fd, &status))
        throw Exception(ErrorCodes::KERBEROS_ERROR, "Cannot stat the Kerberos replay cache file {}: {}", path, errnoToString());
    const Int64 file_size = status.st_size;
    if ((0 != file_size && file_size < static_cast<Int64>(SEED_SIZE)) || 0 != (file_size % static_cast<Int64>(RECORD_SIZE)))
        throw Exception(
            ErrorCodes::KERBEROS_ERROR,
            "The Kerberos replay cache file {} is damaged: its size {} is not a seed and whole records, remove it",
            path,
            file_size);

    UInt8 seed[SEED_SIZE];
    if (0 == file_size)
    {
        const String new_seed = randomBytes(SEED_SIZE);
        writeAt(fd, new_seed.data(), SEED_SIZE, 0, path);
        memcpy(seed, new_seed.data(), SEED_SIZE);
    }
    else if (SEED_SIZE != readAt(fd, reinterpret_cast<char *>(seed), SEED_SIZE, 0, path))
        throw Exception(ErrorCodes::KERBEROS_ERROR, "The Kerberos replay cache file {} became shorter while it was locked", path);

    const std::string_view tag_view(padded_tag, TAG_SIZE);
    Int64 table_offset = -1;
    Int64 table_records = 0;
    Int64 available_offset = -1;
    while (true)
    {
        nextTable(table_offset, table_records, path);
        const Int64 index = static_cast<Int64>(sipHash(tag_view, seed) % static_cast<UInt64>(table_records));
        const Int64 record_offset = table_offset + index * static_cast<Int64>(RECORD_SIZE);

        /// The two adjacent records at the slot. Bytes past the end of the file are records that do not exist yet.
        char records[2 * RECORD_SIZE];
        const size_t records_read = readAt(fd, records, sizeof(records), static_cast<off_t>(record_offset), path) / RECORD_SIZE;
        const UInt32 first_stamp = records_read >= 1 ? unalignedLoadBigEndian<UInt32>(records + TAG_SIZE) : 0;
        const UInt32 second_stamp = records_read >= 2 ? unalignedLoadBigEndian<UInt32>(records + RECORD_SIZE + TAG_SIZE) : 0;

        if ((0 != first_stamp && 0 == memcmp(records, padded_tag, TAG_SIZE))
            || (0 != second_stamp && 0 == memcmp(records + RECORD_SIZE, padded_tag, TAG_SIZE)))
            throw Exception(ErrorCodes::KERBEROS_ERROR, "{}: the authenticator was already used", errorCodeText(ErrorCode::KRB_AP_ERR_REPEAT));

        /// The first slot that may be written: empty, past the end of the file, or old enough. Unlike MIT, the sum does
        /// not wrap around in 32 bits.
        auto is_reusable = [&](UInt32 stamp) { return 0 == stamp || static_cast<UInt64>(now) > static_cast<UInt64>(stamp) + reuse_after; };
        if (-1 == available_offset)
        {
            if (records_read < 1 || is_reusable(first_stamp))
                available_offset = record_offset;
            else if (records_read < 2 || is_reusable(second_stamp))
                available_offset = record_offset + static_cast<Int64>(RECORD_SIZE);
        }

        /// An empty slot or the end of the file ends the search: the tag would have been stored there.
        if (records_read < 2 || 0 == first_stamp || 0 == second_stamp)
        {
            writeRecord(fd, available_offset, padded_tag, now, path);
            /// Stricter than MIT, which does not sync: the record survives a power loss once the authenticator is accepted.
            if (0 != platformFDataSync(fd))
                throw Exception(ErrorCodes::KERBEROS_ERROR, "Cannot sync the Kerberos replay cache file {}: {}", path, errnoToString());
            return;
        }

        /// The next table is probed with another key.
        ++seed[0];
    }
}

}

}
