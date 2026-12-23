#include <Common/Kerberos/GSSReplayCache.h>

#include <Common/ErrnoException.h>
#include <Common/Exception.h>
#include <Common/Kerberos/Messages.h>
#include <Common/OpenSSLHelpers.h>
#include <Common/atomicRename.h>
#include <Common/logger_useful.h>
#include <base/unaligned.h>

#include <algorithm>
#include <cerrno>
#include <cstring>
#include <filesystem>

#include <fcntl.h>
#include <sys/file.h>
#include <sys/stat.h>
#include <unistd.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int CANNOT_FSTAT;
    extern const int CANNOT_FSYNC;
    extern const int CANNOT_OPEN_FILE;
    extern const int CANNOT_READ_FROM_FILE_DESCRIPTOR;
    extern const int CANNOT_TRUNCATE_FILE;
    extern const int CANNOT_WRITE_TO_FILE_DESCRIPTOR;
    extern const int CORRUPTED_DATA;
    extern const int KERBEROS_ERROR;
    extern const int LOGICAL_ERROR;
}

namespace Kerberos
{

namespace
{

/// The file is a header and records, all integers little endian:
/// header: magic (8 bytes), format version (UInt32), record size (UInt32), `removed_before` (Int64);
/// record: SHA-256 of the authenticator ciphertext (32 bytes), authenticator time in seconds since the epoch (Int64).
constexpr char MAGIC[8] = {'C', 'H', 'K', 'R', 'B', '5', 'R', 'C'};
constexpr UInt32 FORMAT_VERSION = 1;
constexpr size_t HEADER_SIZE = 24;
constexpr size_t DIGEST_SIZE = 32;
constexpr size_t RECORD_SIZE = DIGEST_SIZE + 8;
/// The file is not rewritten while it has fewer records than this, so that a small cache is not rewritten often.
constexpr size_t COMPACTION_MIN_RECORDS = 4096;
/// Records are read and written in chunks of this many.
constexpr size_t RECORDS_PER_CHUNK = 4096;
/// 0000-01-01T00:00:00Z and 9999-12-31T23:59:59Z, the range of a decoded `KerberosTime`.
constexpr Int64 MIN_TIME = -62167219200;
constexpr Int64 MAX_TIME = 253402300799;

/// A failed `close` of a descriptor that was only read or already synced loses nothing.
void closeDescriptor(int fd)
{
    [[maybe_unused]] const int result = ::close(fd);
}

class Descriptor
{
public:
    explicit Descriptor(int fd_) : fd(fd_) {}
    ~Descriptor()
    {
        if (fd >= 0)
            closeDescriptor(fd);
    }
    Descriptor(const Descriptor &) = delete;
    Descriptor & operator=(const Descriptor &) = delete;
    Descriptor(Descriptor && other) noexcept : fd(other.release()) {}
    Descriptor & operator=(Descriptor && other) noexcept
    {
        if (this != &other)
        {
            if (fd >= 0)
                closeDescriptor(fd);
            fd = other.release();
        }
        return *this;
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

void writeAll(int fd, const char * data, size_t size, off_t offset, const String & path)
{
    while (size > 0)
    {
        ssize_t written = ::pwrite(fd, data, size, offset);
        if (written < 0 && EINTR == errno)
            continue;
        if (written <= 0)
            ErrnoException::throwFromPath(
                ErrorCodes::CANNOT_WRITE_TO_FILE_DESCRIPTOR, path, "Cannot write the Kerberos replay cache file {}", path);
        data += written;
        size -= static_cast<size_t>(written);
        offset += written;
    }
}

void readAll(int fd, char * data, size_t size, off_t offset, const String & path)
{
    while (size > 0)
    {
        ssize_t read = ::pread(fd, data, size, offset);
        if (read < 0 && EINTR == errno)
            continue;
        if (read < 0)
            ErrnoException::throwFromPath(
                ErrorCodes::CANNOT_READ_FROM_FILE_DESCRIPTOR, path, "Cannot read the Kerberos replay cache file {}", path);
        if (read == 0)
            throw Exception(ErrorCodes::CORRUPTED_DATA, "The Kerberos replay cache file {} became shorter while it was read", path);
        data += read;
        size -= static_cast<size_t>(read);
        offset += read;
    }
}

void syncData(int fd, const String & path)
{
#if defined(OS_LINUX)
    const int result = ::fdatasync(fd);
#else
    const int result = ::fsync(fd);
#endif
    if (result != 0)
        ErrnoException::throwFromPath(ErrorCodes::CANNOT_FSYNC, path, "Cannot sync the Kerberos replay cache file {}", path);
}

/// Makes a rename or a creation in the directory of `path` durable.
void syncDirectory(const String & path)
{
    String directory = std::filesystem::path(path).parent_path().string();
    if (directory.empty())
        directory = ".";
    Descriptor file(::open(directory.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC));
    if (file.get() < 0)
        ErrnoException::throwFromPath(
            ErrorCodes::CANNOT_OPEN_FILE, directory, "Cannot open the directory {} of the Kerberos replay cache file", directory);
    if (::fsync(file.get()) != 0)
        ErrnoException::throwFromPath(
            ErrorCodes::CANNOT_FSYNC, directory, "Cannot sync the directory {} of the Kerberos replay cache file", directory);
}

/// The lock belongs to the open file description, so it also excludes a second cache object of this process.
void lockFile(int fd, const String & path)
{
    if (::flock(fd, LOCK_EX | LOCK_NB) == 0)
        return;
    if (EWOULDBLOCK == errno)
        throw Exception(
            ErrorCodes::KERBEROS_ERROR,
            "The Kerberos replay cache file {} is used by another process or another replay cache of this process",
            path);
    ErrnoException::throwFromPath(ErrorCodes::CANNOT_OPEN_FILE, path, "Cannot lock the Kerberos replay cache file {}", path);
}

void serializeHeader(char * out, Int64 removed_before)
{
    std::memcpy(out, MAGIC, sizeof(MAGIC));
    unalignedStoreLittleEndian<UInt32>(out + 8, FORMAT_VERSION);
    unalignedStoreLittleEndian<UInt32>(out + 12, static_cast<UInt32>(RECORD_SIZE));
    unalignedStoreLittleEndian<Int64>(out + 16, removed_before);
}

/// Opens the file `path.tmp`, locked first and then truncated, with mode 0600 (less if the umask says so), so that a
/// second user of the file never truncates it under the one that holds the lock. The locked file must still be the
/// one at `path.tmp`: a user that opened it before another user renamed it to `path` would otherwise truncate the
/// published cache. The rename happens under the lock, so once the check passes the file stays ours.
Descriptor createTemporaryFile(const String & temporary_path)
{
    Descriptor file(-1);
    for (size_t attempt = 0;; ++attempt)
    {
        file = Descriptor(::open(temporary_path.c_str(), O_RDWR | O_CREAT | O_CLOEXEC | O_NOFOLLOW, 0600));
        if (file.get() < 0)
            ErrnoException::throwFromPath(
                ErrorCodes::CANNOT_OPEN_FILE, temporary_path, "Cannot create the Kerberos replay cache file {}", temporary_path);
        lockFile(file.get(), temporary_path);
        struct stat status;
        if (::fstat(file.get(), &status) != 0)
            ErrnoException::throwFromPath(
                ErrorCodes::CANNOT_FSTAT, temporary_path, "Cannot stat the Kerberos replay cache file {}", temporary_path);
        struct stat at_path;
        if (::lstat(temporary_path.c_str(), &at_path) == 0 && at_path.st_dev == status.st_dev && at_path.st_ino == status.st_ino)
            break;
        if (attempt >= 16)
            throw Exception(ErrorCodes::KERBEROS_ERROR, "The Kerberos replay cache file {} keeps being replaced", temporary_path);
    }
    if (::ftruncate(file.get(), 0) != 0)
        ErrnoException::throwFromPath(
            ErrorCodes::CANNOT_TRUNCATE_FILE, temporary_path, "Cannot truncate the Kerberos replay cache file {}", temporary_path);
    return file;
}

/// Creates an empty cache file: a header written under a temporary name, synced and renamed, so that a crash never
/// leaves a short file at `path`. Never replaces an existing file.
void createFile(const String & path)
{
    const String temporary_path = path + ".tmp";
    Descriptor file = createTemporaryFile(temporary_path);
    char header[HEADER_SIZE];
    serializeHeader(header, std::numeric_limits<Int64>::min());
    writeAll(file.get(), header, HEADER_SIZE, 0, temporary_path);
    syncData(file.get(), temporary_path);
    renameNoReplace(temporary_path, path);
    syncDirectory(path);
}

}

GSSReplayCache::GSSReplayCache(size_t max_entries_)
    : max_entries(max_entries_)
{
    if (max_entries == 0)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The Kerberos replay cache must allow at least one entry");
}

GSSReplayCache::GSSReplayCache(String path_, size_t max_entries_)
    : path(std::move(path_))
    , max_entries(max_entries_)
{
    if (max_entries == 0)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The Kerberos replay cache must allow at least one entry");
    if (path.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The path of the Kerberos replay cache file is empty");
}

GSSReplayCache::~GSSReplayCache()
{
    if (fd >= 0)
        closeDescriptor(fd);
}

namespace
{

struct ProcessWide
{
    std::mutex mutex;
    std::shared_ptr<GSSReplayCache> instance;
    String path;
};

ProcessWide & processWide()
{
    static ProcessWide process_wide;
    return process_wide;
}

}

void GSSReplayCache::initializeProcessWide(const String & path)
{
    ProcessWide & process_wide = processWide();
    std::lock_guard lock(process_wide.mutex);
    if (process_wide.instance)
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "The Kerberos replay cache is already kept in {}, it cannot be moved to {}",
            process_wide.path,
            path);
    process_wide.instance = std::make_shared<GSSReplayCache>(path, DEFAULT_MAX_ENTRIES);
    process_wide.path = path;
}

std::shared_ptr<GSSReplayCache> GSSReplayCache::getProcessWide()
{
    ProcessWide & process_wide = processWide();
    std::lock_guard lock(process_wide.mutex);
    if (!process_wide.instance)
        throw Exception(
            ErrorCodes::KERBEROS_ERROR,
            "The Kerberos replay cache has no file, so the authenticator is refused: Kerberos acceptors work only in the server");
    return process_wide.instance;
}

void GSSReplayCache::record(std::string_view authenticator_ciphertext, Int64 authenticator_time, Int64 now)
{
    if (authenticator_time < MIN_TIME || authenticator_time > MAX_TIME)
        throw Exception(ErrorCodes::KERBEROS_ERROR, "The authenticator time {} is outside the years 0 to 9999", authenticator_time);

    unsigned char digest[DIGEST_SIZE];
    encodeSHA256(authenticator_ciphertext.data(), authenticator_ciphertext.size(), digest);
    Key key;
    static_assert(sizeof(key.words) == sizeof(digest));
    std::memcpy(key.words.data(), digest, sizeof(digest));

    /// The time is checked above, so the sum cannot overflow.
    const Int64 expires = authenticator_time + static_cast<Int64>(MAX_CLOCK_SKEW);

    std::lock_guard lock(mutex);
    if (!path.empty() && fd < 0)
    {
        try
        {
            openFile(now);
        }
        catch (...)
        {
            closeFile();
            throw;
        }
    }

    if (entries.contains(key))
        throw Exception(ErrorCodes::KERBEROS_ERROR, "{}: the authenticator was already used", errorCodeText(ErrorCode::KRB_AP_ERR_REPEAT));

    removeExpired(now);
    /// A copy of this authenticator recorded before may have been removed already, so it cannot be checked any more.
    /// An authenticator outside `MAX_CLOCK_SKEW` of `now` is never accepted by an acceptor, so this only refuses
    /// authenticators of callers that stalled or of a clock that was stepped back.
    if (expires < now || expires < removed_before)
        throw Exception(
            ErrorCodes::KERBEROS_ERROR,
            "{}: the authenticator time is {} seconds since the epoch, which is too old to check for a replay",
            errorCodeText(ErrorCode::KRB_AP_ERR_SKEW),
            authenticator_time);
    if (entries.size() >= max_entries)
        throw Exception(
            ErrorCodes::KERBEROS_ERROR,
            "The Kerberos replay cache is full ({} authenticators within {} seconds), the authenticator is refused",
            entries.size(),
            MAX_CLOCK_SKEW);

    if (fd < 0)
    {
        insert(key, expires);
        return;
    }

    /// The entry is added to memory before the file, so that a failed allocation never leaves a record in the file
    /// without its entry. If the file cannot be written, everything is read again from the file on the next call.
    try
    {
        if (file_records >= COMPACTION_MIN_RECORDS && file_records >= 2 * entries.size())
            compactFile();
        insert(key, expires);
        appendRecord(key, authenticator_time);
    }
    catch (...)
    {
        closeFile();
        throw;
    }
}

size_t GSSReplayCache::size() const
{
    std::lock_guard lock(mutex);
    return entries.size();
}

size_t GSSReplayCache::fileRecords() const
{
    std::lock_guard lock(mutex);
    return file_records;
}

void GSSReplayCache::insert(const Key & key, Int64 expires)
{
    /// The heap is grown first, so that a failed allocation leaves both containers consistent.
    /// The growth is geometric (`reserve` allocates exactly what it is asked for) and bounded by `max_entries`.
    if (expiry_heap.size() == expiry_heap.capacity())
        expiry_heap.reserve(std::min(max_entries, std::max<size_t>(16, expiry_heap.capacity() * 2)));
    entries.insert(key);
    expiry_heap.push_back(Expiry{expires, key});
    std::push_heap(expiry_heap.begin(), expiry_heap.end(), [](const Expiry & left, const Expiry & right) { return left.expires > right.expires; });
}

void GSSReplayCache::removeExpired(Int64 now)
{
    auto later = [](const Expiry & left, const Expiry & right) { return left.expires > right.expires; };
    while (!expiry_heap.empty() && expiry_heap.front().expires < now)
    {
        std::pop_heap(expiry_heap.begin(), expiry_heap.end(), later);
        /// Only an evicted entry moves the bound, so a clock stepped back does not refuse fresh authenticators.
        removed_before = std::max(removed_before, expiry_heap.back().expires + 1);
        entries.erase(expiry_heap.back().key);
        expiry_heap.pop_back();
    }
}

void GSSReplayCache::closeFile()
{
    if (fd >= 0)
        closeDescriptor(fd);
    fd = -1;
    file_records = 0;
    entries.clear();
    expiry_heap.clear();
    removed_before = std::numeric_limits<Int64>::min();
}

void GSSReplayCache::openFile(Int64 now)
{
    Descriptor file(-1);
    struct stat status;
    /// The locked file must still be the one at the path: another user may have replaced it by a compaction meanwhile.
    for (size_t attempt = 0;; ++attempt)
    {
        file = Descriptor(::open(path.c_str(), O_RDWR | O_CLOEXEC | O_NOFOLLOW));
        if (file.get() < 0 && ENOENT == errno)
        {
            createFile(path);
            file = Descriptor(::open(path.c_str(), O_RDWR | O_CLOEXEC | O_NOFOLLOW));
        }
        if (file.get() < 0)
            ErrnoException::throwFromPath(ErrorCodes::CANNOT_OPEN_FILE, path, "Cannot open the Kerberos replay cache file {}", path);
        lockFile(file.get(), path);

        if (::fstat(file.get(), &status) != 0)
            ErrnoException::throwFromPath(ErrorCodes::CANNOT_FSTAT, path, "Cannot stat the Kerberos replay cache file {}", path);
        struct stat at_path;
        if (::lstat(path.c_str(), &at_path) == 0 && at_path.st_dev == status.st_dev && at_path.st_ino == status.st_ino)
            break;
        if (attempt >= 16)
            throw Exception(ErrorCodes::KERBEROS_ERROR, "The Kerberos replay cache file {} keeps being replaced", path);
    }
    /// A creation or compaction whose directory sync failed may not be durable yet: no record is accepted before it is.
    syncDirectory(path);

    /// Every refusal below keeps the file as it is: an operator who removes it accepts that authenticators seen
    /// within the last `MAX_CLOCK_SKEW` seconds can be replayed once.
    const String remedy = "remove it to start with an empty replay cache";
    if (!S_ISREG(status.st_mode))
        throw Exception(ErrorCodes::CORRUPTED_DATA, "The Kerberos replay cache file {} is not a regular file", path);
    const auto file_size = static_cast<size_t>(status.st_size);
    if (file_size < HEADER_SIZE)
        throw Exception(
            ErrorCodes::CORRUPTED_DATA,
            "The Kerberos replay cache file {} is corrupted: it has {} bytes, less than its header; {}",
            path, file_size, remedy);

    char header[HEADER_SIZE];
    readAll(file.get(), header, HEADER_SIZE, 0, path);
    if (0 != std::memcmp(header, MAGIC, sizeof(MAGIC)))
        throw Exception(
            ErrorCodes::CORRUPTED_DATA, "The Kerberos replay cache file {} is corrupted: it does not start with the magic bytes; {}", path, remedy);
    const auto version = unalignedLoadLittleEndian<UInt32>(header + 8);
    const auto record_size = unalignedLoadLittleEndian<UInt32>(header + 12);
    const auto header_removed_before = unalignedLoadLittleEndian<Int64>(header + 16);
    if (version != FORMAT_VERSION || record_size != RECORD_SIZE)
        throw Exception(
            ErrorCodes::CORRUPTED_DATA,
            "The Kerberos replay cache file {} has the format version {} with records of {} bytes, expected version {} with {}; {}",
            path, version, record_size, FORMAT_VERSION, RECORD_SIZE, remedy);
    if (header_removed_before != std::numeric_limits<Int64>::min()
        && (header_removed_before < MIN_TIME || header_removed_before > MAX_TIME + static_cast<Int64>(MAX_CLOCK_SKEW) + 1))
        throw Exception(
            ErrorCodes::CORRUPTED_DATA,
            "The Kerberos replay cache file {} is corrupted: the time {} in its header is out of range; {}",
            path, header_removed_before, remedy);

    /// A crash in the middle of an append leaves a part of a record, whose authentication was never reported as
    /// successful: it is cut off. Anything else that is wrong refuses the whole file.
    size_t record_bytes = file_size - HEADER_SIZE;
    if (const size_t tail = record_bytes % RECORD_SIZE)
    {
        LOG_WARNING(
            getLogger("Kerberos"),
            "The Kerberos replay cache file {} ends with {} bytes of an incomplete record, they are removed",
            path, tail);
        record_bytes -= tail;
        if (::ftruncate(file.get(), static_cast<off_t>(HEADER_SIZE + record_bytes)) != 0)
            ErrnoException::throwFromPath(ErrorCodes::CANNOT_TRUNCATE_FILE, path, "Cannot truncate the Kerberos replay cache file {}", path);
        syncData(file.get(), path);
    }
    const size_t records = record_bytes / RECORD_SIZE;
    /// The writer compacts before it reaches this, so a larger file is not ours, and it is not scanned.
    if (records > 2 * max_entries + COMPACTION_MIN_RECORDS)
        throw Exception(
            ErrorCodes::CORRUPTED_DATA,
            "The Kerberos replay cache file {} has {} records, more than the {} that this server writes; {}",
            path, records, 2 * max_entries + COMPACTION_MIN_RECORDS, remedy);

    Int64 bound = header_removed_before;
    VectorWithMemoryTracking<char> chunk(std::min(records, RECORDS_PER_CHUNK) * RECORD_SIZE);
    for (size_t first = 0; first < records; first += RECORDS_PER_CHUNK)
    {
        const size_t count = std::min(RECORDS_PER_CHUNK, records - first);
        readAll(file.get(), chunk.data(), count * RECORD_SIZE, static_cast<off_t>(HEADER_SIZE + first * RECORD_SIZE), path);
        for (size_t i = 0; i < count; ++i)
        {
            const char * record = chunk.data() + i * RECORD_SIZE;
            const auto time = unalignedLoadLittleEndian<Int64>(record + DIGEST_SIZE);
            if (time < MIN_TIME || time > MAX_TIME)
                throw Exception(
                    ErrorCodes::CORRUPTED_DATA,
                    "The Kerberos replay cache file {} is corrupted: record {} has the time {}, outside the years 0 to 9999; {}",
                    path, first + i, time, remedy);
            const Int64 expires = time + static_cast<Int64>(MAX_CLOCK_SKEW);
            if (expires < now)
            {
                bound = std::max(bound, expires + 1);
                continue;
            }
            Key key;
            std::memcpy(key.words.data(), record, DIGEST_SIZE);
            if (entries.contains(key))
                continue;
            /// Only an older server with a larger limit could have written more, and they expire within the window.
            if (entries.size() >= max_entries)
                throw Exception(
                    ErrorCodes::KERBEROS_ERROR,
                    "The Kerberos replay cache file {} has more than {} live entries, the authenticator is refused",
                    path, max_entries);
            insert(key, expires);
        }
    }

    removed_before = bound;
    file_records = records;
    fd = file.release();
}

void GSSReplayCache::compactFile()
{
    const String temporary_path = path + ".tmp";
    Descriptor file = createTemporaryFile(temporary_path);

    VectorWithMemoryTracking<char> chunk(HEADER_SIZE + std::min(expiry_heap.size(), RECORDS_PER_CHUNK) * RECORD_SIZE);
    serializeHeader(chunk.data(), removed_before);
    off_t offset = 0;
    size_t used = HEADER_SIZE;
    for (size_t i = 0; i <= expiry_heap.size(); ++i)
    {
        if (i == expiry_heap.size() || used + RECORD_SIZE > chunk.size())
        {
            writeAll(file.get(), chunk.data(), used, offset, temporary_path);
            offset += static_cast<off_t>(used);
            used = 0;
        }
        if (i == expiry_heap.size())
            break;
        char * record = chunk.data() + used;
        std::memcpy(record, expiry_heap[i].key.words.data(), DIGEST_SIZE);
        unalignedStoreLittleEndian<Int64>(record + DIGEST_SIZE, expiry_heap[i].expires - static_cast<Int64>(MAX_CLOCK_SKEW));
        used += RECORD_SIZE;
    }
    syncData(file.get(), temporary_path);

    if (::rename(temporary_path.c_str(), path.c_str()) != 0)
        ErrnoException::throwFromPath(
            ErrorCodes::CANNOT_WRITE_TO_FILE_DESCRIPTOR, path, "Cannot replace the Kerberos replay cache file {}", path);
    /// Without this, a power loss could bring back the old file without the records appended to the new one.
    syncDirectory(path);

    closeDescriptor(fd);
    fd = file.release();
    file_records = expiry_heap.size();
}

void GSSReplayCache::appendRecord(const Key & key, Int64 authenticator_time)
{
    char record[RECORD_SIZE];
    std::memcpy(record, key.words.data(), DIGEST_SIZE);
    unalignedStoreLittleEndian<Int64>(record + DIGEST_SIZE, authenticator_time);
    /// At the end of the records that are known to be complete, so that the bytes of a failed write are overwritten.
    writeAll(fd, record, RECORD_SIZE, static_cast<off_t>(HEADER_SIZE + file_records * RECORD_SIZE), path);
    syncData(fd, path);
    ++file_records;
}

}

}
