#include <Storages/KDB/KDBObjectStorageFiles.h>

#include <Access/Common/AccessFlags.h>
#include <Common/DequeWithMemoryTracking.h>
#include <Common/Exception.h>
#include <Common/MapWithMemoryTracking.h>
#include <Common/PODArray.h>
#include <Common/SetWithMemoryTracking.h>
#include <Common/Logger.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/maskURIPassword.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/setThreadName.h>
#include <Common/threadPoolCallbackRunner.h>
#include <Disks/DiskObjectStorage/ObjectStorages/IObjectStorage.h>
#include <IO/ReadBufferFromFileBase.h>
#include <IO/ReadSettings.h>
#include <IO/SharedThreadPools.h>
#include <Interpreters/Context.h>
#include <Parsers/ASTLiteral.h>
#include <Storages/KDB/KDBFile.h>
#include <Storages/StorageURL.h>
#include <TableFunctions/ITableFunction.h>

#include <Poco/String.h>

#include <algorithm>
#include <atomic>
#include <mutex>

#include "config.h"

#if USE_AWS_S3
#    include <Storages/ObjectStorage/S3/Configuration.h>
#    include <Storages/ObjectStorage/StorageObjectStorageConfiguration.h>
#    include <Storages/ObjectStorage/Utils.h>
#endif


namespace DB
{

namespace ErrorCodes
{
    extern const int ACCESS_DENIED;
    extern const int BAD_ARGUMENTS;
    extern const int FILE_DOESNT_EXIST;
    extern const int INCORRECT_DATA;
    extern const int LOGICAL_ERROR;
    extern const int NOT_IMPLEMENTED;
    extern const int SUPPORT_IS_DISABLED;
}

namespace KDB
{

namespace
{

/// The storages with the interface of S3 are the ones that a segment can be in so far: without them nothing makes these files.
#if USE_AWS_S3

/// A file of an object storage is read by requests, and a request takes much longer than the bytes that it brings.
/// So more is asked for than what is read at once, and what is asked for by everything that opens a file is asked once:
/// - the first bytes of a file are its header and its first rows: they tell what the file is, and they can be all that
///   is needed of it. They are brought once for all readers of the file in the query;
constexpr UInt64 head_size = 1ULL << 17;
/// - so are its last bytes: the description of a compressed file is there;
constexpr UInt64 tail_size = 1ULL << 16;
/// - what is between them is the rows. In a file of this size or less they are brought by one request, for all readers;
constexpr UInt64 max_size_of_file_to_keep = 1ULL << 23;
/// - in a larger file every reader brings the pieces that it reads: a piece that does not follow what was read before
///   is a place that was searched for, such as a row of a sorted column;
constexpr UInt64 random_read_size = 1ULL << 18;
/// - and a piece that follows it is the next rows of the column: the more of them are read, the more are asked for;
constexpr UInt64 min_sequential_read_size = 1ULL << 20;
constexpr UInt64 max_sequential_read_size = 1ULL << 22;
/// - a place counts as the next one if it is not farther than this from what was read before.
constexpr UInt64 max_gap_of_sequential_read = 1ULL << 20;

/// The bytes that the pieces which the readers share can take in a query before the files that were opened first are forgotten.
constexpr UInt64 max_bytes_of_shared_pieces = 256ULL << 20;

using Bytes = PODArray<char>;
using BytesPtr = std::shared_ptr<const Bytes>;

/// Reads a range of bytes of the file `path` with a buffer of it.
void readRange(ReadBufferFromFileBase & buffer, const String & path, UInt64 offset, char * to, size_t size)
{
    if (buffer.supportsReadAt())
    {
        size_t done = 0;
        while (done < size)
        {
            size_t bytes = buffer.readBigAt(to + done, size - done, offset + done, nullptr);
            if (!bytes)
                throw Exception(ErrorCodes::INCORRECT_DATA, "The file {} is shorter than expected: it was cut while it was read", path);
            done += bytes;
        }
        return;
    }

    buffer.seek(static_cast<off_t>(offset), SEEK_SET);
    size_t bytes = buffer.read(to, size);
    if (bytes != size)
        throw Exception(ErrorCodes::INCORRECT_DATA, "The file {} is shorter than expected: it was cut while it was read", path);
}

/** What all readers of a file in a query have in common: the first and the last bytes of the file,
  * and what is between them if the file is not large. A piece is brought by the reader that needs it first,
  * and the readers that need it at the same time wait for it.
  */
class SharedFile
{
public:
    SharedFile(
        ObjectStoragePtr object_storage_,
        const String & key_,
        const ObjectMetadata & metadata_,
        const String & path_,
        ContextPtr context_,
        const ReadSettings & read_settings_,
        LoggerPtr log_)
        : object_storage(std::move(object_storage_)), key(key_), file_size(metadata_.size_bytes), path(path_)
        , object(key_, metadata_), context(std::move(context_)), read_settings(read_settings_), log(std::move(log_))
        , head_end(std::min(file_size, head_size))
        , tail_begin(std::max(head_end, file_size - std::min(file_size, tail_size)))
        , keeps_whole_file(file_size <= max_size_of_file_to_keep)
    {
    }

    /// Copies the bytes at `offset`, up to `size` of them, if they are in a piece that the readers share:
    /// the piece is brought if it was not. Returns how many bytes are copied. It is zero for the middle of a large file,
    /// which every reader brings for itself.
    size_t read(UInt64 offset, char * to, size_t size)
    {
        BytesPtr bytes;
        UInt64 begin = 0;
        {
            std::lock_guard lock(mutex);
            if (offset < head_end)
            {
                bringHeadLocked();
                bytes = head;
            }
            else if (offset >= tail_begin)
            {
                if (body && body_end == file_size)
                {
                    bytes = body;
                    begin = head_end;
                }
                else
                {
                    bringTailLocked();
                    bytes = tail;
                    begin = tail_begin;
                }
            }
            else if (keeps_whole_file)
            {
                bringBodyLocked();
                bytes = body;
                begin = head_end;
            }
            else
                return 0;
        }

        size_t position = offset - begin;
        size_t bytes_to_copy = std::min<UInt64>(size, bytes->size() - position);
        memcpy(to, bytes->data() + position, bytes_to_copy);
        return bytes_to_copy;
    }

    void bringHead()
    {
        std::lock_guard lock(mutex);
        bringHeadLocked();
    }

    void bringTail()
    {
        std::lock_guard lock(mutex);
        bringTailLocked();
    }

    /// Brings what follows the first bytes of a file that is not large: all of it, if its last bytes were not brought yet.
    void bringBody()
    {
        std::lock_guard lock(mutex);
        if (keeps_whole_file)
            bringBodyLocked();
    }

    /// True if the first bytes, which have to be brought already, tell that the file is compressed.
    [[nodiscard]] bool isCompressed()
    {
        std::lock_guard lock(mutex);
        return head && hasCompressedFileMagic(std::string_view(head->data(), head->size()));
    }

    /// False if the first bytes are the whole file.
    [[nodiscard]] bool hasBytesAfterHead() const { return head_end < file_size; }
    [[nodiscard]] bool keepsWholeFile() const { return keeps_whole_file; }
    /// Where the last bytes begin: the middle of a large file ends there.
    [[nodiscard]] UInt64 getTailBegin() const { return tail_begin; }
    /// How many bytes the pieces take when all of them are brought.
    [[nodiscard]] UInt64 getMaxBytesOfPieces() const { return keeps_whole_file ? file_size : head_end + (file_size - tail_begin); }

    /// A buffer that reads the file as the table engines of object storages read their files (see `createReadBuffer`):
    /// through the filesystem cache, the userspace page cache or the distributed cache if the settings of the query
    /// tell so, and pinned to the version of the file that the list of its directory told about (`s3_validate_etag_on_read`),
    /// so that the pieces of a file that is replaced meanwhile are not put together.
    [[nodiscard]] std::unique_ptr<ReadBufferFromFileBase> createBuffer()
    {
        /// `createReadBuffer` can change the metadata that it is given, and the readers of the file call this at the same time.
        RelativePathWithMetadata object_of_buffer = object;
        /// Where a cache can give the bytes of the file without a request, the storage is asked first if the file can be read
        /// with the credentials of the query. It is asked for the first buffer of the file in the query, not for every one.
        auto buffer = createReadBuffer(
            object_of_buffer, object_storage, context, log, read_settings, /* allow_page_cache */ true, read_is_authorized.load());
        if (!buffer)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "There is no buffer to read the file {}", path);
        read_is_authorized = true;
        return buffer;
    }

    const ObjectStoragePtr object_storage;
    const String key;
    const UInt64 file_size;
    /// As a query tells the file: a URL.
    const String path;

private:
    void bringHeadLocked()
    {
        if (!head)
            head = bring(0, head_end);
    }

    void bringTailLocked()
    {
        if (!tail)
            tail = bring(tail_begin, file_size - tail_begin);
    }

    void bringBodyLocked()
    {
        if (body)
            return;
        /// With the last bytes, unless they are here already: it is one request instead of two.
        UInt64 end = tail ? tail_begin : file_size;
        body = bring(head_end, end - head_end);
        body_end = end;
    }

    BytesPtr bring(UInt64 offset, UInt64 size)
    {
        auto bytes = std::make_shared<Bytes>(size);
        /// The buffer is not kept: a buffer can have memory of its own, and a query has many files.
        if (size)
            readRange(*createBuffer(), path, offset, bytes->data(), size);
        return bytes;
    }

    /// The name of the object with what the list of its directory told about it: the size, and the tag
    /// and the modification time that the caches tell the versions of the file apart with.
    const RelativePathWithMetadata object;
    const ContextPtr context;
    const ReadSettings read_settings;
    const LoggerPtr log;
    std::atomic<bool> read_is_authorized = false;

    const UInt64 head_end;
    const UInt64 tail_begin;
    const bool keeps_whole_file;

    std::mutex mutex;
    /// The bytes before `head_end`.
    BytesPtr head;
    /// The bytes from `tail_begin`.
    BytesPtr tail;
    /// The bytes from `head_end` to `body_end`, which is `tail_begin` or the end of the file.
    BytesPtr body;
    UInt64 body_end = 0;
};

using SharedFilePtr = std::shared_ptr<SharedFile>;

class ObjectStorageFile final : public IReadableFile
{
public:
    explicit ObjectStorageFile(SharedFilePtr shared_) : shared(std::move(shared_))
    {
    }

    [[nodiscard]] UInt64 size() const override { return shared->file_size; }

    void read(UInt64 offset, char * to, size_t size) override
    {
        UInt64 file_size = shared->file_size;
        if (offset > file_size || size > file_size - offset)
            throw Exception(ErrorCodes::INCORRECT_DATA,
                "The file {} is shorter than expected: it has {} bytes, and {} bytes are read at the offset {}",
                shared->path, file_size, size, offset);

        while (size)
        {
            size_t bytes = shared->read(offset, to, size);
            if (!bytes)
            {
                /// The middle of a large file.
                bytes = std::min<UInt64>(size, shared->getTailBegin() - offset);
                readMiddle(offset, to, bytes);
            }
            to += bytes;
            offset += bytes;
            size -= bytes;
        }
    }

private:
    /// Reads the bytes that are between the first and the last bytes of a large file: they are all there.
    void readMiddle(UInt64 offset, char * to, size_t size)
    {
        while (size)
        {
            if (offset >= piece_offset && offset - piece_offset < piece.size())
            {
                size_t position = offset - piece_offset;
                size_t bytes = std::min<size_t>(size, piece.size() - position);
                memcpy(to, piece.data() + position, bytes);
                to += bytes;
                offset += bytes;
                size -= bytes;
                continue;
            }

            /// What is not smaller than a piece goes to its place at once.
            if (size >= max_sequential_read_size)
            {
                readRange(getBuffer(), shared->path, offset, to, size);
                rememberRead(offset, size);
                return;
            }

            UInt64 length = has_read && offset >= last_read_end && offset - last_read_end <= max_gap_of_sequential_read
                ? std::clamp(last_read_size * 2, min_sequential_read_size, max_sequential_read_size)
                : random_read_size;
            length = std::min(std::max<UInt64>(length, size), shared->getTailBegin() - offset);

            piece.resize(length);
            readRange(getBuffer(), shared->path, offset, piece.data(), length);
            piece_offset = offset;
            rememberRead(offset, length);
        }
    }

    /// The buffer of this reader, for the pieces that it brings for itself.
    ReadBufferFromFileBase & getBuffer()
    {
        if (!buffer)
            buffer = shared->createBuffer();
        return *buffer;
    }

    void rememberRead(UInt64 offset, UInt64 size)
    {
        has_read = true;
        last_read_end = offset + size;
        last_read_size = size;
    }

    SharedFilePtr shared;

    std::unique_ptr<ReadBufferFromFileBase> buffer;

    /// The bytes of the middle of the file that were brought last.
    Bytes piece;
    UInt64 piece_offset = 0;

    bool has_read = false;
    UInt64 last_read_end = 0;
    UInt64 last_read_size = 0;
};

/** The files of a segment of a database in an object storage. The path of a file is the URL of the segment,
  * as `par.txt` has it, and what follows it: the name of its object is the key of that URL and what follows.
  *
  * A directory is listed by one request, once, when the first of its files is asked about, and the list tells
  * the sizes of the files. So a file is opened without a request of its own, and what is asked about the files
  * of a table (is there such a file?) is answered by the list of its directory.
  */
class ObjectStorageFiles final : public IFiles
{
public:
    ObjectStorageFiles(ObjectStoragePtr object_storage_, const String & url_, const String & key_prefix_, ContextPtr context_)
        : object_storage(std::move(object_storage_)), url(url_), key_prefix(key_prefix_), context(std::move(context_))
        , read_settings(context->getReadSettings()), log(getLogger("KDBObjectStorageFiles"))
    {
        /// A file is read at the places that are asked for, and how much is asked for at once is decided here
        /// (see the sizes above), so a buffer does not read ahead on its own.
        read_settings.remote_fs_settings.prefetch = false;
        read_settings.remote_fs_settings.random_access = true;

        if (!object_storage->supportsDelimitedListing())
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "The object storage of {} does not list the files of one directory, so the partitions of a kdb+ database "
                "cannot be found there", url);
    }

    [[nodiscard]] std::unique_ptr<IReadableFile> open(const String & path) const override
    {
        SharedFilePtr shared = tryGetSharedFile(path);
        if (!shared)
            throw Exception(ErrorCodes::FILE_DOESNT_EXIST, "Cannot open file {}: there is no such file in the object storage", path);
        return std::make_unique<ObjectStorageFile>(std::move(shared));
    }

    [[nodiscard]] bool isFile(const String & path) const override
    {
        auto [directory, name] = splitKey(getKey(path));
        return getListing(directory)->files.contains(name);
    }

    [[nodiscard]] bool exists(const String & path) const override
    {
        auto [directory, name] = splitKey(getKey(path));
        ListingPtr listing = getListing(directory);
        return listing->files.contains(name) || listing->directories.contains(name);
    }

    [[nodiscard]] Strings listDirectories(const String & path) const override
    {
        ListingPtr listing = getListing(getKey(path));
        return Strings(listing->directories.begin(), listing->directories.end());
    }

    void prefetch(const Strings & paths, const Strings & paths_with_rows) const override
    {
        /// The files, and if their rows are going to be read.
        VectorWithMemoryTracking<std::pair<SharedFilePtr, bool>> files;
        SetWithMemoryTracking<String> keys;
        auto add_files = [&](const Strings & paths_to_add, bool with_rows)
        {
            for (const auto & path : paths_to_add)
            {
                SharedFilePtr shared = tryGetSharedFile(path);
                if (shared && keys.insert(shared->key).second)
                    files.emplace_back(std::move(shared), with_rows);
            }
        };
        add_files(paths_with_rows, true);
        add_files(paths, false);

        VectorWithMemoryTracking<std::function<void()>> requests;
        for (const auto & [file, with_rows] : files)
            requests.emplace_back([file] { file->bringHead(); });
        makeRequestsInParallel(requests);

        /// What follows the first bytes: the rows of a file that is not large, if they are going to be read,
        /// and otherwise the description of a compressed file, which is at its end.
        requests.clear();
        for (const auto & [file, with_rows] : files)
        {
            if (!file->hasBytesAfterHead())
                continue;
            if (with_rows && file->keepsWholeFile())
                requests.emplace_back([file] { file->bringBody(); });
            else if (file->isCompressed())
                requests.emplace_back([file] { file->bringTail(); });
        }
        makeRequestsInParallel(requests);
    }

    [[nodiscard]] String getPlace() const override
    {
        /// As the storage has them after it read the URL: the case of the scheme and of the host, the endpoint
        /// that a scheme is mapped to, and the way the characters of the path are encoded do not matter here.
        return fmt::format("{}/{}/{}", object_storage->getDescription(), object_storage->getObjectsNamespace(), key_prefix);
    }

    [[nodiscard]] String getIdentityOfDirectory(const String & path) const override
    {
        ListingPtr listing = getListing(getKey(path));
        String res;
        for (const auto & [name, file] : listing->files)
        {
            /// Without a tag nothing tells the content of a file, and without a time nothing tells a copy of a file from the file.
            if (file.etag.empty() || !file.is_last_modified_known)
                return {};
            res += fmt::format("{}/{}/{}/{}\n", name, file.size_bytes, file.etag, file.last_modified.epochMicroseconds());
        }
        return res;
    }

    [[nodiscard]] String getVersionOfFile(const String & path) const override
    {
        auto [directory, name] = splitKey(getKey(path));
        ListingPtr listing = getListing(directory);
        auto file = listing->files.find(name);
        /// The file is read as the object with this tag (see `SharedFile::createBuffer`), so the tag is the content.
        if (file == listing->files.end() || !file->second.isEtagUsableAsCacheKey())
            return {};
        return file->second.etag;
    }

    [[nodiscard]] bool isLocal() const override { return false; }

private:
    struct Listing
    {
        /// The files by their names, with what the storage tells about them: the size, and the tag and the modification time
        /// if it tells them. A file is read with this: see `SharedFile::createBuffer`.
        MapWithMemoryTracking<String, ObjectMetadata> files;
        SetWithMemoryTracking<String> directories;
    };
    using ListingPtr = std::shared_ptr<const Listing>;

    /// The name of the object of a path, without a slash at its end.
    [[nodiscard]] String getKey(const String & path) const
    {
        if (!path.starts_with(url) || (path.size() > url.size() && path[url.size()] != '/'))
            throw Exception(ErrorCodes::LOGICAL_ERROR, "The path {} is not in the segment {} of a kdb+ database", path, url);

        std::string_view rest = std::string_view(path).substr(url.size());
        while (rest.starts_with('/'))
            rest.remove_prefix(1);
        while (rest.ends_with('/'))
            rest.remove_suffix(1);

        if (rest.empty())
            return key_prefix;
        if (key_prefix.empty())
            return String(rest);
        return key_prefix + "/" + String(rest);
    }

    /// The directory of a key and its name there.
    static std::pair<String, String> splitKey(const String & key)
    {
        size_t pos = key.rfind('/');
        if (pos == String::npos)
            return {String(), key};
        return {key.substr(0, pos), key.substr(pos + 1)};
    }

    [[nodiscard]] ListingPtr getListing(const String & directory) const
    {
        {
            std::lock_guard lock(mutex);
            if (auto it = listings.find(directory); it != listings.end())
                return it->second;
        }

        /// Not under the lock: it is a request, or several of them for a directory with many files.
        /// Two sources of a query can list one directory at the same time, and both get the same list.
        auto listing = std::make_shared<Listing>();
        String prefix = directory.empty() ? String() : directory + "/";
        String continuation_token;
        while (true)
        {
            ObjectStorageListResult page = object_storage->listObjectsSingleLevel(
                prefix, "/", /* max_keys */ 0, /* with_tags */ false, /* start_after */ {}, continuation_token);

            for (const auto & object : page.objects)
            {
                String key = object->getPath();
                if (!key.starts_with(prefix) || key.size() == prefix.size())
                    continue;
                ObjectMetadata metadata = object->metadata && object->metadata->is_size_known
                    ? *object->metadata
                    : object_storage->getObjectMetadata(key, /* with_tags */ false);
                listing->files.emplace(key.substr(prefix.size()), std::move(metadata));
            }

            for (const auto & common_prefix : page.common_prefixes)
            {
                std::string_view name = common_prefix;
                if (!name.starts_with(prefix))
                    continue;
                name.remove_prefix(prefix.size());
                while (name.ends_with('/'))
                    name.remove_suffix(1);
                if (!name.empty())
                    listing->directories.emplace(name);
            }

            if (!page.is_truncated || page.next_continuation_token.empty())
                break;
            continuation_token = page.next_continuation_token;
        }

        std::lock_guard lock(mutex);
        return listings.emplace(directory, std::move(listing)).first->second;
    }

    /// What the readers of a file share. Nothing, if there is no such file.
    [[nodiscard]] SharedFilePtr tryGetSharedFile(const String & path) const
    {
        String key = getKey(path);
        auto [directory, name] = splitKey(key);
        ListingPtr listing = getListing(directory);
        auto file = listing->files.find(name);
        if (file == listing->files.end())
            return {};

        std::lock_guard lock(mutex);
        if (auto it = shared_files.find(key); it != shared_files.end())
            return it->second;

        auto shared = std::make_shared<SharedFile>(object_storage, key, file->second, path, context, read_settings, log);

        /// The pieces that the readers of the files share take memory until the query ends, and a query can read many files.
        /// So the files that were opened first are forgotten when the pieces can take too much: the readers that have them
        /// keep them, and a file that is opened again brings its pieces again.
        bytes_of_shared_pieces += shared->getMaxBytesOfPieces();
        while (bytes_of_shared_pieces > max_bytes_of_shared_pieces && !order_of_shared_files.empty())
        {
            auto oldest = shared_files.find(order_of_shared_files.front());
            bytes_of_shared_pieces -= oldest->second->getMaxBytesOfPieces();
            shared_files.erase(oldest);
            order_of_shared_files.pop_front();
        }

        shared_files.emplace(key, shared);
        order_of_shared_files.push_back(key);
        return shared;
    }

    /// The requests are made at the same time, by the threads of the pool for input and output.
    static void makeRequestsInParallel(const VectorWithMemoryTracking<std::function<void()>> & requests)
    {
        if (requests.empty())
            return;
        if (requests.size() == 1)
        {
            requests.front()();
            return;
        }

        getIOThreadPool().initializeWithDefaultSettingsIfNotInitialized();
        ThreadPoolCallbackRunnerLocal<void> runner(getIOThreadPool().get(), ThreadName::PARALLEL_READ);
        for (const auto & request : requests)
            runner.enqueueAndKeepTrack([request] { request(); });
        runner.waitForAllToFinishAndRethrowFirstError();
    }

    ObjectStoragePtr object_storage;
    /// The URL of the segment, without a slash at its end.
    String url;
    /// The key of that URL, without a slash at its end: the names of the objects of the segment begin with it.
    String key_prefix;
    /// The context of the query: the caches that the files are read through are the ones of its settings.
    ContextPtr context;
    ReadSettings read_settings;
    LoggerPtr log;

    mutable std::mutex mutex;
    mutable UnorderedMapWithMemoryTracking<String, ListingPtr> listings;
    mutable UnorderedMapWithMemoryTracking<String, SharedFilePtr> shared_files;
    /// The keys of `shared_files` in the order in which the files were opened first.
    mutable DequeWithMemoryTracking<String> order_of_shared_files;
    mutable UInt64 bytes_of_shared_pieces = 0;
};

#endif

String getSchemeOfURL(const String & url)
{
    return Poco::toLower(url.substr(0, url.find("://")));
}

FilesPtr makeFilesOfS3([[maybe_unused]] const String & url, [[maybe_unused]] const ContextPtr & context)
{
#if USE_AWS_S3
    /// What is read is everything in the directory of the URL.
    String url_of_directory = url + "/";
    ITableFunction::checkSourceAccessForURI(context, AccessType::READ, AccessTypeObjects::Source::S3, url_of_directory);

    /// The storage is made as the `s3` table function with the URL as its only argument makes it: the endpoint
    /// that the scheme is mapped to, and the settings and the credentials that the server has for that endpoint.
    ObjectStoragePtr object_storage;
    String key_prefix;
    try
    {
        auto configuration = std::make_shared<StorageS3Configuration>();
        ASTs engine_args{make_intrusive<ASTLiteral>(url_of_directory)};
        StorageObjectStorageConfiguration::initialize(*configuration, engine_args, context, /* with_table_structure */ true);
        if (configuration->isArchive())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "The URL {} of a segment of a kdb+ database is a path in an archive", url);
        /// The hosts that the server allows, and the name of the bucket.
        configuration->check(context);

        object_storage = configuration->createObjectStorage(context, /* is_readonly */ true, /* credentials_provider */ nullptr);
        key_prefix = configuration->getRawPath().path;
    }
    catch (Exception & e)
    {
        /// What the exception advises is about the arguments of the `s3` table function, and a line of `par.txt`
        /// has no place for them: so it is told what the line is, and where its credentials are set.
        if (e.code() == ErrorCodes::ACCESS_DENIED)
            e.addMessage(
                "The URL {} is a segment that the file `par.txt` of a kdb+ database lists, and a line of that file has no "
                "credentials: they are the ones that the `s3` section of the configuration of the server has for the endpoint "
                "of the URL (`access_key_id` and `secret_access_key`, or `no_sign_request` for a bucket that is read without them)",
                url);
        else
            e.addMessage("While opening the segment {} that the file `par.txt` of a kdb+ database lists", url);
        throw;
    }

    while (key_prefix.ends_with('/'))
        key_prefix.pop_back();
    return std::make_shared<const ObjectStorageFiles>(std::move(object_storage), url, key_prefix, context);
#else
    throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
        "The segment {} of a kdb+ database is in an object storage, and ClickHouse was built without the support of S3", url);
#endif
}

}

FilesPtr makeObjectStorageFiles(const String & url, const ContextPtr & context)
{
    /// A segment is told by a scheme, a bucket or the host of an endpoint, and a path. A URL can have more than that,
    /// and it is not a part of a segment: its credentials are in the configuration of the server, and a query
    /// or a fragment is a part of the path for one storage and is not for another.
    size_t authority_begin = findURIAuthority(url);
    if (authority_begin == String::npos)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The file `par.txt` of a kdb+ database lists the segment {}, which is not a URL", url);
    size_t authority_end = std::min(url.find_first_of(URI_AUTHORITY_TERMINATORS, authority_begin), url.size());
    if (std::string_view(url).substr(authority_begin, authority_end - authority_begin).contains('@'))
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "The file `par.txt` of a kdb+ database lists the segment {}, and its URL has user information. "
            "The credentials of a segment are the ones that the configuration of the server has for its endpoint", url);
    if (url.find_first_of("?#") != String::npos)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "The file `par.txt` of a kdb+ database lists the segment {}, and its URL has a query or a fragment. "
            "A segment is told by a scheme, a bucket or the host of an endpoint, and a path", url);

    String scheme = getSchemeOfURL(url);
    URLSchemeTarget target = classifyURLScheme(url);

    /// The URL of an endpoint is how the `s3` table function takes a storage that is compatible with S3.
    /// kdb+ does not read such a line: it takes the endpoint of `s3://` from its environment, and the server
    /// takes it from `url_scheme_mappers` in its configuration.
    if (target == URLSchemeTarget::URL && (scheme == "http" || scheme == "https"))
        target = URLSchemeTarget::S3;

    if (target == URLSchemeTarget::S3)
        return makeFilesOfS3(url, context);

    if (target == URLSchemeTarget::File)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "The file `par.txt` of a kdb+ database lists the segment {}. A directory of the local file system is listed by its path", url);

    /// Every other storage that `classifyURLScheme` tells apart: Azure Blob Storage, HDFS, and whatever it learns to tell later.
    /// The kinds are not listed, so that a segment in a storage of a new kind is refused as well, and not read in some other way.
    if (target != URLSchemeTarget::URL)
        throw Exception(ErrorCodes::NOT_IMPLEMENTED,
            "The segment {} of a kdb+ database is in a storage that is not supported for kdb+ tables yet. "
            "The storages that are compatible with S3 are supported: `s3://`, `gs://`, `gcs://`, `oss://`, "
            "and the URL of an endpoint with `http://` or `https://`", url);

    if (scheme == "ms")
        throw Exception(ErrorCodes::NOT_IMPLEMENTED,
            "The segment {} of a kdb+ database is in Azure Blob Storage, which is not supported for kdb+ tables yet. "
            "Such a URL does not tell the storage account either: kdb+ takes it from its environment", url);

    throw Exception(ErrorCodes::BAD_ARGUMENTS,
        "The file `par.txt` of a kdb+ database lists the segment {}, and the scheme `{}` is not known as an object storage. "
        "The storages that are compatible with S3 are supported: `s3://`, `gs://`, `gcs://`, `oss://`, "
        "and the URL of an endpoint with `http://` or `https://`", url, scheme);
}

}

}
