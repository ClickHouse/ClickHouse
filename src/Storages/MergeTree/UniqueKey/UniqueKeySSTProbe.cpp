#include <Storages/MergeTree/UniqueKey/UniqueKeySSTProbe.h>

#include "config.h"

/// This whole translation unit is RocksDB-only (see the header): the SST backend
/// is unavailable without RocksDB, and its only caller is guarded.
#if USE_ROCKSDB

#include <Storages/MergeTree/IMergeTreeDataPart.h>
#include <Storages/MergeTree/UniqueKey/DeleteBitmap.h>
#include <Storages/MergeTree/UniqueKey/SSTIndexWriter.h>

#include <IO/ReadSettings.h>
#include <Common/Exception.h>
#include <Common/MemoryTracker.h>
#include <Common/MemoryTrackerBlockerInThread.h>
#include <Common/MemoryTrackerSwitcher.h>
#include <Common/ProfileEvents.h>
#include <Common/ServerOwnedMemory.h>

#include <algorithm>
#include <optional>
#include <utility>

#include <base/unaligned.h>

#include <rocksdb/env.h>
#include <rocksdb/file_system.h>
#include <rocksdb/filter_policy.h>
#include <rocksdb/iterator.h>
#include <rocksdb/options.h>
#include <rocksdb/slice.h>
#include <rocksdb/sst_file_reader.h>
#include <rocksdb/status.h>
#include <rocksdb/table.h>


namespace ProfileEvents
{
extern const Event UniqueKeyProbeKeysOutOfRange;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int CANNOT_OPEN_FILE;
    extern const int ROCKSDB_ERROR;
    extern const int CORRUPTED_DATA;
    extern const int NOT_IMPLEMENTED;
    extern const int LOGICAL_ERROR;
}

/// Declares a `rocksdb::FileSystem` method override that unconditionally
/// returns `NotSupported`. `ReadBufferFileSystem` implements only the read-only,
/// random-access operations the SST reader needs; everything else is
/// fail-closed. Scoped to this file: `#undef`-ed right after the class.
#define ROCKSDB_IO_NOT_SUPPORTED(name, ...) \
    rocksdb::IOStatus name(__VA_ARGS__) override { return rocksdb::IOStatus::NotSupported(); }

namespace
{
    /// Decode the 4-byte big-endian row number written by `SSTIndexWriter`
    /// (`encodeRowNumberBE`), widened to UInt64 (== `_part_offset`). The writer
    /// always emits exactly 4 bytes; any other size is a corrupt or
    /// incompatible sidecar, so fail closed rather than decode a prefix.
    UInt64 decodeRowNumberBE(const char * data, size_t size)
    {
        if (size != sizeof(UInt32))
            throw Exception(ErrorCodes::CORRUPTED_DATA,
                "UNIQUE KEY SST value has {} bytes, expected exactly 4", size);
        return unalignedLoadBigEndian<UInt32>(data);
    }

    /// `readBigAt` needs plain `pread`, without direct IO, reader executor or distributed cache.
    ReadSettings adjustReadSettings(ReadSettings settings)
    {
        settings.local_fs_settings.method = LocalFSReadMethod::pread;
        settings.local_fs_settings.direct_io_threshold = 0;
        settings.reader_executor.enabled = false;
        settings.read_through_distributed_cache = false;
        return settings;
    }

    std::unique_ptr<SeekableReadBuffer> openPositionalBuffer(
        const IDataPartStorage & storage, const String & file_name, size_t read_size)
    {
        auto settings = adjustReadSettings(getReadSettings()).adjustBufferSize(read_size);
        auto buffer = storage.readFile(file_name, settings, read_size);
        if (!buffer->supportsReadAt())
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "UNIQUE KEY SST cannot be read from `{}`: the storage does not support "
                "positional reads (readBigAt), required for concurrent index probing",
                file_name);
        return buffer;
    }

    /// `FSRandomAccessFile` backed by a `ReadBuffer`. `readBigAt` is positional
    /// and lock-free, so concurrent RocksDB reads need no serialization. The
    /// buffer must support positional reads; that is enforced at open time by
    /// `NewRandomAccessFile`, so the ctor can assume it here.
    class ReadBufferBasedRandomAccessFile : public rocksdb::FSRandomAccessFile
    {
    public:
        ReadBufferBasedRandomAccessFile(std::unique_ptr<SeekableReadBuffer> buffer_, uint64_t file_size_)
            : buffer(std::move(buffer_))
            , file_size(file_size_)
        {
        }

        /// No direct IO, so reads need no alignment. The `kDefaultPageSize`
        /// default would inflate every read to a 4096-aligned window.
        [[nodiscard]] size_t GetRequiredBufferAlignment() const override { return 1; }

        rocksdb::IOStatus Read(
            uint64_t offset,
            size_t n,
            const rocksdb::IOOptions &,
            rocksdb::Slice * result,
            char * scratch,
            rocksdb::IODebugContext *) const override
        {
            try
            {
                if (offset >= file_size)
                {
                    *result = rocksdb::Slice(scratch, 0);
                    return rocksdb::IOStatus::OK();
                }
                n = std::min(n, static_cast<size_t>(file_size - offset));

                size_t bytes_read = buffer->readBigAt(scratch, n, offset, {});
                *result = rocksdb::Slice(scratch, bytes_read);
                return rocksdb::IOStatus::OK();
            }
            catch (...)
            {
                return rocksdb::IOStatus::IOError(getCurrentExceptionMessage(/*with_stacktrace=*/false));
            }
        }

    private:
        std::unique_ptr<SeekableReadBuffer> buffer;
        uint64_t file_size;
    };

    /// `FSRandomAccessFile` of a shared reader. A buffer keeps state of the query that opened it
    /// (throttlers, IO scheduling links, S3 request settings), so each `Read` or `MultiRead` opens its own.
    class PerReadBufferRandomAccessFile : public rocksdb::FSRandomAccessFile
    {
    public:
        PerReadBufferRandomAccessFile(DataPartStoragePtr storage_, String file_name_, uint64_t file_size_)
            : storage(std::move(storage_))
            , file_name(std::move(file_name_))
            , file_size(file_size_)
        {
        }

        /// No alignment, as in `ReadBufferBasedRandomAccessFile`.
        [[nodiscard]] size_t GetRequiredBufferAlignment() const override { return 1; }

        rocksdb::IOStatus Read(
            uint64_t offset,
            size_t n,
            const rocksdb::IOOptions & options,
            rocksdb::Slice * result,
            char * scratch,
            rocksdb::IODebugContext * dbg) const override
        {
            try
            {
                /// The open reads through here; storage reads allocate memory that is not the reader's (filesystem cache
                /// entries), so a thread-level block keeps it out of the open's measurement. Queries are still charged.
                MemoryTrackerBlockerInThread not_measured(VariableContext::Thread);
                ReadBufferBasedRandomAccessFile file(openPositionalBuffer(*storage, file_name, n), file_size);
                return file.Read(offset, n, options, result, scratch, dbg);
            }
            catch (...)
            {
                return rocksdb::IOStatus::IOError(getCurrentExceptionMessage(/*with_stacktrace=*/false));
            }
        }

        /// One buffer for the whole batch, sized to the largest request.
        rocksdb::IOStatus MultiRead(
            rocksdb::FSReadRequest * reqs,
            size_t num_reqs,
            const rocksdb::IOOptions & options,
            rocksdb::IODebugContext * dbg) override
        {
            try
            {
                size_t max_read_size = 0;
                for (size_t i = 0; i < num_reqs; ++i)
                    max_read_size = std::max(max_read_size, reqs[i].len);

                ReadBufferBasedRandomAccessFile file(openPositionalBuffer(*storage, file_name, max_read_size), file_size);
                return file.MultiRead(reqs, num_reqs, options, dbg);
            }
            catch (...)
            {
                return rocksdb::IOStatus::IOError(getCurrentExceptionMessage(/*with_stacktrace=*/false));
            }
        }

    private:
        const DataPartStoragePtr storage;
        const String file_name;
        const uint64_t file_size;
    };

    /// Read-only `FileSystem` that opens files through `IDataPartStorage`, so
    /// remote SSTs are read in place. Only random-access is
    /// supported; everything else returns `NotSupported`.
    class ReadBufferFileSystem : public rocksdb::FileSystem
    {
    public:
        ReadBufferFileSystem(DataPartStoragePtr storage_, bool shared_across_queries_)
            : storage(std::move(storage_))
            , shared_across_queries(shared_across_queries_)
        {
        }

        [[nodiscard]] const char * Name() const override { return "ReadBufferFileSystem"; }

        rocksdb::IOStatus NewRandomAccessFile(
            const std::string & f,
            const rocksdb::FileOptions &,
            std::unique_ptr<rocksdb::FSRandomAccessFile> * r,
            rocksdb::IODebugContext *) override
        {
            try
            {
                const uint64_t file_size = storage->getFileSize(f);
                if (shared_across_queries)
                    *r = std::make_unique<PerReadBufferRandomAccessFile>(storage, f, file_size);
                else
                    *r = std::make_unique<ReadBufferBasedRandomAccessFile>(openPositionalBuffer(*storage, f, file_size), file_size);
                return rocksdb::IOStatus::OK();
            }
            catch (...)
            {
                return rocksdb::IOStatus::IOError(getCurrentExceptionMessage(/*with_stacktrace=*/false));
            }
        }

        rocksdb::IOStatus FileExists(
            const std::string & f,
            const rocksdb::IOOptions &,
            rocksdb::IODebugContext *) override
        {
            try
            {
                return storage->existsFile(f) ? rocksdb::IOStatus::OK() : rocksdb::IOStatus::NotFound();
            }
            catch (...)
            {
                return rocksdb::IOStatus::IOError(getCurrentExceptionMessage(/*with_stacktrace=*/false));
            }
        }

        rocksdb::IOStatus GetFileSize(
            const std::string & f,
            const rocksdb::IOOptions &,
            uint64_t * res,
            rocksdb::IODebugContext *) override
        {
            try
            {
                *res = storage->getFileSize(f);
                return rocksdb::IOStatus::OK();
            }
            catch (...)
            {
                return rocksdb::IOStatus::IOError(getCurrentExceptionMessage(/*with_stacktrace=*/false));
            }
        }

        /// Unsupported: this file system is read-only and random-access only.
        ROCKSDB_IO_NOT_SUPPORTED(NewSequentialFile,
            const std::string &, const rocksdb::FileOptions &,
            std::unique_ptr<rocksdb::FSSequentialFile> *, rocksdb::IODebugContext *)
        ROCKSDB_IO_NOT_SUPPORTED(NewWritableFile,
            const std::string &, const rocksdb::FileOptions &,
            std::unique_ptr<rocksdb::FSWritableFile> *, rocksdb::IODebugContext *)
        ROCKSDB_IO_NOT_SUPPORTED(NewDirectory,
            const std::string &, const rocksdb::IOOptions &,
            std::unique_ptr<rocksdb::FSDirectory> *, rocksdb::IODebugContext *)
        ROCKSDB_IO_NOT_SUPPORTED(GetChildren,
            const std::string &, const rocksdb::IOOptions &,
            std::vector<std::string> *, rocksdb::IODebugContext *)
        ROCKSDB_IO_NOT_SUPPORTED(DeleteFile,
            const std::string &, const rocksdb::IOOptions &, rocksdb::IODebugContext *)
        ROCKSDB_IO_NOT_SUPPORTED(CreateDir,
            const std::string &, const rocksdb::IOOptions &, rocksdb::IODebugContext *)
        ROCKSDB_IO_NOT_SUPPORTED(CreateDirIfMissing,
            const std::string &, const rocksdb::IOOptions &, rocksdb::IODebugContext *)
        ROCKSDB_IO_NOT_SUPPORTED(DeleteDir,
            const std::string &, const rocksdb::IOOptions &, rocksdb::IODebugContext *)
        ROCKSDB_IO_NOT_SUPPORTED(GetFileModificationTime,
            const std::string &, const rocksdb::IOOptions &, uint64_t *, rocksdb::IODebugContext *)
        ROCKSDB_IO_NOT_SUPPORTED(GetAbsolutePath,
            const std::string &, const rocksdb::IOOptions &, std::string *, rocksdb::IODebugContext *)
        ROCKSDB_IO_NOT_SUPPORTED(RenameFile,
            const std::string &, const std::string &, const rocksdb::IOOptions &, rocksdb::IODebugContext *)
        ROCKSDB_IO_NOT_SUPPORTED(LockFile,
            const std::string &, const rocksdb::IOOptions &, rocksdb::FileLock **, rocksdb::IODebugContext *)
        ROCKSDB_IO_NOT_SUPPORTED(UnlockFile,
            rocksdb::FileLock *, const rocksdb::IOOptions &, rocksdb::IODebugContext *)
        ROCKSDB_IO_NOT_SUPPORTED(GetTestDirectory,
            const rocksdb::IOOptions &, std::string *, rocksdb::IODebugContext *)
        ROCKSDB_IO_NOT_SUPPORTED(IsDirectory,
            const std::string &, const rocksdb::IOOptions &, bool *, rocksdb::IODebugContext *)

    private:
        DataPartStoragePtr storage;
        bool shared_across_queries;
    };
}

#undef ROCKSDB_IO_NOT_SUPPORTED

SSTFileReader::SSTFileReader(
    const DataPartStoragePtr & storage,
    const String & sst_file_name,
    bool shared_across_queries,
    const std::shared_ptr<rocksdb::Cache> & block_cache)
    : reads_through_block_cache(block_cache != nullptr)
{
    sst_env = rocksdb::NewCompositeEnv(std::make_shared<ReadBufferFileSystem>(storage, shared_across_queries));

    /// Bloom policy must match `SSTIndexWriter`.
    rocksdb::Options options;
    options.env = sst_env.get();
    rocksdb::BlockBasedTableOptions block_based;
    block_based.filter_policy.reset(
        rocksdb::NewBloomFilterPolicy(SSTIndexWriter::BLOOM_BITS_PER_KEY));
    block_based.block_cache = block_cache;
    block_based.no_block_cache = !block_cache;
    options.table_factory.reset(rocksdb::NewBlockBasedTableFactory(block_based));

    auto reader = std::make_unique<rocksdb::SstFileReader>(options);
    auto status = reader->Open(sst_file_name);
    if (!status.ok())
        /// A corruption is damage to the file itself (rebuildable); anything else may be transient.
        throw Exception(status.IsCorruption() ? ErrorCodes::CORRUPTED_DATA : ErrorCodes::CANNOT_OPEN_FILE,
            "Failed to open UNIQUE KEY SST `{}`: {}", sst_file_name, status.ToString());
    index_reader = std::move(reader);

    if (shared_across_queries)
        readKeyRange();
}

void SSTFileReader::readKeyRange()
{
    /// Not filling the block cache keeps the two blocks read here out of a cached reader's measured weight.
    rocksdb::ReadOptions read_options;
    read_options.fill_cache = false;
    std::unique_ptr<rocksdb::Iterator> it(index_reader->NewIterator(read_options));
    it->SeekToFirst();
    if (!it->Valid())
        return;
    String min_key = it->key().ToString();
    it->SeekToLast();
    if (it->Valid())
        key_range = SSTKeyRange{.min_key = std::move(min_key), .max_key = it->key().ToString()};
}

std::vector<rocksdb::Status> SSTFileReader::multiGet(
    const std::vector<rocksdb::Slice> & keys, std::vector<String> & values_out) const
{
    if (keys.empty())
    {
        values_out.clear();
        return {};
    }

    /// `SstFileReader::MultiGet` only `assert`s its 32-key cap; over-limit
    /// input is UB in release builds, so the bound is enforced here instead.
    if (keys.size() > PROBE_BATCH_SIZE)
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "UNIQUE KEY SST MultiGet called with {} keys, cap is {}", keys.size(), PROBE_BATCH_SIZE);

    /// With a block cache `MultiGet` allocates as the server: the blocks it reads in stay in the cache, and it frees the
    /// rest before returning. Its results are the caller's, so they go into vectors sized outside the scope.
    values_out.resize(keys.size());
    std::vector<rocksdb::Status> statuses(keys.size());
    {
        std::optional<ServerOwnedMemoryScope> server_owned;
        if (reads_through_block_cache)
            server_owned.emplace();
        const auto read_statuses = index_reader->MultiGet(rocksdb::ReadOptions(), keys, &values_out);
        statuses.assign(read_statuses.begin(), read_statuses.end());
    }
    if (statuses.size() != keys.size() || values_out.size() != keys.size())
        throw Exception(ErrorCodes::ROCKSDB_ERROR,
            "UNIQUE KEY SST MultiGet returned {} statuses / {} values for {} keys",
            statuses.size(), values_out.size(), keys.size());

    /// A miss is `NotFound`; any other error is a read error - fail closed.
    for (const auto & status : statuses)
        if (!status.ok() && !status.IsNotFound())
            throw Exception(ErrorCodes::ROCKSDB_ERROR,
                "Failed to MultiGet from UNIQUE KEY SST: {}", status.ToString());

    return statuses;
}

void SSTFileReader::mayMatch(const std::vector<rocksdb::Slice> & keys, bool * results) const
{
    index_reader->MayMatch(rocksdb::ReadOptions(), keys.data(), keys.size(), results);
}

std::shared_ptr<const rocksdb::TableProperties> SSTFileReader::getProperties() const
{
    return index_reader->GetTableProperties();
}

rocksdb::Status SSTFileReader::verifyChecksum() const
{
    return index_reader->VerifyChecksum();
}

SSTFileReaderPtr openSSTReaderFromStorage(
    const DataPartStoragePtr & storage, const String & sst_file_name, const std::shared_ptr<rocksdb::Cache> & block_cache)
{
    return std::make_shared<SSTFileReader>(storage, sst_file_name, /*shared_across_queries=*/false, block_cache);
}

SSTFileReaderPtr openCachedSSTReaderFromStorage(
    const DataPartStoragePtr & storage, const String & sst_file_name, const std::shared_ptr<rocksdb::Cache> & block_cache)
{
    /// The open is charged to a tracker of its own under the server's instead of the query's, and that tracker
    /// measures what the reader keeps: the RocksDB env, options and table reader, and the index and filter blocks.
    MemoryTracker open_tracker(&total_memory_tracker, VariableContext::Thread, /*log_peak_memory_usage_in_destructor_=*/false);
    SSTFileReader * reader = nullptr;
    {
        MemoryTrackerSwitcher charged_to_the_open(&open_tracker);
        reader = new SSTFileReader(storage, sst_file_name, /*shared_across_queries=*/true, block_cache);
    }
    /// The measurement can undercount (a blocked tracker), so the weight is floored at the preloaded index and filter blocks.
    const auto properties = reader->getProperties();
    chassert(properties);
    const size_t measured = std::max<Int64>(open_tracker.get(), 0);
    reader->memory_usage = std::max<size_t>(measured, properties->index_size + properties->filter_size);

    /// Not `makeServerOwned`: its scope would hide the open from the measurement.
    return SSTFileReaderPtr(
        reader,
        [](const SSTFileReader * cached_reader)
        {
            /// The free runs in whichever query drops the last reference.
            ServerOwnedMemoryScope not_credited_to_the_query;
            delete cached_reader;
        },
        ServerOwnedAllocator<SSTFileReader>());
}

SSTProbeTargetPart::SSTProbeTargetPart(
    MergeTreeDataPartPtr part_,
    std::shared_ptr<const DeleteBitmap> pinned_bitmap_,
    SSTFileReaderPtr reader_)
    : part(std::move(part_))
    , pinned_bitmap(std::move(pinned_bitmap_))
    , reader(std::move(reader_))
{
}

void SSTProbeTargetPart::findRowIndexBatch(
    const EncodedKeyBatch & encoded_keys,
    std::vector<std::optional<UInt64>> & out) const
{
    out.assign(encoded_keys.keys.size(), std::nullopt);

    /// Fail closed: `NOT_FOUND` must mean "no active part holds the key", never
    /// "could not read this part" - a silent miss could let a duplicate through.
    if (!reader)
        throw Exception(ErrorCodes::CANNOT_OPEN_FILE,
            "UNIQUE KEY SST probe target has no readable index (invalid reader)");

    /// A range that misses the batch's bounds means no key of the batch can be in the part.
    const auto & range = reader->getKeyRange();
    if (range && (encoded_keys.max_key < range->min_key || range->max_key < encoded_keys.min_key))
    {
        ProfileEvents::increment(ProfileEvents::UniqueKeyProbeKeysOutOfRange, encoded_keys.keys.size());
        return;
    }

    std::vector<rocksdb::Slice> keys;
    keys.reserve(encoded_keys.keys.size());
    for (const auto & key : encoded_keys.keys)
        keys.emplace_back(key.data(), key.size());
    /// Each `MultiGet` call pays a per-key setup before its filter check, so the bloom filter is checked
    /// once for the whole batch and only keys that may match go to `multiGet`.
    const auto may_match = std::make_unique<bool[]>(keys.size());
    reader->mayMatch(keys, may_match.get());
    std::vector<size_t> may_match_indexes;
    may_match_indexes.reserve(keys.size());
    for (size_t i = 0; i < keys.size(); ++i)
        if (may_match[i])
            may_match_indexes.push_back(i);

    /// Chunk buffers are reused across chunks; all state is call-local.
    std::vector<rocksdb::Slice> chunk_keys;
    chunk_keys.reserve(PROBE_BATCH_SIZE);
    std::vector<String> chunk_values;

    const size_t n = may_match_indexes.size();
    for (size_t begin = 0; begin < n; begin += PROBE_BATCH_SIZE)
    {
        const size_t end = std::min(begin + PROBE_BATCH_SIZE, n);
        chunk_keys.clear();
        for (size_t i = begin; i < end; ++i)
            chunk_keys.push_back(keys[may_match_indexes[i]]);

        chunk_values.clear();
        const auto statuses = reader->multiGet(chunk_keys, chunk_values);

        for (size_t c = 0; c < chunk_keys.size(); ++c)
        {
            /// `multiGet` throws on read errors; a miss is `NotFound`.
            if (!statuses[c].ok())
                continue;

            const UInt64 row_number = decodeRowNumberBE(chunk_values[c].data(), chunk_values[c].size());
            /// Out-of-range row means a corrupt SST - fail closed.
            /// TODO(unique-key): enforce this once the probe factory passes a non-null part.
            if (part && row_number >= part->rows_count)
                throw Exception(ErrorCodes::CORRUPTED_DATA,
                    "UNIQUE KEY SST points at row {} but part '{}' has only {} rows",
                    row_number, part->name, part->rows_count);
            out[may_match_indexes[begin + c]] = row_number;
        }
    }
}

bool SSTProbeTargetPart::isRowDead(UInt64 row_number) const
{
    return pinned_bitmap && pinned_bitmap->contains(row_number);
}

}

#endif
