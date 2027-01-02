#include <Storages/MergeTree/UniqueKey/SSTIndexWriter.h>

#include <Columns/ColumnSparse.h>
#include <Columns/IColumn.h>
#include <Core/SettingsEnums.h>
#include <Core/SortDescription.h>
#include <DataTypes/IDataType.h>
#include <Interpreters/Context.h>
#include <Interpreters/sortBlock.h>
#include <Storages/MergeTree/IDataPartStorage.h>
#include <Storages/MergeTree/UniqueKey/UniqueKeyEncoding.h>
#include <Storages/StorageInMemoryMetadata.h>

#include <base/scope_guard.h>
#include <Common/CurrentMemoryTracker.h>
#include <Common/Exception.h>
#include <Common/ProfileEvents.h>
#include <Common/Stopwatch.h>
#include <Common/iota.h>
#include <Common/logger_useful.h>
#include <IO/HashingWriteBuffer.h>
#include <IO/WriteBufferFromFileBase.h>
#include <IO/WriteSettings.h>

namespace ProfileEvents
{
    extern const Event UniqueKeySSTWriteMicroseconds;
    extern const Event UniqueKeyShadowedRowsInBlock;
}

#include "config.h"

#if USE_ROCKSDB
#include <rocksdb/env.h>
#include <rocksdb/file_system.h>
#include <rocksdb/filter_policy.h>
#include <rocksdb/options.h>
#include <rocksdb/slice.h>
#include <rocksdb/sst_file_writer.h>
#include <rocksdb/status.h>
#include <rocksdb/table.h>
/// RocksDB internals for the filter builder, found through the `-I` in src/CMakeLists.txt.
#pragma clang diagnostic push
#pragma clang diagnostic ignored "-Wimplicit-int-float-conversion"
#pragma clang diagnostic ignored "-Wreserved-macro-identifier"
#include <table/block_based/filter_policy_internal.h>
#include <util/bloom_impl.h>
#include <util/hash.h>
#pragma clang diagnostic pop
#endif

#include <algorithm>
#include <array>
#include <atomic>
#include <cstring>
#include <limits>
#include <span>
#include <string>
#include <vector>


namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int CORRUPTED_DATA;
    extern const int LOGICAL_ERROR;
    extern const int CANNOT_WRITE_TO_FILE_DESCRIPTOR;
    extern const int SUPPORT_IS_DISABLED;
    extern const int VIOLATED_CONSTRAINT;
    extern const int LIMIT_EXCEEDED;
}

const char * const SSTIndexWriter::FILE_NAME = "unique_key_index.sst";

#if USE_ROCKSDB

/// Declares a `rocksdb::FileSystem` method override that unconditionally
/// returns `NotSupported`. `WriteBufferFileSystem` implements only the one
/// operation `SstFileWriter` needs; everything else is fail-closed. Scoped to
/// this file: `#undef`-ed right after the class.
#define ROCKSDB_IO_NOT_SUPPORTED(name, ...) \
    rocksdb::IOStatus name(__VA_ARGS__) override { return rocksdb::IOStatus::NotSupported(); }

namespace
{

void encodeRowNumberBE(UInt32 row_number, char out[4])
{
    out[0] = static_cast<char>((row_number >> 24) & 0xFF);
    out[1] = static_cast<char>((row_number >> 16) & 0xFF);
    out[2] = static_cast<char>((row_number >> 8) & 0xFF);
    out[3] = static_cast<char>(row_number & 0xFF);
}

/// Builds the filter `NewBloomFilterPolicy` builds, but allocates it for `expected_keys` up front and sets each key's
/// bits as the key is added, so the writer keeps no 8-byte hash per key until `Finish`. For exactly that many keys the
/// filter block is byte-identical; more keys raise the false positive rate, fewer lower it.
class UniqueKeyBloomFilterBitsBuilder final : public rocksdb::FilterBitsBuilder
{
public:
    UniqueKeyBloomFilterBitsBuilder(std::unique_ptr<rocksdb::FilterBitsBuilder> builtin_builder_, size_t expected_keys)
        : builtin_builder(std::move(builtin_builder_))
        , len_with_metadata(builtin_builder->CalculateSpace(expected_keys))
        , len(static_cast<uint32_t>(len_with_metadata - METADATA_LEN))
        /// The built-in builder's probe count under `optimize_filters_for_memory`, which is on by default.
        , num_probes(rocksdb::FastLocalBloomImpl::ChooseNumProbes(static_cast<int>(uint64_t{len} * 8000 / expected_keys)))
        , filter(new char[len_with_metadata]())
    {
    }

    /// Prefetches the key's cache line now and sets its bits `pending.size()` keys later.
    void AddKey(const rocksdb::Slice & key) override
    {
        const uint64_t hash = rocksdb::GetSliceHash64(key);
        const size_t added = num_keys.load(std::memory_order_relaxed);
        PendingKey & slot = pending[added % pending.size()];
        if (added >= pending.size())
            setBits(slot);
        rocksdb::FastLocalBloomImpl::PrepareHash(rocksdb::Lower32of64(hash), len, filter.get(), &slot.byte_offset);
        slot.hash = rocksdb::Upper32of64(hash);
        num_keys.store(added + 1, std::memory_order_relaxed);
    }

    /// RocksDB calls this only with a prefix extractor, which `makeSSTOptions` never sets.
    void AddKeyAndAlt(const rocksdb::Slice &, const rocksdb::Slice &) override { UNREACHABLE(); }

    size_t EstimateEntriesAdded() override { return num_keys.load(std::memory_order_relaxed); }

    using rocksdb::FilterBitsBuilder::Finish;

    rocksdb::Slice Finish(std::unique_ptr<const char[]> * buf) override
    {
        for (size_t i = 0; i < std::min(num_keys.load(std::memory_order_relaxed), pending.size()); ++i)
            setBits(pending[i]);
        /// The built-in FastLocalBloom metadata: markers -1 and 0, then the probe count.
        filter[len] = static_cast<char>(-1);
        filter[len + 1] = 0;
        filter[len + 2] = static_cast<char>(num_probes);
        const rocksdb::Slice result(filter.get(), len_with_metadata);
        *buf = std::move(filter);
        return result;
    }

    size_t ApproximateNumEntries(size_t bytes) override { return builtin_builder->ApproximateNumEntries(bytes); }
    size_t CalculateSpace(size_t num_entries) override { return builtin_builder->CalculateSpace(num_entries); }
    double EstimatedFpRate(size_t num_entries, size_t bytes) override { return builtin_builder->EstimatedFpRate(num_entries, bytes); }

private:
    struct PendingKey
    {
        uint32_t hash = 0;
        uint32_t byte_offset = 0;
    };

    void setBits(const PendingKey & key)
    {
        rocksdb::FastLocalBloomImpl::AddHashPrepared(key.hash, num_probes, filter.get() + key.byte_offset);
    }

    static constexpr size_t METADATA_LEN = 5;

    const std::unique_ptr<rocksdb::FilterBitsBuilder> builtin_builder;
    const size_t len_with_metadata;
    const uint32_t len;
    const int num_probes;
    std::unique_ptr<char[]> filter;
    /// Atomic as in the built-in builder: parallel compression reads the count from another thread.
    std::atomic<size_t> num_keys = 0;
    /// Keys whose cache line is prefetched and whose bits are not set yet.
    std::array<PendingKey, 8> pending;
};

/// Writes `UniqueKeyBloomFilterBitsBuilder`'s filter in the built-in policy's format. `CompatibilityName` forwards, so
/// readers with `NewBloomFilterPolicy` find the block; `Name` is this policy's own.
class UniqueKeyBloomFilterPolicy final : public rocksdb::FilterPolicy
{
public:
    explicit UniqueKeyBloomFilterPolicy(size_t expected_keys_)
        : expected_keys(expected_keys_)
    {
    }

    [[nodiscard]] const char * Name() const override { return "UniqueKeyBloomFilterPolicy"; }
    [[nodiscard]] const char * CompatibilityName() const override { return builtin_policy->CompatibilityName(); }

    [[nodiscard]] rocksdb::FilterBitsReader * GetFilterBitsReader(const rocksdb::Slice & contents) const override
    {
        return builtin_policy->GetFilterBitsReader(contents);
    }

    /// The builder sizes one filter for the whole SST, so `Finish` must run once per file, not per partition.
    [[nodiscard]] rocksdb::FilterBitsBuilder * GetBuilderWithContext(const rocksdb::FilterBuildingContext & context) const override
    {
        chassert(!context.table_options.partition_filters);
        return new UniqueKeyBloomFilterBitsBuilder(
            std::unique_ptr<rocksdb::FilterBitsBuilder>(builtin_policy->GetBuilderWithContext(context)), expected_keys);
    }

private:
    const std::unique_ptr<const rocksdb::FilterPolicy> builtin_policy{rocksdb::NewBloomFilterPolicy(SSTIndexWriter::BLOOM_BITS_PER_KEY)};
    const size_t expected_keys;
};

rocksdb::Options makeSSTOptions(rocksdb::Env * env, size_t expected_keys)
{
    /// LZ4 compression; 32 KiB block size; embedded bloom filter (~1% FPR at the expected key count).
    rocksdb::Options options;
    options.env = env;
    options.compression = rocksdb::kLZ4Compression;
    rocksdb::BlockBasedTableOptions block_based;
    block_based.filter_policy.reset(expected_keys
        ? new UniqueKeyBloomFilterPolicy(expected_keys)
        : rocksdb::NewBloomFilterPolicy(SSTIndexWriter::BLOOM_BITS_PER_KEY));
    block_based.block_size = 32 * 1024;
    options.table_factory.reset(rocksdb::NewBlockBasedTableFactory(block_based));
    return options;
}

/// RocksDB allocates the Bloom filter through `operator new`, which the memory tracker counts but does not refuse;
/// reserving its size first throws `MEMORY_LIMIT_EXCEEDED` instead of passing the limit.
void reserveBloomFilter(size_t keys)
{
    const auto filter_bytes = static_cast<Int64>(static_cast<double>(keys) * SSTIndexWriter::BLOOM_BITS_PER_KEY / 8);
    std::ignore = CurrentMemoryTracker::alloc(filter_bytes);
    std::ignore = CurrentMemoryTracker::free(filter_bytes);
}

LoggerPtr getWriterLogger()
{
    return getLogger("SSTIndexWriter");
}

/// RocksDB SST needs strictly-ascending keys; when UK is a non-Nullable
/// ascending prefix of ORDER BY the block is already sorted by UK, so the
/// sorted writer can take it as-is and skip the re-sort.
bool isBlockSortedByUniqueKey(
    const Names & uk_names, const Names & sort_names,
    const std::vector<bool> & sort_reverse_flags, const Block & block)
{
    if (uk_names.size() > sort_names.size())
        return false;
    for (size_t i = 0; i < uk_names.size(); ++i)
        if (uk_names[i] != sort_names[i])
            return false;
    /// A descending ORDER BY column on the UK prefix would feed RocksDB
    /// decreasing keys, so the block is not sorted by UK in that case.
    for (size_t i = 0; i < uk_names.size(); ++i)
        if (i < sort_reverse_flags.size() && sort_reverse_flags[i])
            return false;
    for (const auto & name : uk_names)
        if (block.getByName(name).type->isNullable())
            return false;
    return true;
}

class WriteBufferWritableFile : public rocksdb::FSWritableFile
{
public:
    explicit WriteBufferWritableFile(WriteBuffer & write_buffer_)
        : write_buffer(write_buffer_)
        , file_size(0)
    {
    }

    rocksdb::IOStatus Append(
        const rocksdb::Slice & data,
        const rocksdb::IOOptions &,
        rocksdb::IODebugContext *) override
    {
        try
        {
            write_buffer.write(data.data(), data.size());
            file_size += data.size();
            return rocksdb::IOStatus::OK();
        }
        catch (...)
        {
            auto error_msg = getCurrentExceptionMessage(true);
            return rocksdb::IOStatus::IOError("Failed to write data: " + error_msg);
        }
    }

    rocksdb::IOStatus Close(const rocksdb::IOOptions &, rocksdb::IODebugContext *) override
    {
        return rocksdb::IOStatus::OK();
    }

    rocksdb::IOStatus Flush(const rocksdb::IOOptions &, rocksdb::IODebugContext *) override
    {
        return rocksdb::IOStatus::OK();
    }

    rocksdb::IOStatus Sync(const rocksdb::IOOptions &, rocksdb::IODebugContext *) override
    {
        return rocksdb::IOStatus::OK();
    }

    uint64_t GetFileSize(const rocksdb::IOOptions &, rocksdb::IODebugContext *) override
    {
        return file_size;
    }

private:
    WriteBuffer & write_buffer;
    uint64_t file_size;
};

/// A minimal RocksDB `FileSystem` that only knows how to hand out a
/// single writable file backed by a ClickHouse `WriteBuffer`. Everything
/// else is `NotSupported` — `SstFileWriter` needs nothing more.
class WriteBufferFileSystem : public rocksdb::FileSystem
{
public:
    explicit WriteBufferFileSystem(WriteBuffer * write_buffer_)
        : write_buffer(write_buffer_)
    {
    }

    [[nodiscard]] const char * Name() const override { return "UniqueKeySSTFileSystem"; }

    rocksdb::IOStatus NewWritableFile(
        const std::string &,
        const rocksdb::FileOptions &,
        std::unique_ptr<rocksdb::FSWritableFile> * r,
        rocksdb::IODebugContext *) override
    {
        if (!write_buffer)
            return rocksdb::IOStatus::InvalidArgument("WriteBuffer not set");
        *r = std::make_unique<WriteBufferWritableFile>(*write_buffer);
        return rocksdb::IOStatus::OK();
    }

    /// Unsupported methods — SstFileWriter never calls them.
    ROCKSDB_IO_NOT_SUPPORTED(NewSequentialFile,
        const std::string &, const rocksdb::FileOptions &,
        std::unique_ptr<rocksdb::FSSequentialFile> *, rocksdb::IODebugContext *)
    ROCKSDB_IO_NOT_SUPPORTED(NewRandomAccessFile,
        const std::string &, const rocksdb::FileOptions &,
        std::unique_ptr<rocksdb::FSRandomAccessFile> *, rocksdb::IODebugContext *)
    ROCKSDB_IO_NOT_SUPPORTED(FileExists,
        const std::string &, const rocksdb::IOOptions &, rocksdb::IODebugContext *)
    ROCKSDB_IO_NOT_SUPPORTED(GetFileSize,
        const std::string &, const rocksdb::IOOptions &, uint64_t *, rocksdb::IODebugContext *)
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
    WriteBuffer * write_buffer = nullptr;
};

}

#undef ROCKSDB_IO_NOT_SUPPORTED

struct SSTIndexWriter::Impl
{
    WriteSettings write_settings;
    size_t expected_keys = 0;
    /// Target file in the part storage. Opened lazily on the first
    /// `addEncoded` so an empty input produces no `.sst` file.
    std::unique_ptr<WriteBufferFromFileBase> out_file;
    /// Hashing wrapper over `out_file` so checksum is computed during write.
    std::unique_ptr<HashingWriteBuffer> hashing_out;
    /// Custom RocksDB env that redirects SST writes into `hashing_out`.
    std::unique_ptr<rocksdb::Env> sst_env;
    std::unique_ptr<rocksdb::SstFileWriter> writer;
    bool opened = false;
    bool fsync = false;
    Stopwatch lifetime_watch;
    /// Previous key fed to `addEncoded`, for the adjacent-duplicate check
    /// (callers feed keys in ascending encoded order, so equal keys are adjacent).
    std::string last_key;
    UInt32 last_row_number = 0;
};

#else // !USE_ROCKSDB

struct SSTIndexWriter::Impl
{
};

#endif


SSTIndexWriter::SSTIndexWriter(IDataPartStorage & part_storage_, ContextPtr context, size_t expected_keys)
    : impl(std::make_unique<Impl>())
    , part_storage(part_storage_)
{
#if USE_ROCKSDB
    impl->write_settings = context->getWriteSettings();
    /// Later writes read the file, so it is cached whatever this query's setting is. The disk's
    /// `cache_on_write_operations` still decides.
    impl->write_settings.enable_filesystem_cache_on_write_operations = true;
    if (expected_keys > std::numeric_limits<UInt32>::max())
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "SSTIndexWriter got {} expected keys, but SST row numbers are UInt32", expected_keys);
    impl->expected_keys = expected_keys;
#else
    (void)part_storage; (void)context; (void)expected_keys;
    throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
        "SSTIndexWriter requires RocksDB support (USE_ROCKSDB=1)");
#endif
}

#if USE_ROCKSDB
void SSTIndexWriter::openOutputStreamOnFirstEntry()
{
    if (impl->opened)
        return;

    /// With `expected_keys` the filter is allocated here, when RocksDB opens the table builder.
    if (impl->expected_keys)
        reserveBloomFilter(impl->expected_keys);

    part_storage.createDirectories();
    impl->out_file = part_storage.writeFile(FILE_NAME, DBMS_DEFAULT_BUFFER_SIZE, WriteMode::Rewrite, impl->write_settings);
    impl->hashing_out = std::make_unique<HashingWriteBuffer>(*impl->out_file);

    impl->sst_env = rocksdb::NewCompositeEnv(std::make_shared<WriteBufferFileSystem>(impl->hashing_out.get()));
    impl->writer = std::make_unique<rocksdb::SstFileWriter>(rocksdb::EnvOptions{}, makeSSTOptions(impl->sst_env.get(), impl->expected_keys));

    /// Empty path: the custom filesystem ignores the name and always hands
    /// back the `WriteBuffer`-backed writable file.
    auto status = impl->writer->Open("");
    if (!status.ok())
        throw Exception(ErrorCodes::CANNOT_WRITE_TO_FILE_DESCRIPTOR,
            "SSTIndexWriter: failed to open SST writer for {}: {}",
            FILE_NAME, status.ToString());

    impl->opened = true;
    LOG_DEBUG(getWriterLogger(), "Opened SST writer streaming into part file {}", FILE_NAME);
}
#endif

void SSTIndexWriter::finishAsync(MergeTreeDataPartChecksums & out_checksums, bool fsync)
{
#if USE_ROCKSDB
    if (finalized)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "SSTIndexWriter::finish called twice");

    /// Emitted once per writer, on every exit path (success or throw).
    SCOPE_EXIT({
        ProfileEvents::increment(ProfileEvents::UniqueKeySSTWriteMicroseconds,
            impl->lifetime_watch.elapsedMicroseconds());
    });

    /// Empty input: the output stream was never opened, so no `.sst` is produced.
    if (!impl->out_file)
    {
        LOG_DEBUG(getWriterLogger(), "Finished empty SST (no .sst produced)");
        return;
    }

    /// Without `expected_keys`, `Finish` allocates the whole Bloom filter.
    if (!impl->expected_keys)
        reserveBloomFilter(entries_added);

    /// Close the RocksDB writer (flushes the SST footer through our
    /// `WriteBuffer`-backed file), finalize the hashing wrapper to fix its byte
    /// count and hash, and record them.
    auto status = impl->writer->Finish();
    impl->opened = false;
    if (!status.ok())
        throw Exception(ErrorCodes::CANNOT_WRITE_TO_FILE_DESCRIPTOR,
            "SSTIndexWriter::finish: SstFileWriter::Finish failed for {}: {}",
            FILE_NAME, status.ToString());
    impl->hashing_out->finalize();
    out_checksums.addFile(FILE_NAME, impl->hashing_out->count(), impl->hashing_out->getHash());

    LOG_DEBUG(getWriterLogger(), "Wrote SST {}: {} entries, {} bytes{}",
        FILE_NAME, entries_added, impl->hashing_out->count(), fsync ? ", to be fsynced" : "");

    /// A delayed INSERT keeps one writer per partition until `waitFinished`.
    impl->writer.reset();
    impl->sst_env.reset();
    impl->hashing_out.reset();

    impl->fsync = fsync;
    impl->out_file->preFinalize();
#else
    (void)out_checksums; (void)fsync;
    throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
        "SSTIndexWriter requires RocksDB support (USE_ROCKSDB=1)");
#endif
}

void SSTIndexWriter::waitFinished()
{
#if USE_ROCKSDB
    if (impl->out_file)
    {
        impl->out_file->finalize();
        if (impl->fsync)
            impl->out_file->sync();
    }

    /// `finalized` guards the destructor: the file is committed now.
    finalized = true;
#else
    throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
        "SSTIndexWriter requires RocksDB support (USE_ROCKSDB=1)");
#endif
}

UInt64 SSTIndexWriter::finish(MergeTreeDataPartChecksums & out_checksums, bool fsync)
{
    finishAsync(out_checksums, fsync);
    waitFinished();
    return entries_added;
}

SSTIndexWriter::~SSTIndexWriter()
{
#if USE_ROCKSDB
    /// Not finalized → abandoned on some error path; cancel the live
    /// `WriteBuffer`s so an object-storage writer aborts its multipart
    /// upload instead of leaking it, and so `WriteBuffer`'s destructor does
    /// not assert on a buffer that is neither finalized nor canceled.
    /// Cancel the hashing wrapper first: it sits on top of `out_file`.
    /// On local disk `cancel()` is a no-op and the file created by
    /// `writeFile` remains, so remove it too.
    if (impl && impl->out_file && !finalized)
    {
        if (impl->hashing_out)
            impl->hashing_out->cancel();
        impl->out_file->cancel();
        try
        {
            part_storage.removeFileIfExists(FILE_NAME);
        }
        catch (...)
        {
            tryLogCurrentException(getLogger("SSTIndexWriter"), "Failed to remove abandoned SST index file");
        }
    }
#endif
}

void SSTIndexWriter::addEncoded(const std::string_view & encoded_key, UInt32 row_number)
{
#if USE_ROCKSDB
    if (finalized)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "SSTIndexWriter::addEncoded called on finalized writer");

    openOutputStreamOnFirstEntry();

    /// One entry per key. An INSERT resolves a repeated key before it gets here, so only rows already on disk can
    /// repeat one: a part that predates the UNIQUE KEY, rebuilt at load, or merge sources that break the invariant.
    if (entries_added > 0 && encoded_key == impl->last_key)
        throw Exception(ErrorCodes::CORRUPTED_DATA,
            "The dense index input repeats a key (part rows {} and {})", impl->last_row_number, row_number);

    char value_buf[4];
    encodeRowNumberBE(row_number, value_buf);

    auto status = impl->writer->Put(
        rocksdb::Slice(encoded_key.data(), encoded_key.size()),
        rocksdb::Slice(value_buf, sizeof(value_buf)));

    if (!status.ok())
    {
        /// Keys are fed in sorted order, so RocksDB's `InvalidArgument` after a successful
        /// Put means two rows share a unique key, not a misuse of the writer.
        if (status.IsInvalidArgument() && entries_added > 0)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "UNIQUE KEY dense index: duplicate key encountered while building the index; "
                "the unique-key columns must be distinct (enforced by the insert/upsert path)");

        throw Exception(ErrorCodes::CANNOT_WRITE_TO_FILE_DESCRIPTOR,
            "SSTIndexWriter::addEncoded failed (row_number={}): {}",
            row_number, status.ToString());
    }

    impl->last_key.assign(encoded_key.data(), encoded_key.size());
    impl->last_row_number = row_number;
    ++entries_added;
#else
    (void)encoded_key; (void)row_number;
    throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
        "SSTIndexWriter requires RocksDB support (USE_ROCKSDB=1)");
#endif
}

namespace
{

/// The steps of `writeFromBlock` and `writeFromBlockUnsorted` before `writeSortedKeys`.
SSTIndexWriter::SortedKeys sortKeysFromBlock(
    const Block & block, const Names & unique_key_column_names, const IColumn::Permutation * permutation, size_t max_encoded_size);
SSTIndexWriter::SortedKeys sortKeysFromBlockUnsorted(
    const Block & block, const Names & unique_key_column_names, const IColumn::Permutation * permutation, size_t max_encoded_size);

/// The steps of `write` before `writeSortedKeys`.
SSTIndexWriter::SortedKeys sortKeys(
    const Block & block,
    const Names & uk_names,
    const Names & sort_names,
    const std::vector<bool> & sort_reverse_flags,
    const IColumn::Permutation * permutation,
    UInt64 max_encoded_size)
{
    if (uk_names.empty())
        return {};

#if USE_ROCKSDB
    if (isBlockSortedByUniqueKey(uk_names, sort_names, sort_reverse_flags, block))
        return sortKeysFromBlock(block, uk_names, permutation, max_encoded_size);
    return sortKeysFromBlockUnsorted(block, uk_names, permutation, max_encoded_size);
#else
    (void)sort_names; (void)sort_reverse_flags;
    return sortKeysFromBlock(block, uk_names, permutation, max_encoded_size);
#endif
}

/// Adds one entry per key; a repeated key throws CORRUPTED_DATA.
std::unique_ptr<SSTIndexWriter> addSortedKeys(
    IDataPartStorage & part_storage, const SSTIndexWriter::SortedKeys & keys, ContextPtr context)
{
    auto writer = std::make_unique<SSTIndexWriter>(part_storage, context, keys.encoded.size());
    for (size_t i = 0; i < keys.encoded.size(); ++i)
        writer->addEncoded(keys.encoded[i], keys.part_offsets[i]);
    return writer;
}

UInt64 writeSortedKeys(
    IDataPartStorage & part_storage,
    const SSTIndexWriter::SortedKeys & keys,
    MergeTreeDataPartChecksums & out_checksums,
    bool fsync,
    ContextPtr context)
{
    if (keys.encoded.empty())
        return 0;

    return addSortedKeys(part_storage, keys, context)->finish(out_checksums, fsync);
}

/// A key the block repeats keeps one row: `overwrite` the last in block order, `ignore` the first; `abort` refuses
/// the block. The part offsets of the other rows go to `shadowed_rows`.
void deduplicateRepeatedKeys(
    SSTIndexWriter::SortedKeys & keys,
    const IColumn::Permutation * permutation,
    UniqueKeyConflictAction action,
    std::vector<UInt32> & shadowed_rows)
{
    auto & [encoded, part_offsets] = keys;
    const auto block_row = [&](UInt32 part_offset) { return permutation ? (*permutation)[part_offset] : part_offset; };
    size_t kept_entries = 0;
    for (size_t begin = 0, end = 0; begin < encoded.size(); begin = end)
    {
        end = begin + 1;
        while (end < encoded.size() && encoded[end] == encoded[begin])
            ++end;

        UInt32 kept = part_offsets[begin];
        if (end - begin > 1)
        {
            if (action == UniqueKeyConflictAction::Abort)
                throw Exception(ErrorCodes::VIOLATED_CONSTRAINT,
                    "UNIQUE KEY constraint violated: the INSERT block repeats a key (block rows {} and {})",
                    block_row(part_offsets[begin]), block_row(part_offsets[begin + 1]));

            const auto run = std::span(part_offsets).subspan(begin, end - begin);
            kept = action == UniqueKeyConflictAction::Overwrite
                ? std::ranges::max(run, {}, block_row) : std::ranges::min(run, {}, block_row);
            for (UInt32 offset : run)
                if (offset != kept)
                    shadowed_rows.push_back(offset);
        }

        if (kept_entries != begin)
            encoded[kept_entries] = std::move(encoded[begin]);
        part_offsets[kept_entries] = kept;
        ++kept_entries;
    }
    encoded.resize(kept_entries);
    part_offsets.resize(kept_entries);
}

/// Takes the part rows other than `shadowed_rows` into `block` in part order, and renumbers the part offsets of
/// `keys` to match.
void removeShadowedRows(
    Block & block, const IColumn::Permutation * permutation, SSTIndexWriter::SortedKeys & keys, const std::vector<UInt32> & shadowed_rows)
{
    const size_t rows = block.rows();
    IColumn::Filter shadowed(rows, 0);
    for (UInt32 part_offset : shadowed_rows)
        shadowed[part_offset] = 1;

    IColumn::Permutation kept_block_rows;
    kept_block_rows.reserve(rows - shadowed_rows.size());
    std::vector<UInt32> new_part_offsets(rows);
    for (size_t part_offset = 0; part_offset < rows; ++part_offset)
    {
        if (shadowed[part_offset])
            continue;
        new_part_offsets[part_offset] = static_cast<UInt32>(kept_block_rows.size());
        kept_block_rows.push_back(permutation ? (*permutation)[part_offset] : part_offset);
    }

    for (auto & part_offset : keys.part_offsets)
        part_offset = new_part_offsets[part_offset];
    for (auto & column : block)
        column.column = column.column->permute(kept_block_rows, kept_block_rows.size());
}

}


UInt64 SSTIndexWriter::write(
    IDataPartStorage & part_storage,
    const Block & block,
    const Names & uk_names,
    const Names & sort_names,
    const std::vector<bool> & sort_reverse_flags,
    const IColumn::Permutation * permutation,
    UInt64 max_encoded_size,
    MergeTreeDataPartChecksums & out_checksums,
    bool fsync,
    ContextPtr context)
{
    const auto keys = sortKeys(block, uk_names, sort_names, sort_reverse_flags, permutation, max_encoded_size);
    return writeSortedKeys(part_storage, keys, out_checksums, fsync, context);
}


SSTIndexWriter::SortedKeys SSTIndexWriter::sortKeysOnInsert(
    Block & block,
    IColumn::Permutation *& permutation,
    const StorageMetadataPtr & metadata_snapshot,
    UInt64 max_encoded_size,
    UniqueKeyConflictAction action)
{
    /// The INSERT block may carry sparse columns, which the key encoding does not take.
    const auto & uk_names = metadata_snapshot->getUniqueKeyColumns();
    for (const auto & name : uk_names)
    {
        auto & column = block.getByName(name).column;
        column = recursiveRemoveSparse(column);
    }

    auto keys = sortKeys(
        block,
        uk_names,
        metadata_snapshot->getSortingKeyColumns(),
        metadata_snapshot->getSortingKeyReverseFlags(),
        permutation,
        max_encoded_size);

    std::vector<UInt32> shadowed_rows;
    deduplicateRepeatedKeys(keys, permutation, action, shadowed_rows);
    if (!shadowed_rows.empty())
    {
        ProfileEvents::increment(ProfileEvents::UniqueKeyShadowedRowsInBlock, shadowed_rows.size());
        removeShadowedRows(block, permutation, keys, shadowed_rows);
        permutation = nullptr;
    }
    return keys;
}


std::unique_ptr<SSTIndexWriter> SSTIndexWriter::writeDenseIndexOnInsert(
    IDataPartStorage & storage,
    const SortedKeys & keys,
    MergeTreeDataPartChecksums & out_checksums,
    bool fsync,
    ContextPtr context)
{
    /// Caller (`MergeTreeDataWriter`) ensures the table has a UNIQUE KEY.
    /// `SSTIndexWriter` accounts for `UniqueKeySSTWriteMicroseconds` itself, and
    /// throws SUPPORT_IS_DISABLED without RocksDB: a UNIQUE KEY INSERT that cannot
    /// build the dense index fails closed rather than publishing a part with no
    /// `unique_key_index.sst`.
    ///
    /// The SST needs Full part storage: load-time rebuild calls `removeFileIfExists`
    /// + `writeFile`, but packed storage only supports these through the writer,
    /// which is not initialized at load/ATTACH time.
    /// (`MergeTreeData::choosePartFormat` forces Full storage for UNIQUE KEY parts.)
    if (storage.getType() != MergeTreeDataPartStorageType::Full)
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "UNIQUE KEY dense index requires full part storage, got part storage type {}",
            storage.getType().toString());
    if (keys.encoded.empty())
        return nullptr;

    auto writer = addSortedKeys(storage, keys, context);
    writer->finishAsync(out_checksums, fsync);
    return writer;
}


UInt64 SSTIndexWriter::writeFromBlock(
    IDataPartStorage & part_storage,
    const Block & block,
    const Names & unique_key_column_names,
    const IColumn::Permutation * permutation,
    size_t max_encoded_size,
    MergeTreeDataPartChecksums & out_checksums,
    bool fsync,
    ContextPtr context)
{
    const auto keys = sortKeysFromBlock(block, unique_key_column_names, permutation, max_encoded_size);
    return writeSortedKeys(part_storage, keys, out_checksums, fsync, context);
}


namespace
{

SSTIndexWriter::SortedKeys sortKeysFromBlock(
    const Block & block,
    const Names & unique_key_column_names,
    const IColumn::Permutation * permutation,
    size_t max_encoded_size)
{
#if USE_ROCKSDB
    if (unique_key_column_names.empty())
        return {};

    /// Reject malformed blocks before the empty-block fast path —
    /// `block.rows()` reports only the first column's size.
    block.checkNumberOfRows();
    if (block.rows() == 0)
        return {};

    Columns uk_columns;
    uk_columns.reserve(unique_key_column_names.size());
    for (const auto & name : unique_key_column_names)
        uk_columns.push_back(block.getByName(name).column);

    const size_t num_rows = block.rows();
    if (permutation && permutation->size() != num_rows)
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "SSTIndexWriter::writeFromBlock: permutation size {} != block rows {}",
            permutation->size(), num_rows);
    if (num_rows > std::numeric_limits<UInt32>::max())
        throw Exception(ErrorCodes::LIMIT_EXCEEDED,
            "SSTIndexWriter::writeFromBlock: part has {} rows, exceeds UInt32 row-number capacity",
            num_rows);

    SSTIndexWriter::SortedKeys keys;
    UniqueKeyEncoding::encodeBlock(uk_columns, permutation, max_encoded_size, keys.encoded);
    keys.part_offsets.resize(num_rows);
    iota(keys.part_offsets.data(), num_rows, UInt32{0});
    return keys;
#else
    (void)block; (void)unique_key_column_names; (void)permutation; (void)max_encoded_size;
    throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
        "SSTIndexWriter::writeFromBlock requires RocksDB support (USE_ROCKSDB=1)");
#endif
}

}


UInt64 SSTIndexWriter::writeFromBlockUnsorted(
    IDataPartStorage & part_storage,
    const Block & block,
    const Names & unique_key_column_names,
    const IColumn::Permutation * permutation,
    size_t max_encoded_size,
    MergeTreeDataPartChecksums & out_checksums,
    bool fsync,
    ContextPtr context)
{
    const auto keys = sortKeysFromBlockUnsorted(block, unique_key_column_names, permutation, max_encoded_size);
    return writeSortedKeys(part_storage, keys, out_checksums, fsync, context);
}


namespace
{

SSTIndexWriter::SortedKeys sortKeysFromBlockUnsorted(
    const Block & block,
    const Names & unique_key_column_names,
    const IColumn::Permutation * permutation,
    size_t max_encoded_size)
{
#if USE_ROCKSDB
    if (unique_key_column_names.empty())
        return {};

    /// See writeFromBlock — same ordering rationale.
    block.checkNumberOfRows();
    if (block.rows() == 0)
        return {};

    const size_t num_rows = block.rows();
    if (permutation && permutation->size() != num_rows)
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "SSTIndexWriter::writeFromBlockUnsorted: permutation size {} != block rows {}",
            permutation->size(), num_rows);
    if (num_rows > std::numeric_limits<UInt32>::max())
        throw Exception(ErrorCodes::LIMIT_EXCEEDED,
            "SSTIndexWriter::writeFromBlockUnsorted: part has {} rows, exceeds UInt32 row-number capacity",
            num_rows);

    Columns uk_columns;
    uk_columns.reserve(unique_key_column_names.size());
    for (const auto & name : unique_key_column_names)
        uk_columns.push_back(block.getByName(name).column);

    /// nulls_direction=1 matches the encoder: NULL flag 0x01 sorts after
    /// non-NULL 0x00, and Float NaN-as-0xFF sorts after non-NaN.
    SortDescription uk_sort_desc;
    uk_sort_desc.reserve(unique_key_column_names.size());
    for (const auto & name : unique_key_column_names)
        uk_sort_desc.emplace_back(name, /*direction=*/1, /*nulls_direction=*/1);

    IColumn::Permutation uk_perm;
    stableGetPermutation(block, uk_sort_desc, uk_perm);
    /// `stableGetPermutation` leaves `uk_perm` empty when every sort
    /// column is `ColumnConst` (rows are already "sorted" by definition).
    /// `encodeBlock` would then index a zero-length permutation; expand
    /// to identity so downstream code stays on the same shape.
    if (uk_perm.empty())
    {
        uk_perm.resize(num_rows);
        for (size_t i = 0; i < num_rows; ++i)
            uk_perm[i] = i;
    }

    SSTIndexWriter::SortedKeys keys;
    UniqueKeyEncoding::encodeBlock(uk_columns, &uk_perm, max_encoded_size, keys.encoded);

    /// Caller's `permutation` maps part_offset → source_row; invert once
    /// so we can look up part_offset by source row.
    std::vector<UInt32> source_to_part_offset(num_rows);
    if (permutation)
        for (size_t i = 0; i < num_rows; ++i)
            source_to_part_offset[(*permutation)[i]] = static_cast<UInt32>(i);
    else
        for (size_t i = 0; i < num_rows; ++i)
            source_to_part_offset[i] = static_cast<UInt32>(i);

    keys.part_offsets.resize(num_rows);
    for (size_t i = 0; i < num_rows; ++i)
        keys.part_offsets[i] = source_to_part_offset[uk_perm[i]];
    return keys;
#else
    (void)block; (void)unique_key_column_names; (void)permutation; (void)max_encoded_size;
    throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
        "SSTIndexWriter::writeFromBlockUnsorted requires RocksDB support (USE_ROCKSDB=1)");
#endif
}

}

}
