#pragma once

#include "config.h"

#include <Storages/MergeTree/UniqueKey/UniqueKeyProbe.h>

#include <base/types.h>

#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

/// This whole translation unit is RocksDB-only: the SST backend is unavailable
/// without RocksDB, and its only caller (the probe factory / gtests) is guarded.
#if USE_ROCKSDB

#include <rocksdb/env.h>
#include <rocksdb/sst_file_reader.h>

#include <Storages/MergeTree/IDataPartStorage.h>

namespace DB
{

class IMergeTreeDataPart;
class DeleteBitmap;

/// Probe window size, matching RocksDB's per-call `MultiGet` cap.
constexpr size_t PROBE_BATCH_SIZE = 32;

/// Smallest and largest key of an SST, in its byte order.
struct SSTKeyRange
{
    String min_key;
    String max_key;
};

/// Reads a part's `unique_key_index.sst` through `IDataPartStorage` via a custom
/// RocksDB `Env`, so remote (S3 etc.) disks work as well. Data blocks go through `block_cache`
/// when it is set (the server's UNIQUE KEY index cache), and a lookup then allocates as the server; index and filter
/// blocks stay in the reader.
/// Load-time validation passes no cache: it would only pollute it.
/// The reader reads through one buffer opened with the opening query's read settings, so it must
/// not outlive that query. With `shared_across_queries` every read opens its own buffer instead.
class SSTFileReader
{
public:
    SSTFileReader(
        const DataPartStoragePtr & storage,
        const String & sst_file_name,
        bool shared_across_queries = false,
        const std::shared_ptr<rocksdb::Cache> & block_cache = nullptr);

    /// Single-chunk lookup of at most `PROBE_BATCH_SIZE` keys (more throws;
    /// empty is a no-op). Keys may be in any order - RocksDB sorts them
    /// internally and both outputs stay aligned with `keys`. One status per
    /// key: a miss is `NotFound`, other errors throw (fail closed).
    std::vector<rocksdb::Status> multiGet(const std::vector<rocksdb::Slice> & keys, std::vector<String> & values_out) const;

    /// Bloom filter check of any number of keys, with no file reads: `results[i]` false means `keys[i]` is absent;
    /// true means it may be present or the filter cannot answer.
    void mayMatch(const std::vector<rocksdb::Slice> & keys, bool * results) const;

    [[nodiscard]] std::shared_ptr<const rocksdb::TableProperties> getProperties() const;

    /// Read at open by a reader with `shared_across_queries`; `std::nullopt` for other readers, an empty SST or a read error.
    [[nodiscard]] const std::optional<SSTKeyRange> & getKeyRange() const { return key_range; }

    /// Bytes the reader keeps, measured at its open by `openCachedSSTReaderFromStorage`; 0 for other readers.
    /// The reader cache's weight.
    [[nodiscard]] size_t memoryUsage() const { return memory_usage; }

    /// Delegates to `SstFileReader::VerifyChecksum` - re-reads every block.
    [[nodiscard]] rocksdb::Status verifyChecksum() const;

private:
    /// Declared before `index_reader` so the Env outlives the reader.
    std::unique_ptr<rocksdb::Env> sst_env;
    std::unique_ptr<rocksdb::SstFileReader> index_reader;
    size_t memory_usage = 0;
    const bool reads_through_block_cache;
    std::optional<SSTKeyRange> key_range;

    /// Two seeks; only shared readers pay them, since only they are probed often enough to repay them.
    void readKeyRange();

    friend std::shared_ptr<const SSTFileReader>
    openCachedSSTReaderFromStorage(const DataPartStoragePtr &, const String &, const std::shared_ptr<rocksdb::Cache> &);
};

using SSTFileReaderPtr = std::shared_ptr<const SSTFileReader>;

/// Never returns null. Open failure throws `CORRUPTED_DATA` (corruption - caller may rebuild)
/// or `CANNOT_OPEN_FILE` (possibly transient - keep file).
SSTFileReaderPtr openSSTReaderFromStorage(
    const DataPartStoragePtr & storage, const String & sst_file_name, const std::shared_ptr<rocksdb::Cache> & block_cache = nullptr);

/// A shared reader for the reader cache. Its memory is the server's, not the opening query's.
SSTFileReaderPtr openCachedSSTReaderFromStorage(
    const DataPartStoragePtr & storage, const String & sst_file_name, const std::shared_ptr<rocksdb::Cache> & block_cache = nullptr);

/// `IProbeTargetPart` backed by `unique_key_index.sst`. The SST's embedded
/// bloom filter short-circuits absent keys.
class SSTProbeTargetPart : public IProbeTargetPart
{
public:
    /// `part_` may be nullptr (the lookup itself needs only the reader).
    SSTProbeTargetPart(
        MergeTreeDataPartPtr part_,
        std::shared_ptr<const DeleteBitmap> pinned_bitmap_,
        SSTFileReaderPtr reader_);

    void findRowIndexBatch(
        const EncodedKeyBatch & encoded_keys,
        std::vector<std::optional<UInt64>> & out) const override;

    [[nodiscard]] bool isRowDead(UInt64 row_number) const override;
    [[nodiscard]] const MergeTreeDataPartPtr & getUnderlyingPart() const override { return part; }

private:
    MergeTreeDataPartPtr part;
    std::shared_ptr<const DeleteBitmap> pinned_bitmap;
    SSTFileReaderPtr reader;
};

}

#endif
