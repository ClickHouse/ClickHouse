#pragma once

#include "config.h"

#if USE_VORTEX

#include <Core/BlockMissingValues.h>
#include <Formats/FormatFilterInfo.h>
#include <Formats/FormatParserSharedResources.h>
#include <Formats/FormatSettings.h>
#include <Processors/Formats/IInputFormat.h>
#include <Processors/Formats/ISchemaReader.h>
#include <base/defines.h>
#include <Common/Logger.h>

#include <array>
#include <condition_variable>
#include <Common/MapWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Processors/Formats/Impl/ArrowGeoTypes.h>
#include <Processors/Formats/Impl/Vortex/VortexScanPlanner.h>
#include <mutex>
#include <optional>

struct FFI_VortexRuntime;
struct FFI_VortexReader;
struct FFI_VortexScan;
enum class FFI_VortexTaskQueue : int32_t;

struct FFI_VortexSplit;
struct FFI_VortexColumnView;

namespace DB::Vortex
{
struct VortexReadContext;
class VortexFile;
class VortexMetadataCache;
}

namespace DB::ArrowIPC
{
struct ArrowSchema;
}

namespace DB
{

class ShutdownHelper;

/// Buckets of a Vortex file: bucket `i` has the rows `[i * rows_per_bucket, (i + 1) * rows_per_bucket)`,
/// the last one can be shorter. The number of buckets depends only on the number of rows of the file,
/// so the query condition cache can keep one mark for each bucket of a file version, whatever the
/// columns of the query.
struct VortexFileBucketInfo : public FileBucketInfo
{
    /// Eight zones of the writer, whose blocks are of 8192 rows. The scan does not cut its splits at the
    /// bucket boundaries, so a split can count for two buckets, but the splits of the columns of 8-byte
    /// values mostly end at the bucket boundaries.
    static constexpr UInt64 rows_per_bucket = 65536;

    /// Sorted and unique.
    RowGroupIndices bucket_ids;

    VortexFileBucketInfo() = default;
    explicit VortexFileBucketInfo(RowGroupIndices bucket_ids_) : bucket_ids(std::move(bucket_ids_)) {}

    void serialize(WriteBuffer & buffer, size_t protocol_version) const override;
    void deserialize(ReadBuffer & buffer, size_t protocol_version) override;
    [[nodiscard]] String getIdentifier() const override;
    [[nodiscard]] String getFormatName() const override { return "Vortex"; }
    [[nodiscard]] std::shared_ptr<FileBucketInfo> filterByMatchingRowGroups(const RowGroupIndices & matching_row_groups) const override;
};

/// Reads Vortex files (https://docs.vortex.dev/) through the Rust bindings in
/// `contrib/vortex-cmake`. The bindings own no threads: a scan is split into tasks that wait in
/// two queues, one for decoding and one for reads, and ClickHouse decides when and on which thread
/// each of them runs. The library calls `onNotify` when it queues a task, driver tasks on the
/// parsing and download pools run them in batches, and a decoded split arrives at `onChunk` on the
/// thread that decoded it, so the conversion to ClickHouse columns is parallel too. `onChunk`
/// converts the split into blocks of at most `input_format_vortex_max_block_size` rows. `read` takes the converted splits from `delivered`; returning the last piece of a split lets
/// the scan start another, which is what keeps it from running far ahead of the query.
class VortexBlockInputFormat final : public IInputFormat
{
public:
    VortexBlockInputFormat(
        ReadBuffer & in_,
        SharedHeader header_,
        const FormatSettings & format_settings_,
        FormatParserSharedResourcesPtr parser_shared_resources_,
        FormatFilterInfoPtr format_filter_info_,
        bool is_remote_fs_);
    ~VortexBlockInputFormat() override;

    String getName() const override { return "VortexBlockInputFormat"; }

    bool isMinMaxFromStatisticsApplied() const override { return min_max_from_statistics; }

    void setBucketsToRead(const FileBucketInfoPtr & buckets_to_read_) override;

    /// The buckets (see `VortexFileBucketInfo`) the scan returned at least one row of. The scan drops
    /// only the rows that the pushed filter rules out, and that filter keeps every row of the
    /// condition, so a bucket without a returned row has no row of the condition.
    std::optional<std::pair<VectorWithMemoryTracking<size_t>, size_t>> getMatchedBuckets() const override;
    VectorWithMemoryTracking<std::pair<size_t, Field>> getTopKBestValuesOfBuckets() const override;
    bool isTopKFilterApplied() const override;

    /// Takes the footer of the file from `cache` under `key`, or puts it there once it is read. Until the buffer is reset.
    void setMetadataCache(std::shared_ptr<Vortex::VortexMetadataCache> cache, String key);

    void resetParser() override;

    void resetReadBuffer() override;

    const BlockMissingValues * getMissingValues() const override;

    size_t getApproxBytesReadForChunk() const override { return approx_bytes_read_for_chunk; }

    /// Schedules a driver task to run the work the library has just queued for `queue`, unless this
    /// reader already has as many drivers running as its share of the thread pool allows. Called by
    /// the library from the thread that queued the work, which may be one already running tasks of
    /// this reader.
    void onNotify(FFI_VortexTaskQueue queue) noexcept;

    /// Converts all blocks of a decoded split, which is borrowed for the call, and queues them
    /// for `read`.
    /// A null `split` records an empty split for ordered delivery. If the scan has buckets, the rows
    /// of the split are in the rows `[row_begin, row_end)` of the file.
    /// Returns 0, or non-zero to make the library stop the scan.
    int32_t onChunk(FFI_VortexSplit * split, UInt64 split_index, UInt64 row_begin, UInt64 row_end) noexcept;

    /// Records the outcome of the scan and wakes `read` so that it stops waiting for more chunks.
    /// `error` is null when the scan read the file to the end.
    void onScanFinish(const char * error) noexcept;

private:
    /// A chunk whose rows are far apart in the file is cut into pieces, so that the filter its
    /// `ChunkInfoRowNumbers` carries stays small.
    struct DeliveredPiece
    {
        Chunk chunk;
        BlockMissingValues missing_values;
        /// The row numbers of the piece, only turned into a `ChunkInfoRowNumbers` when `read`
        /// returns it, so that the filters of all the pieces of a chunk never exist at once. Null
        /// when nobody needs the row numbers.
        ColumnPtr row_numbers;
    };

    /// The converted pieces of a split. A split that matched no rows has none.
    struct DeliveredSplit
    {
        VectorWithMemoryTracking<DeliveredPiece> pieces;
        size_t next_piece = 0;
        /// The scan delivered rows, so its permit is released when the split is handed out, even with no piece left.
        bool holds_permit = false;
    };

    /// Converts one block of a split into pieces and appends them to `split`.
    void exportBlock(const FFI_VortexColumnView & view, DeliveredSplit & split);

    /// Keeps the rows of `piece` that pass `filter_steps`, in the columns of the header. False if no row is left.
    bool applyFilterSteps(DeliveredPiece & piece) const;

    /// Records that the buckets of the rows `[row_begin, row_end)` returned the rows of `split`, see `getMatchedBuckets`.
    void recordRowsOfBuckets(UInt64 row_begin, UInt64 row_end, const DeliveredSplit & split);

    /// The rows of `vortex_ffi_reader_min_max` for `columns`, the columns of the header in the file, converted like the rows of
    /// a scan (see `FormatFilterInfo::min_max_from_statistics`). Nullopt if they may not give the `min` and `max` of reading the
    /// file; then it is read.
    std::optional<DeliveredPiece> readMinMaxFromStatistics(const VectorWithMemoryTracking<const char *> & columns);

    static constexpr size_t NUM_QUEUES = 2;

    /// Unlocks and re-locks `delivery_mutex` inside its wait loop, which the thread-safety
    /// analysis cannot follow.
    Chunk read() override TSA_NO_THREAD_SAFETY_ANALYSIS;

    void onCancel() noexcept override;

    void prepareReader();
    void closeReader();

    /// The chunks of a query that needs no column of the file, such as `SELECT count()`: only
    /// their number of rows matters.
    Chunk readWithoutColumns();

    /// Returns the next piece of `pending_split`.
    Chunk takePendingPiece();

    /// Runs the queued tasks of `queue`, and of the other queue too when both share a thread pool,
    /// until nothing is left to run. This is the body of a driver task; the caller holds the shared
    /// lock of `tasks_shutdown`.
    void driveQueue(FFI_VortexTaskQueue queue) noexcept;

    /// How many drivers of `queue` this reader may have running at once.
    size_t maxDrivers(FFI_VortexTaskQueue queue) const;

    ThreadPoolCallbackRunnerFast & runnerFor(FFI_VortexTaskQueue queue) const;

    /// Whether the reads have a pool of their own (`max_download_threads`) or share the parsing one.
    /// Always false without a parsing pool: then `read` runs the reads inline too.
    bool hasSeparateIORunner() const;

    /// The queue whose drivers are responsible for running the tasks of `queue`. Without a separate
    /// download pool that is the CPU queue for both, so that one pool does not get two sets of
    /// drivers competing for it.
    FFI_VortexTaskQueue driverQueueFor(FFI_VortexTaskQueue queue) const;

    /// Tells the scan to stop; safe to call from any thread.
    void cancelScan() noexcept;

    /// Cancels the scan and waits for the drivers, so that no task of this reader runs afterwards.
    void stopTasks();

    /// Stores the first failure, so that `read` rethrows it, and wakes `read` up. Also stops the
    /// scan, unless `cancel_scan` is false - which is needed where stopping it would re-enter this
    /// reader through the notification callback, and inside the scan's own callbacks, which are not
    /// allowed to call back into the library.
    void setBackgroundException(std::exception_ptr exception, bool cancel_scan = true) noexcept;

    std::unique_ptr<Vortex::VortexFile> file;
    std::unique_ptr<Vortex::VortexReadContext> read_context;
    FFI_VortexRuntime * runtime = nullptr;
    FFI_VortexReader * reader = nullptr;
    std::shared_ptr<const ArrowIPC::ArrowSchema> file_schema;
    /// The GeoParquet geometry columns of the file's schema metadata, when `input_format_parquet_allow_geoparquet_parser` is on.
    UnorderedMapWithMemoryTracking<String, GeoColumnMetadata> geo_columns;
    /// The requested types of the header columns, keyed by `RecordBatchDecoder::bindRequestedTypes`: the hints the decoder reads the batches with.
    UnorderedMapWithMemoryTracking<String, DataTypePtr> requested_types;
    /// The header and then the inputs of `filter_steps` that it does not have.
    Block read_header;
    VectorWithMemoryTracking<Vortex::VortexFilterStep> filter_steps;
    /// For each of `filter_steps`, the columns of `read_header` that the header or a later step reads.
    VectorWithMemoryTracking<VectorWithMemoryTracking<UInt8>> columns_read_after_step;

    /// Cancellation can arrive on any thread, so the lifetime of the scan handle is serialized.
    std::mutex scan_mutex;
    FFI_VortexScan * scan TSA_GUARDED_BY(scan_mutex) = nullptr;
    /// Set before the first task exists and cleared after the last one has stopped, so the tasks
    /// can read it without holding a lock.
    std::shared_ptr<const ArrowIPC::ArrowSchema> scan_schema;

    std::mutex delivery_mutex;
    std::condition_variable delivery_cv;
    /// Converted splits waiting for `read`, keyed by their position in the file.
    MapWithMemoryTracking<UInt64, DeliveredSplit> delivered TSA_GUARDED_BY(delivery_mutex);
    /// Which split `read` hands out next while "preserve_order" is true.
    UInt64 next_split_index TSA_GUARDED_BY(delivery_mutex) = 0;
    /// The scan reported that it reached the end. Stays false when it was cancelled instead.
    bool scan_finished TSA_GUARDED_BY(delivery_mutex) = false;
    /// Only the first failure is kept; `read` rethrows it.
    std::exception_ptr background_exception TSA_GUARDED_BY(delivery_mutex);
    /// Only `read` uses this split. It counts against the in-flight limit until its last piece.
    std::optional<DeliveredSplit> pending_split;

    /// Atomic rather than guarded by `delivery_mutex`: the library reports new tasks from inside a
    /// running task, and that thread may already be holding the mutex.
    std::array<std::atomic<size_t>, NUM_QUEUES> running_drivers{};

    /// Every running driver holds a shared lock on it, and closing the reader waits for them all to
    /// let go. Replaced by a fresh one whenever a scan starts.
    std::shared_ptr<ShutdownHelper> tasks_shutdown;
    /// Set while the reader is being closed, so that no new driver is scheduled.
    std::atomic<bool> closing{false};

    /// For queries that touch no column of the file at all and need only its number of rows.
    UInt64 pending_rows_without_columns = 0;
    /// The row selection such a read follows, when there is one: the row numbers then come from it
    /// instead of being the consecutive rows of the file. Owned by `format_filter_info`.
    const PaddedPODArray<UInt64, 4096> * rows_without_columns_selection = nullptr;
    /// How many rows of the selection have been handed out already.
    UInt64 rows_without_columns_delivered = 0;
    /// Without a selection, the ranges `[begin, end)` of rows left to hand out, from the last one: the
    /// whole file or its buckets to read.
    VectorWithMemoryTracking<std::pair<UInt64, UInt64>> rows_without_columns_ranges;
    bool count_returned = false;

    /// The buckets to read, all of them if null.
    std::shared_ptr<const VortexFileBucketInfo> buckets_to_read;
    /// Whether the reader records which buckets returned rows, see `getMatchedBuckets`. Set before the
    /// scan starts.
    bool tracks_buckets = false;
    /// The scan tells the rows of each split (`FFI_VortexScanOptions::bucket_rows`).
    bool scan_has_buckets = false;
    size_t num_buckets = 0;
    /// The position in the header of the sort column of `FormatTopKFilterInfo::track_row_group_best_values`.
    std::optional<size_t> top_k_best_value_column;
    /// The filter of the scan compares the rows with the threshold of `ORDER BY ... LIMIT`.
    bool top_k_threshold_pushed = false;
    /// Kept after the reader is closed, because the storage asks for them when the file is read.
    mutable std::mutex buckets_mutex;
    VectorWithMemoryTracking<UInt8> matched_buckets TSA_GUARDED_BY(buckets_mutex);
    /// The row of the sort column that sorts first among the rows returned from each bucket, or null.
    VectorWithMemoryTracking<ColumnPtr> top_k_best_values TSA_GUARDED_BY(buckets_mutex);

    BlockMissingValues block_missing_values;
    size_t approx_bytes_read_for_chunk = 0;
    size_t previous_approx_bytes_read = 0;

    const FormatSettings format_settings;
    FormatParserSharedResourcesPtr parser_shared_resources;
    FormatFilterInfoPtr format_filter_info;
    const bool is_remote_fs;
    const LoggerPtr log = getLogger("VortexBlockInputFormat");

    /// See `setMetadataCache`.
    std::shared_ptr<Vortex::VortexMetadataCache> metadata_cache;
    String metadata_cache_key;

    std::atomic<int> is_stopped{0};
    bool preserve_order = false;
    bool row_index_column = false;
    /// See `prepareReader`.
    bool one_block_per_split = false;
    /// The rows come from the statistics of the file, not from its data.
    bool min_max_from_statistics = false;
};

class VortexSchemaReader final : public ISchemaReader
{
public:
    VortexSchemaReader(ReadBuffer & in_, const FormatSettings & format_settings_);
    ~VortexSchemaReader() override;

    NamesAndTypesList readSchema() override;

    std::optional<size_t> readNumberOrRows() override;

    /// The parser projects only the requested columns by name (`planVortexScan`) and never touches
    /// the rest of the file, regardless of `input_format_skip_unknown_fields`.
    [[nodiscard]] bool alwaysSkipsUnknownFields() const override { return true; }

    /// The decoded columns are converted by `ArrowColumnToCHColumn`, which `castColumn`s them to the
    /// requested destination type, and `CAST` into the `UInt32`-backed `IPv4` is implemented only from
    /// an unsigned integer.
    [[nodiscard]] NumericValueIntoIPv4Column readsNumericValueIntoIPv4Column() const override { return NumericValueIntoIPv4Column::UnsignedIntegerOnly; }

    [[nodiscard]] bool castsStringSourceColumns() const override { return true; }

    /// The data carries named columns that the parser maps onto the destination by name. Missing
    /// columns are always filled with defaults (the default `allowsMissingNamedColumns`).
    [[nodiscard]] bool mapsColumnsByName() const override { return true; }

private:
    void initializeIfNeeded();

    const FormatSettings format_settings;

    std::unique_ptr<Vortex::VortexFile> file;
    std::unique_ptr<Vortex::VortexReadContext> read_context;
    /// Reading a footer takes a few small reads, so the calling thread runs this runtime itself.
    FFI_VortexRuntime * runtime = nullptr;
    FFI_VortexReader * reader = nullptr;
    std::shared_ptr<const ArrowIPC::ArrowSchema> file_schema;

    /// Never set: it only exists because reading a file into memory takes a cancellation flag.
    std::atomic<int> is_stopped{0};
};

}

#endif
