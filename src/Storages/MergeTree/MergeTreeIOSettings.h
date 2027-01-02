#pragma once
#include <atomic>
#include <cstddef>
#include <functional>
#include <memory>
#include <optional>
#include <Compression/ICompressionCodec.h>
#include <Core/Defines.h>
#include <Core/MergeTreeSerializationEnums.h>
#include <IO/ReadSettings.h>
#include <IO/WriteSettings.h>
#include <Interpreters/Context_fwd.h>
#include <Storages/MergeTree/StreamBaseManifest.h>
#include <Common/StringValueFilter.h>

namespace DB
{

struct MergeTreeSettings;
using MergeTreeSettingsPtr = std::shared_ptr<const MergeTreeSettings>;
struct Settings;
class IMergeTreeDataPart;
class TemporaryDataOnDiskScope;
using TemporaryDataOnDiskScopePtr = std::shared_ptr<TemporaryDataOnDiskScope>;
struct TemporaryDataOnDiskSettings;
using MergeTreeDataPartPtr = std::shared_ptr<const IMergeTreeDataPart>;

class MMappedFileCache;
using MMappedFileCachePtr = std::shared_ptr<MMappedFileCache>;

struct SelectQueryInfo;

class PackedFilesWriter;

class ITopKThresholdTracker;
using TopKThresholdTrackerPtr = std::shared_ptr<ITopKThresholdTracker>;

/// Shared by all processors of one TopK read that record, at the end of the read, the granules whose rows all sort
/// strictly beyond the final threshold, see `MergeTreeSelectProcessor::writeTopKQueryConditionCacheEntries`.
struct TopKFinalThresholdWrites
{
    TopKThresholdTrackerPtr threshold_tracker;
    /// The sort column, as the `__topKFilter` in PREWHERE reads it.
    String column_name;
    /// Marks and best values kept by all processors of the read.
    const size_t max_payload_bytes = 64 * 1024 * 1024;
    std::atomic<size_t> reserved_payload_bytes{0};
    /// Set by a processor that gave up: the others stop collecting.
    std::atomic<bool> stopped{false};
};

enum class CompactPartsReadMethod : uint8_t
{
    SingleBuffer,
    MultiBuffer,
};

struct MergeTreeReaderSettings
{
    /// Common read settings.
    ReadSettings read_settings;
    /// If save_marks_in_cache is false, then, if marks are not in cache,
    ///  we will load them but won't save in the cache, to avoid evicting other data.
    bool save_marks_in_cache = false;
    /// Validate checksums on reading (should be always enabled in production).
    bool checksum_on_read = true;
    /// True when the read serves a merge or a mutation rather than a query.
    bool is_merge_or_mutation = false;
    /// True if we read in order of sorting key.
    bool read_in_order = false;
    /// Use one buffer for each column or for all columns while reading from compact.
    CompactPartsReadMethod compact_parts_read_method = CompactPartsReadMethod::SingleBuffer;
    /// True if we read stream for dictionary of LowCardinality type.
    bool is_low_cardinality_dictionary = false;
    /// True if we read stream that contains some metadata and will be read as a whole at once.
    bool is_metadata_file = false;
    /// True if we read a stream that holds a single value for the whole part, which every granule reads.
    bool is_single_value_per_part = false;
    /// Deleted mask is applied to all reads except internal select from mutate some part columns.
    bool apply_deleted_mask = true;
    /// Put reading task in a common I/O pool, return Async state on prepare()
    bool use_asynchronous_read_from_pool = false;
    /// If PREWHERE has multiple conditions combined with AND, execute them in separate read/filtering steps.
    bool enable_multiple_prewhere_read_steps = false;
    /// In case of multiple prewhere steps, execute filtering earlier to support short-circuit properly.
    bool force_short_circuit_execution = false;
    /// In case of multiple prewhere steps, a step may read the columns of later steps over the same storage
    /// column, so that the column is deserialized once. Only set when reading those columns cannot throw,
    /// see `ReadFromMergeTree::canReadPrewhereColumnsAhead`.
    bool read_ahead_prewhere_columns = false;
    /// If true, try to lower size of read buffer according to granule size and compressed block size.
    bool adjust_read_buffer_size = true;
    /// If true, it's allowed to read the whole part without reading marks.
    bool can_read_part_without_marks = false;
    /// If true, the data stream is compressed.
    bool is_compressed = true;
    /// If false (the default), text index streams read out of file order (dictionary, postings,
    /// positions) use a userspace page cache lookahead of one block instead of
    /// `page_cache_lookahead_blocks`, see `makeTextIndexReaderSettings`.
    bool use_page_cache_lookahead_for_text_index = false;
    /// If we should write/read to/from the query condition cache.
    bool use_query_condition_cache = false;
    /// If the query condition cache should serve conditions involving the current time by deriving
    /// deterministic conditions from them (rounding time constants onto a grid).
    bool use_query_condition_cache_for_time_conditions = false;
    /// Grid step for the above, as a fraction of the distance between the constant and the current time.
    double query_condition_cache_time_condition_grid_factor = 1.0;
    /// Folded into every query condition cache key, see `queryConditionCacheSettingsSalt`.
    UInt64 query_condition_cache_settings_salt = 0;
    bool enable_columns_cache_reads = false;
    bool enable_columns_cache_writes = false;
    /// See `ColumnsCache::claimFills`.
    bool columns_cache_wait_for_concurrent_fills = false;
    /// Identity of the schema the read runs with: a hash of the column list of the metadata
    /// snapshot of the query, computed once per read pool. It is part of every columns cache
    /// key, so that data deserialized under one schema can never be served to a read that
    /// runs with another one - see `ColumnsCacheKey::schema_identity`. Zero for readers that
    /// do not use the columns cache.
    UInt64 columns_cache_schema_identity = 0;
    /// Per-query cap on bytes written to the columns cache. 0 means half of the current size
    /// limit of the columns cache, resolved by the reader on every check.
    size_t columns_cache_max_bytes_to_write_to_cache = 0;
    /// Per-query running total of bytes written to the columns cache.
    /// Shared across all readers of a single pool so the cap applies to the whole read.
    std::shared_ptr<std::atomic<size_t>> columns_cache_bytes_written_so_far;
    /// Per-query flag that disables further columns cache writes once the
    /// estimated uncompressed bytes read by the query exceed the estimate budget
    /// (`columns_cache_max_estimated_bytes_to_write_to_cache`). The estimate is
    /// charged part by part as the read pools of the query are built, after the
    /// full set of read columns (including prewhere, mutation and patch-part
    /// columns) is known, so a pool built later in the query can latch it after
    /// this reader was created: readers must consult it dynamically at write time.
    std::shared_ptr<std::atomic<bool>> columns_cache_writes_disabled;
    /// Set for a TopK (`ORDER BY ... LIMIT n`) read whose granule drops may depend on the running
    /// `__topKFilter` threshold: the TopK plan salt (`TopKFilterInfo::condition_hash`) and the
    /// post-PREWHERE filter hash to fold into the query condition cache key when recording
    /// PREWHERE-filtered granules, so the entries are only reused under the same TopK plan, part
    /// set, and threshold-determining predicate. Unset for non-TopK reads.
    std::optional<UInt64> query_condition_cache_top_k_salt;
    /// Set for a TopK read whose granules beyond the final threshold are recorded under that salt.
    std::shared_ptr<TopKFinalThresholdWrites> query_condition_cache_top_k_final_threshold;
    /// Set when the PREWHERE holds a join runtime filter: the WHERE key for the granules its query conjuncts empty on their own.
    std::optional<std::pair<UInt64, String>> query_condition_cache_key_for_runtime_filtered_prewhere;
    /// `TopKFilterInfo::rows_equal_to_threshold_dropped`: once set, a granule left without rows by the filter may hold rows
    /// of the result, so the read records nothing more in the query condition cache.
    std::shared_ptr<std::atomic<bool>> top_k_filter_rows_equal_to_threshold_dropped;
    /// Force reading complete granules, even when the readers could read incomplete granules.
    bool force_read_complete_granules = false;
    bool use_deserialization_prefixes_cache = false;
    bool use_prefixes_deserialization_thread_pool = false;
    bool prefetch_json_shared_data_substreams = true;
    bool secondary_indices_enable_bulk_filtering = true;
    /// The number of skip index granules that the bulk filtering path reads and evaluates at once.
    UInt64 bulk_filtering_chunk_size = DEFAULT_BLOCK_SIZE;
    UInt64 merge_tree_min_bytes_for_seek = 0;
    UInt64 merge_tree_min_rows_for_seek = 0;
    UInt64 merge_tree_coarse_index_granularity = 8;
    UInt64 merge_tree_generic_exclusion_search_max_steps = 0;
    size_t filesystem_prefetches_limit = 0;
    bool load_marks_asynchronously = false;
    /// If true, compress marks into the in-memory representation one block at a time
    /// instead of materializing the full plain marks array.
    bool use_streaming_marks_compression = false;
    /// If true, only column sample with 0 rows will be read.
    /// This information can be used for more optimal reading of
    /// columns prefixes.
    bool read_only_column_sample = false;
    /// True when predicate_statistics_sample_rate > 0, i.e. the read steps must
    /// maintain selectivity counters for system.predicate_statistics_log. When
    /// false (the default), the readers skip the per-granule counter work.
    bool collect_predicate_statistics = false;
    /// Per-column filters extracted from substring search conditions in PREWHERE.
    /// String values that do not match are replaced with empty strings during deserialization.
    /// Set only for reading with PREWHERE that is guaranteed to filter the rows (see `StringValueFilter`).
    StringValueFiltersPtr string_value_filters;
    /// Sub-objects of a JSON column with at most this many SHARED typed paths read each path from its own region
    /// in a v2 part; wider sub-objects read from the plain layout.
    size_t object_shared_data_max_sub_object_paths_to_read_separately = 32;

    static MergeTreeReaderSettings createFromContext(const ContextPtr & context);
    /// Note storage_settings used only in private, do not remove
    static MergeTreeReaderSettings createForQuery(const ContextPtr & context, const MergeTreeSettings & storage_settings, const SelectQueryInfo & query_info);
    static MergeTreeReaderSettings createForMergeMutation(ReadSettings read_settings);
    static MergeTreeReaderSettings createFromSettings(ReadSettings read_settings = {});

private:
    MergeTreeReaderSettings() = default;
};

struct MergeTreeWriterSettings
{
    MergeTreeWriterSettings() = default;

    MergeTreeWriterSettings(
        const Settings & global_settings,
        const WriteSettings & query_write_settings_,
        const MergeTreeSettingsPtr & storage_settings,
        const MergeTreeDataPartPtr & data_part,
        bool can_use_adaptive_granularity_,
        bool rewrite_primary_key_,
        bool save_marks_in_cache_,
        bool save_primary_index_in_memory_,
        bool blocks_are_granules_size_,
        bool try_adaptive_codec_);

    /// Maximum allowed value for compression block size settings.
    /// Prevents absurd memory allocations from fuzzed or misconfigured settings.
    static constexpr size_t MAX_COMPRESS_BLOCK_SIZE = 256ULL * 1024 * 1024; /// 256 MiB

    size_t min_compress_block_size{};
    size_t max_compress_block_size{};

    String marks_compression_codec;
    size_t marks_compress_block_size{};

    bool compress_primary_key{};
    String primary_key_compression_codec;
    size_t primary_key_compress_block_size{};

    bool can_use_adaptive_granularity{};
    bool rewrite_primary_key{};
    bool save_marks_in_cache{};
    bool save_primary_index_in_memory{};
    bool blocks_are_granules_size{};
    WriteSettings query_write_settings;

    size_t low_cardinality_max_dictionary_size{};
    bool low_cardinality_use_single_dictionary_for_part{};
    bool use_compact_variant_discriminators_serialization{};
    MergeTreeDynamicSerializationVersion dynamic_serialization_version{};
    MergeTreeObjectSerializationVersion object_serialization_version{};
    MergeTreeObjectSharedDataSerializationVersion object_shared_data_serialization_version{};
    size_t object_shared_data_buckets = 1;
    size_t object_shared_data_target_chunk_rows = 8192;
    size_t object_shared_data_max_paths_in_statistics = 10000;
    /// 0 is reserved, so the field is not value-initialized.
    MergeTreeObjectTypedSharedDataSerializationVersion object_typed_shared_data_serialization_version
        = MergeTreeObjectTypedSharedDataSerializationVersion::V1;
    size_t serialization_spill_max_bytes_to_buffer = 0;
    size_t serialization_spill_max_temporary_data_size = 0;
    MergeTreeSerializationSpillErrorMode serialization_spill_error_mode = MergeTreeSerializationSpillErrorMode::THROW;
    bool serialization_spill_to_part_disk_only = false;
    /// The server's temporary storage a serialization can spill data to while writing, with the server's limit of the
    /// spills of all part writes; null when there is none.
    TemporaryDataOnDiskScopePtr temporary_data_scope;
    /// Creates a scope of temporary data on the part's disk, outside the part's directory; not set when the write
    /// cannot place temporary data there.
    std::function<TemporaryDataOnDiskScopePtr(const TemporaryDataOnDiskSettings &)> create_part_disk_temporary_data_scope;
    size_t max_shared_typed_paths_to_store_separately_in_compact_parts = 0;
    size_t max_buckets_in_map = 1;
    MergeTreeMapBucketsStrategy map_buckets_strategy = MergeTreeMapBucketsStrategy::SQRT;
    double map_buckets_coefficient = 1.0;
    size_t map_buckets_min_avg_size = 0;

    /// When non-null, the writer borrows this `PackedFilesWriter` from an outer writer instead
    /// of creating its own. The borrower contributes its packed substreams to the shared
    /// archive but never writes `skp_idx.packed` to disk; that is the owner's responsibility
    /// (so two writers don't race over the same archive file). Used by the vertical-merge
    /// per-column `MergedColumnOnlyOutputStream`, which shares the horizontal
    /// `MergedBlockOutputStream`'s archive.
    PackedFilesWriter * external_packed_skip_indices_writer = nullptr;
    /// Shared by every producer writing into one part directory, so that a column stream and a
    /// skip index substream cannot claim the same base name (and hence the same marks file).
    /// Null means no coordination is requested.
    StreamBaseManifestPtr stream_base_manifest;
    bool use_adaptive_write_buffer_for_dynamic_subcolumns{};
    bool use_adaptive_write_buffer_for_skip_indexes{};
    size_t min_columns_to_activate_adaptive_write_buffer{};
    size_t adaptive_write_buffer_initial_size{};
    float max_memory_ratio_to_activate_adaptive_write_buffer{};
    bool compress_per_column_in_compact_parts{};
    bool compress_per_substream_in_compact_parts{};
    bool apply_adaptive_codec = false;
    UInt64 adaptive_codec_selection_period = 1;
    /// A patch or a projection part keeps only the generic and encryption codecs declared for the values of a column.
    bool only_generic_codecs = false;
    bool is_patch_part = false;
};

/// Write settings for a part produced by a merge or a mutation.
///
/// Adaptive write buffers make the compressed blocks smaller, which changes the offsets stored in the marks. Replicas
/// compare the checksums of a merged or mutated part (`checkPartChecksumsAndAddCommitOps`), and the uncompressed
/// content of marks is a part of them. So the choice of buffers for these parts must not depend on anything local to
/// a replica, like its memory limit: otherwise replicas with different memory limits produce different parts, and
/// one of them rejects its own result with `CHECKSUM_DOESNT_MATCH` and fetches the part. Inserted parts are not
/// compared - other replicas fetch them.
inline WriteSettings getWriteSettingsForMergeOrMutation(WriteSettings settings, bool is_replicated)
{
    if (is_replicated)
        settings.allow_adaptive_write_buffer_by_memory_ratio = false;
    return settings;
}

}
