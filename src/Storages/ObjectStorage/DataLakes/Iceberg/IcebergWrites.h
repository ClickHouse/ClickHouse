#pragma once

#include <list>
#include <mutex>
#include <unordered_map>
#include <unordered_set>
#include <Core/Range.h>
#include <Core/SortDescription.h>
#include <Databases/DataLake/ICatalog.h>
#include <Disks/DiskObjectStorage/ObjectStorages/IObjectStorage.h>
#include <Functions/IFunction.h>
#include <IO/CompressionMethod.h>
#include <IO/WriteBuffer.h>
#include <Processors/Chunk.h>
#include <Processors/ISink.h>
#include <Storages/IStorageWriteSession.h>
#include <Storages/KeyDescription.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/PersistentTableComponents.h>
#include <Poco/Dynamic/Var.h>
#include <Poco/UUIDGenerator.h>
#include <Common/Config/ConfigProcessor.h>

#if USE_AVRO

#include <Interpreters/Context_fwd.h>
#include <Processors/Formats/IOutputFormat.h>
#include <Storages/ObjectStorage/StorageObjectStorage.h>
#include <Storages/PartitionedSink.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/ManifestFile.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/ChunkPartitioner.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/DataFileStatistics.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/IcebergTableStatisticsNdv.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/MultipleFileWriter.h>

#include <Common/randomSeed.h>

#include <Poco/JSON/Array.h>
#include <Poco/JSON/Object.h>
#include <Poco/JSON/Parser.h>

#include <Compiler.hh>
#include <Encoder.hh>
#include <Generic.hh>
#include <Stream.hh>
#include <ValidSchema.hh>


namespace DB
{

String removeEscapedSlashes(const String & json_str);

String stringifyJSON(const Poco::Dynamic::Var & json, unsigned indent = 0);

/// Per-file column statistics carried over verbatim from a source manifest entry during a manifest-only rewrite.
struct DataFileColumnStatistics
{
    std::vector<std::pair<Int32, Int64>> column_sizes;
    std::vector<std::pair<Int32, Int64>> value_counts;
    std::vector<std::pair<Int32, Int64>> null_value_counts;
    std::vector<std::pair<Int32, Int64>> nan_value_counts;
    std::vector<std::pair<Int32, String>> lower_bounds;
    std::vector<std::pair<Int32, String>> upper_bounds;
};

/// Per-file manifest-entry lineage (`added_snapshot_id`, data `sequence_number` and `file_sequence_number`) carried over for a manifest-only rewrite.
struct DataFileEntryLineage
{
    std::optional<Int64> added_snapshot_id;
    std::optional<Int64> sequence_number;
    std::optional<Int64> file_sequence_number;
};

struct DeletionVectorLocation
{
    Iceberg::IcebergPathFromMetadata referenced_data_file;
    Int64 content_offset = 0;
    Int64 content_size_in_bytes = 0;
};

/// The manifest-list `partitions` field summary of one manifest, accumulated over the partition tuples of its entries.
class ManifestPartitionSummary
{
public:
    struct FieldSummary
    {
        DataTypePtr type;
        bool contains_null = false;
        bool contains_nan = false;
        /// A value whose type has no Iceberg single-value serialization was seen, so no bounds can be published.
        bool bounds_unavailable = false;
        std::optional<Field> lower_bound;
        std::optional<Field> upper_bound;
    };

    explicit ManifestPartitionSummary(const DataTypes & partition_types);

    void add(const Row & partition_value);

    [[nodiscard]] const std::vector<FieldSummary> & getFields() const { return fields; }

private:
    std::vector<FieldSummary> fields;
};

Poco::JSON::Object::Ptr getCurrentSchema(const Poco::JSON::Object::Ptr & metadata);

void generateManifestFile(
    Poco::JSON::Object::Ptr metadata,
    const std::vector<String> & partition_columns,
    /// One partition tuple per data file, parallel to `data_file_names`.
    const std::vector<Row> & per_file_partition_values,
    const DataTypes & partition_types,
    const std::vector<Iceberg::IcebergPathFromMetadata> & data_file_names,
    const std::vector<UInt64> & data_file_row_counts,
    const std::vector<UInt64> & data_file_byte_counts,
    const std::optional<DataFileStatistics> & data_file_statistics,
    SharedHeader sample_block,
    Poco::JSON::Object::Ptr new_snapshot,
    const String & format,
    Poco::JSON::Object::Ptr partition_spec,
    Int64 partition_spec_id,
    WriteBuffer & buf,
    Iceberg::FileContentType content_type,
    std::optional<Int64> user_defined_sequence_number = std::nullopt,
    /// Optional snapshot-id override for ADDED entries; used when regenerating a manifest whose
    /// adding snapshot is known from the source manifest-list entry (and may already be expired
    /// from table metadata), so rewritten entries keep the original lineage instead of being
    /// re-attributed to a later snapshot.
    std::optional<Int64> user_defined_snapshot_id = std::nullopt,
    /// Optional per-file formats parallel to `data_file_names`; when non-empty each entry's original `file_format` is preserved, else `format` is used.
    const std::vector<String> & data_file_formats = {},
    /// Optional per-file column statistics parallel to `data_file_names`; when non-empty each entry's stats come from the matching element, else `data_file_statistics` is used.
    const std::vector<DataFileColumnStatistics> & per_file_statistics = {},
    /// Optional per-file `sort_order_id` parallel to `data_file_names`; when set it is written back to preserve sortedness, else the field is left null.
    const std::vector<std::optional<Int32>> & data_file_sort_order_ids = {},
    /// Optional per-file manifest-entry lineage parallel to `data_file_names`; when non-empty entries are written as EXISTING keeping their original snapshot-id and sequence number, else as ADDED by the new snapshot.
    const std::vector<DataFileEntryLineage> & per_file_entry_lineage = {},
    /// Optional schema to serialize into the manifest's Avro `schema` header; when null the table's current schema is used.
    Poco::JSON::Object::Ptr schema_to_serialize = nullptr,
    /// Optional freshly-computed per-file statistics parallel to `data_file_names`; when set each entry's stats
    /// describe only its own data file, else the shared `data_file_statistics` is used for every entry.
    const std::vector<const DataFileStatistics *> * per_file_fresh_statistics = nullptr,
    const std::vector<DeletionVectorLocation> & per_file_deletion_vectors = {});

/// Per manifest-list entry file/row counts and lineage for rewritten manifests.
struct ManifestListEntryCounts
{
    Int64 files_count = 0;
    Int64 rows_count = 0;
    /// Minimum data sequence number across the entries in this manifest, used as the manifest-list `min_sequence_number`.
    Int64 min_sequence_number = 0;
    /// True when the manifest's entries are ADDED in the snapshot whose manifest list is being
    /// written, so its counts are reported as added_*. False when the manifest is carried
    /// forward from an earlier snapshot or contains only pre-existing files (metadata-only
    /// rewrite), so its counts are reported as existing_*.
    bool counts_are_added = false;
    /// When set, override the entry's `added_snapshot_id` / `sequence_number`, preserving the
    /// lineage of a manifest that was first added by an earlier snapshot and is carried
    /// forward into this manifest list.
    std::optional<Int64> added_snapshot_id;
    std::optional<Int64> added_sequence_number;
};

struct DeleteManifestListEntry
{
    Iceberg::IcebergPathFromMetadata path;
    Int64 length = 0;
    Int32 partition_spec_id = 0;
    Int32 added_files_count = 0;
    Int32 existing_files_count = 0;
    Int32 deleted_files_count = 0;
    Int64 added_rows_count = 0;
    Int64 existing_rows_count = 0;
    Int64 deleted_rows_count = 0;
    std::optional<Int64> min_sequence_number;
    std::optional<ManifestPartitionSummary> partition_summary;
    std::optional<Iceberg::PartitionFieldSummaries> serialized_partition_summary;
};

void generateManifestList(
    const Iceberg::IcebergPathResolver & path_resolver,
    Poco::JSON::Object::Ptr metadata,
    ObjectStoragePtr object_storage,
    ContextPtr context,
    const std::vector<Iceberg::IcebergPathFromMetadata> & manifest_entry_names,
    Poco::JSON::Object::Ptr new_snapshot,
    const std::vector<Int64> & manifest_entry_sizes,
    WriteBuffer & buf,
    Iceberg::FileContentType content_type,
    bool use_previous_snapshots = true,
    const std::vector<Iceberg::FileContentType> & per_entry_content_types = {},
    const std::vector<ManifestListEntryCounts> & entry_counts = {},
    const std::unordered_set<String> & carry_forward_manifest_paths = {},
    const std::vector<Int64> & entry_partition_spec_ids = {},
    const std::vector<ManifestPartitionSummary> & entry_partition_summaries = {},
    const std::vector<Int64> & entry_row_counts = {},
    const std::vector<Int64> & entry_file_counts = {},
    const std::vector<DeleteManifestListEntry> & delete_manifest_entries = {});

/// One insert into an Iceberg table: reads the table metadata at the start, and commits the files written by its sinks.
/// A sink may commit its files early in a snapshot of their own, see `iceberg_insert_snapshots_count`; the rest are committed in one snapshot.
class IcebergWriteSession final : public IStorageWriteSession, public std::enable_shared_from_this<IcebergWriteSession>
{
public:
    IcebergWriteSession(
        ObjectStoragePtr object_storage_,
        StorageObjectStorageConfigurationPtr configuration_,
        const std::optional<FormatSettings> & format_settings_,
        SharedHeader sample_block_,
        ContextPtr context_,
        std::shared_ptr<DataLake::ICatalog> catalog_,
        const Iceberg::PersistentTableComponents & persistent_table_components_,
        const StorageID & table_id_,
        std::optional<Int32> planned_schema_id_);

    /// Removes the data files and manifests which were not committed.
    ~IcebergWriteSession() override;

    SinkToStoragePtr createSink() override;
    void commit() override;

    struct PartitionWriter
    {
        ChunkPartitioner::PartitionKey partition_key;
        MultipleFileWriter writer;
        bool data_files_removed = false;
        /// Its files are in the snapshot being committed.
        bool in_commit = false;
        /// Its files are in a committed snapshot, so they must never be removed.
        bool committed = false;
    };

    /// Creates a writer of the data files of a partition for a sink. Its files are committed unless the sink cancels it.
    /// The reference is valid while the session is alive. Thread-safe.
    PartitionWriter & addWriter(const ChunkPartitioner::PartitionKey & partition_key, DataFileUploads & data_file_uploads);

    /// The sketches of the values a sink writes, for the NDV statistics of the snapshot. Null if they are not written.
    std::unique_ptr<IcebergColumnSketches> createColumnSketches() const;
    /// Called by a sink which has finished without an error: only its values get into the statistics. Thread-safe.
    void addColumnSketches(IcebergColumnSketches & sketches);

    /// Commits the finished files of `writers` of a sink in a snapshot of their own, before the insert ends. Thread-safe.
    void commitEarly(std::vector<PartitionWriter *> writers, IcebergColumnSketches * sketches);

    const String & getWriteFormat() const { return write_format; }

private:
    LoggerPtr log = getLogger("IcebergWriteSession");
    SharedHeader sample_block;
    ObjectStoragePtr object_storage;
    std::optional<FormatSettings> format_settings;
    Poco::JSON::Object::Ptr metadata;
    /// The schema the query planned the inserted columns with; unset if the query pinned no table state.
    const std::optional<Int32> planned_schema_id;
    /// The current schema of the first read, which the data files are written with. A later attempt requires it unchanged.
    Int64 current_schema_id = 0;
    Poco::JSON::Object::Ptr current_schema;
    ContextPtr context;
    KeyDescription sort_description;
    /// The order data is sorted in, NULLs placed as the table's sort order says.
    SortDescription sort_order_description;
    /// The sample block with the key columns `sortBlockByKeyDescription` appends.
    SharedHeader header_with_sort_columns;
    /// Recorded in the manifest entries of the sorted data files; unset for a key ClickHouse orders differently from Iceberg.
    std::optional<Int32> data_file_sort_order_id;
    bool write_column_sketches = false;
    /// Of the sinks which have finished without an error.
    std::mutex column_sketches_mutex;
    VectorWithMemoryTracking<IcebergColumnSketches::Finished> column_sketches;

    /// Commits the files of `writers` in one snapshot. Called with `commit_mutex` locked.
    void commitWriters(std::vector<PartitionWriter *> writers, const VectorWithMemoryTracking<IcebergColumnSketches::Finished> & sketches);
    IcebergColumnSketches::Finished finishColumnSketches(IcebergColumnSketches & sketches) const;
    /// Best-effort removal of the data files of a writer, at most once; never throws.
    void removeDataFiles(PartitionWriter & partition_writer);
    /// Best-effort removal of the staged manifests and statistics; never throws.
    void removeManifests();
    /// Best-effort removal of the data files, manifests, and statistics of the snapshot being committed; never throws.
    void removeDataFilesAndManifests();
    /// Reads the latest committed metadata: when the session begins to write the data files with it,
    /// after a commit lost to a concurrent commit to make it the base of the next attempt.
    void readLatestMetadata();
    /// One commit attempt. Returns false if the attempt lost to a concurrent commit.
    bool initializeMetadata(const VectorWithMemoryTracking<IcebergColumnSketches::Finished> & sketches);
    /// Waits `delay_ms` before the next commit attempt. Throws if the insert is cancelled or runs out of time meanwhile.
    void waitBeforeCommitRetry(UInt64 delay_ms);

    FileNamesGenerator filename_generator;
    std::optional<ChunkPartitioner> partitioner;
    Poco::JSON::Object::Ptr partititon_spec;
    Int64 partition_spec_id = 0;

    /// The writers of all the sinks. A list: the sinks keep references to them.
    std::mutex writers_mutex;
    std::list<PartitionWriter> partition_writers;

    /// Serializes the commits of the snapshots of the insert.
    std::mutex commit_mutex;
    /// A snapshot of the insert was committed, so the next one is based on the metadata read after it.
    bool committed_any_snapshot = false;
    /// The state below, up to `entry_partition_summaries`, is of the snapshot being committed, and is reset after its commit.
    Int64 total_rows = 0;
    Int64 total_chunks_size = 0;
    /// Generated once per snapshot so the manifests stay valid across commit retries.
    Int64 snapshot_id = 0;
    /// The snapshot referencing the written files is committed, so they must never be removed.
    bool committed = false;
    /// A commit attempt may have published the snapshot referencing the written files, so they must not be removed.
    bool commit_outcome_unknown = false;
    std::vector<PartitionWriter *> writers_to_commit;
    /// Staged manifests and manifest lists eligible for cleanup before a commit or after a confirmed rejection.
    Strings manifest_entries_in_storage;
    /// Staged statistics eligible for cleanup before a commit or after a confirmed rejection.
    std::optional<String> statistics_file_path;
    /// The manifests are written once and reused on commit retries.
    std::vector<Iceberg::IcebergPathFromMetadata> manifest_entries;
    std::vector<Int64> manifest_entry_sizes;
    std::vector<Int64> manifest_entry_row_counts;
    std::vector<Int64> manifest_entry_file_counts;
    std::vector<ManifestPartitionSummary> entry_partition_summaries;

    std::shared_ptr<DataLake::ICatalog> catalog;
    StorageID table_id;
    CompressionMethod metadata_compression_method = CompressionMethod::None;
    /// The catalog pointer `metadata` was read from, which the catalog commit must still find.
    String base_catalog_metadata_location;
    Iceberg::PersistentTableComponents persistent_table_components;
    /// Shared with the data file writers, which may outlive the sink.
    const std::shared_ptr<const Iceberg::IcebergPathResolver> path_resolver;
    const DataLakeStorageSettingsPtr data_lake_settings;
    const String write_format;
};

class IcebergStorageSink final : public SinkToStorage
{
public:
    IcebergStorageSink(
        std::shared_ptr<IcebergWriteSession> session_,
        SharedHeader sample_block_,
        SharedHeader header_with_sort_columns_,
        ContextPtr context_,
        const KeyDescription & sort_description_,
        const SortDescription & sort_order_description_,
        std::optional<ChunkPartitioner> partitioner_,
        size_t max_data_files_in_upload);

    ~IcebergStorageSink() override;

    String getName() const override { return "IcebergStorageSink"; }

    void consume(Chunk & chunk) override;

    void onFinish() override;
    void onException(std::exception_ptr exception) override;

private:
    /// Owns the writers of this sink and commits their files.
    std::shared_ptr<IcebergWriteSession> session;
    SharedHeader sample_block;
    /// The sample block with the key columns `sortBlockByKeyDescription` appends.
    SharedHeader header_with_sort_columns;
    ContextPtr context;
    /// Of the session.
    const KeyDescription & sort_description;
    /// Own copy: `sortBlockByKeyDescription` writes the names of the sort columns into it, and the sinks of a session work in parallel.
    SortDescription sort_order_description;
    /// Own copy: the sinks of a session work in parallel.
    std::optional<ChunkPartitioner> partitioner;
    /// The uploads of the finished data files of this sink.
    DataFileUploads data_file_uploads;
    /// Of the values this sink writes; given to the session when the sink finishes.
    std::unique_ptr<IcebergColumnSketches> column_sketches;
    /// For `iceberg_insert_snapshots_count`.
    const UInt64 snapshots_count;
    UInt64 consumed_rows = 0;
    UInt64 early_snapshots = 0;
    std::unordered_map<ChunkPartitioner::PartitionKey, IcebergWriteSession::PartitionWriter *, ChunkPartitioner::PartitionKeyHasher> writer_per_partition_key;
    /// The sorted chunks of a partition's next data file, merged when it is written.
    struct SortedPendingFile
    {
        Chunks sorted_chunks;
        size_t rows = 0;
        size_t bytes = 0;
    };
    std::unordered_map<ChunkPartitioner::PartitionKey, SortedPendingFile, ChunkPartitioner::PartitionKeyHasher> sorted_pending_file_per_partition_key;
    /// Bytes of all pending files; writing the largest early bounds it by `iceberg_insert_max_sort_buffer_bytes`.
    size_t pending_bytes = 0;

    MultipleFileWriter & getWriter(const ChunkPartitioner::PartitionKey & partition_key);
    void writePendingFile(const ChunkPartitioner::PartitionKey & partition_key, SortedPendingFile & pending_file);
    /// Commits the rows consumed so far in a snapshot, if the next of the `iceberg_insert_snapshots_count` snapshots is due.
    void commitEarlyIfDue();
    void finalizeBuffers();
    void releaseBuffers();
    void cancelBuffers();
};

}

#endif
