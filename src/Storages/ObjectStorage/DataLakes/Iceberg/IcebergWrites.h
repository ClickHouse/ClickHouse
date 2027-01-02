#pragma once

#include <list>
#include <mutex>
#include <unordered_map>
#include <Storages/ObjectStorage/DataLakes/Iceberg/ExternalPathResolver.h>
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
#include <Common/Stopwatch.h>

#if USE_AVRO

#include <Interpreters/Context_fwd.h>
#include <Processors/Formats/IOutputFormat.h>
#include <Storages/ObjectStorage/StorageObjectStorage.h>
#include <Storages/PartitionedSink.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/ManifestFile.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/ChunkPartitioner.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/DataFileStatistics.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/IcebergTableStatisticsNdv.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/ManifestWriter.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/SnapshotWriter.h>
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

struct ExternalStorageCache;

String removeEscapedSlashes(const String & json_str);

String stringifyJSON(const Poco::Dynamic::Var & json, unsigned indent = 0);

/// Reject a write whose input header does not match the current Iceberg schema (full schema,
/// names + types, not just count) so a stale attached table cannot commit data files under the
/// wrong field ids. Also rejects a null current_schema. Used by INSERT, UPDATE and OPTIMIZE.
/// With `allow_missing_fields` the input may omit fields, and its columns are matched by name.
void validateInputSchemaMatchesCurrentIcebergSchema(
    const Iceberg::IcebergSchemaProcessorPtr & schema_processor,
    Poco::JSON::Object::Ptr current_schema,
    Int32 current_schema_id,
    const NamesAndTypesList & input_columns,
    bool allow_missing_fields);

Poco::JSON::Object::Ptr getCurrentSchema(const Poco::JSON::Object::Ptr & metadata);

/// One insert into an Iceberg table: reads the table metadata at the start, and commits the files written by its sinks.
/// A sink may commit its files early in a snapshot of their own, see `iceberg_insert_snapshot_interval_minutes`; the rest are committed in one snapshot.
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
        std::optional<Int32> planned_schema_id_,
        std::shared_ptr<ExternalStorageCache> external_storages_);

    /// Removes the data files and manifests which were not committed.
    ~IcebergWriteSession() override;

    SinkToStoragePtr createSink() override;
    void commit(const QuerySnapshotPtr & snapshot) override;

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

    /// Commits the files of `writers` in one snapshot. Called with `commit_mutex` locked.
    void commitWriters(std::vector<PartitionWriter *> writers, const VectorWithMemoryTracking<IcebergColumnSketches::Finished> & sketches, const std::optional<String> & refresh_cursor);
    IcebergColumnSketches::Finished finishColumnSketches(IcebergColumnSketches & sketches) const;
    /// Best-effort removal of the data files of a writer, at most once; never throws.
    void removeDataFiles(PartitionWriter & partition_writer);
    /// Best-effort removal of the staged manifests and statistics; never throws.
    void removeManifests();
    /// Best-effort removal of the data files, manifests, and statistics of the snapshot being committed; never throws.
    void removeDataFilesAndManifests();
    Iceberg::Manifest createManifest();
    /// Writes `manifest` for `snapshot` and appends its manifest-list entry to `written_manifests`.
    void writeManifest(Iceberg::Manifest manifest, const Poco::JSON::Object::Ptr & snapshot);
    /// Best-effort removal of the written manifests, before they are written again on top of another parent snapshot.
    void removeWrittenManifests();
    /// Reads the latest committed metadata: when the session begins to write the data files with it,
    /// after a commit lost to a concurrent commit to make it the base of the next attempt.
    void readLatestMetadata();
    /// One commit attempt. Returns false if the attempt lost to a concurrent commit.
    bool initializeMetadata(const VectorWithMemoryTracking<IcebergColumnSketches::Finished> & sketches, const std::optional<String> & refresh_cursor);
    /// Waits `delay_ms` before the next commit attempt. Throws if the insert is cancelled or runs out of time meanwhile.
    void waitBeforeCommitRetry(UInt64 delay_ms);

    FileNamesGenerator filename_generator;
    std::optional<ChunkPartitioner> partitioner;
    Poco::JSON::Object::Ptr partititon_spec;
    Int64 partition_spec_id = 0;

    std::mutex sinks_mutex;
    /// The writers of all the sinks. A list: the sinks keep references to them.
    std::list<PartitionWriter> partition_writers;
    /// Of the sinks which have finished without an error.
    VectorWithMemoryTracking<IcebergColumnSketches::Finished> column_sketches;

    /// Serializes the commits of the snapshots of the insert.
    std::mutex commit_mutex;
    /// A snapshot of the insert was committed, so the next one is based on the metadata read after it.
    bool committed_any_snapshot = false;
    /// The commit of a snapshot of the insert threw. The state below stays of that snapshot, which may still be published.
    bool commit_failed = false;
    /// The state below, up to `written_manifests`, is of the snapshot being committed, and is reset after its commit.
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
    /// The manifests of the current commit attempt. Only their manifest-list entries are kept, not the entries of their data files.
    std::vector<Iceberg::ManifestListEntry> written_manifests;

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
    std::shared_ptr<ExternalStorageCache> external_storages;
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
    /// `iceberg_insert_snapshot_interval_minutes`, zero if the sink commits its files only at the end of the insert.
    const UInt64 snapshot_interval_ns;
    /// Since the sink began or started the last commit of its files.
    Stopwatch snapshot_watch;

    MultipleFileWriter & getWriter(const ChunkPartitioner::PartitionKey & partition_key);
    void writePendingFile(const ChunkPartitioner::PartitionKey & partition_key, SortedPendingFile & pending_file);
    /// Commits the rows consumed so far in a snapshot, if `iceberg_insert_snapshot_interval_minutes` has passed since the last one.
    void commitEarlyIfDue();
    void finalizeBuffers();
    void releaseBuffers();
    void cancelBuffers();
};

}

#endif
