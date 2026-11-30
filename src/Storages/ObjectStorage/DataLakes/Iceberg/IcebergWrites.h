#pragma once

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
#include <Storages/ObjectStorage/DataLakes/Iceberg/ManifestWriter.h>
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

Poco::JSON::Object::Ptr getCurrentSchema(const Poco::JSON::Object::Ptr & metadata);

class IcebergStorageSink final : public SinkToStorage
{
public:
    IcebergStorageSink(
        ObjectStoragePtr object_storage_,
        StorageObjectStorageConfigurationPtr configuration_,
        const std::optional<FormatSettings> & format_settings_,
        SharedHeader sample_block_,
        ContextPtr context_,
        std::shared_ptr<DataLake::ICatalog> catalog_,
        const Iceberg::PersistentTableComponents & persistent_table_components_,
        const StorageID & table_id_,
        std::optional<Int32> planned_schema_id_);

    ~IcebergStorageSink() override;


    String getName() const override { return "IcebergStorageSink"; }

    void consume(Chunk & chunk) override;

    void onFinish() override;
    void onException(std::exception_ptr exception) override;

private:
    LoggerPtr log = getLogger("IcebergStorageSink");
    SharedHeader sample_block;
    DataFileUploads data_file_uploads;
    std::unordered_map<ChunkPartitioner::PartitionKey, MultipleFileWriter, ChunkPartitioner::PartitionKeyHasher> writer_per_partition_key;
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
    ObjectStoragePtr object_storage;
    Poco::JSON::Object::Ptr metadata;
    /// The schema the query planned the inserted columns with; unset if the query pinned no table state.
    const std::optional<Int32> planned_schema_id;
    /// The current schema of the first read, which the data files are written with. A later attempt requires it unchanged.
    Int64 current_schema_id = 0;
    Poco::JSON::Object::Ptr current_schema;
    ContextPtr context;
    std::optional<FormatSettings> format_settings;
    KeyDescription sort_description;
    /// The order data is sorted in, NULLs placed as the table's sort order says.
    SortDescription sort_order_description;
    /// The sample block with the key columns `sortBlockByKeyDescription` appends.
    SharedHeader header_with_sort_columns;
    /// Recorded in the manifest entries of the sorted data files; unset for a key ClickHouse orders differently from Iceberg.
    std::optional<Int32> data_file_sort_order_id;
    Int64 total_rows = 0;
    Int64 total_chunks_size = 0;
    std::optional<IcebergColumnSketches> column_sketches;

    MultipleFileWriter & getWriter(const ChunkPartitioner::PartitionKey & partition_key);
    void writePendingFile(const ChunkPartitioner::PartitionKey & partition_key, SortedPendingFile & pending_file);
    void finalizeBuffers();
    void releaseBuffers();
    void cancelBuffers();
    /// Best-effort removal of the written data files, manifests, and statistics; never throws.
    void removeDataFilesAndManifests();
    /// Appends an empty manifest to `written_manifests`.
    Iceberg::Manifest & createManifest();
    /// Writes `manifest` for `snapshot`.
    void writeManifest(Iceberg::Manifest & manifest, const Poco::JSON::Object::Ptr & snapshot);
    /// Best-effort removal of the written manifests, before they are written again on top of another parent snapshot.
    void removeManifests();
    /// Reads the latest committed metadata: on the first chunk to write the data files with it,
    /// after a commit lost to a concurrent commit to make it the base of the next attempt.
    void readLatestMetadata();
    /// One commit attempt. Returns false if the attempt lost to a concurrent commit.
    bool initializeMetadata();
    /// Waits `delay_ms` before the next commit attempt. Throws if the insert is cancelled or runs out of time meanwhile.
    void waitBeforeCommitRetry(UInt64 delay_ms);

    FileNamesGenerator filename_generator;
    std::optional<ChunkPartitioner> partitioner;
    Poco::JSON::Object::Ptr partititon_spec;
    Int64 partition_spec_id = 0;

    /// Generated once per insert so the manifests stay valid across commit retries.
    Int64 snapshot_id = 0;
    /// The snapshot referencing the written files is committed, so they must never be removed.
    bool committed = false;
    /// A commit attempt may have published the snapshot referencing the written files, so they must not be removed.
    bool commit_outcome_unknown = false;

    /// Staged manifests and manifest lists eligible for cleanup before a commit or after a confirmed rejection.
    Strings manifest_entries_in_storage;
    /// Staged statistics eligible for cleanup before a commit or after a confirmed rejection.
    std::optional<String> statistics_file_path;
    /// The manifests are written once and reused on commit retries.
    std::vector<Iceberg::Manifest> written_manifests;
    /// The manifests of the parent snapshot that the written manifests were merged with.
    std::vector<Iceberg::IcebergPathFromMetadata> replaced_parent_manifests;
    /// The written manifests were merged with the manifests of the parent snapshot, so a retry on top of another parent writes them again.
    bool manifests_depend_on_parent = false;

    std::shared_ptr<DataLake::ICatalog> catalog;
    StorageID table_id;
    CompressionMethod metadata_compression_method = CompressionMethod::None;
    /// The catalog pointer `metadata` was read from, which the catalog commit must still find.
    String base_catalog_metadata_location;
    Iceberg::PersistentTableComponents persistent_table_components;
    const DataLakeStorageSettingsPtr data_lake_settings;
    const String write_format;

};

}

#endif
