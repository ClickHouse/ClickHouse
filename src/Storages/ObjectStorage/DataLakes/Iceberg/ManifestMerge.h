#pragma once

#include "config.h"

#include <memory>
#include <unordered_set>

#if USE_AVRO

#include <Storages/ObjectStorage/DataLakes/Iceberg/IcebergMetadataFilesCache.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/ManifestFile.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/ManifestWriter.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/PersistentTableComponents.h>

namespace DB::Iceberg
{

class AvroForIcebergDeserializer;

DataFileColumnStatistics getColumnStatisticsForRewrite(const ParsedManifestFileEntry & entry);

DataFileEntryLineage getEntryLineageForRewrite(const ParsedManifestFileEntry & entry, const ManifestFileCacheKey & manifest);

bool manifestHasKeyMetadata(const AvroForIcebergDeserializer & deserializer);

class MergeAppend
{
public:
    static std::unique_ptr<MergeAppend> create(
        const Poco::JSON::Object::Ptr & metadata,
        Int64 parent_snapshot_id,
        Int32 partition_spec_id,
        const DataTypes & partition_types,
        Int32 schema_id,
        const String & write_format,
        const PersistentTableComponents & persistent_table_components,
        ObjectStoragePtr object_storage,
        ContextPtr context);

    std::vector<ManifestEntry> takeEntries(const Row & partition);

    std::unordered_set<String> getCarriedOverManifests() const;

private:
    struct Candidate
    {
        ManifestFileCacheKey manifest;
        Row partition;
    };

    MergeAppend() = default;

    size_t min_count_to_merge = 0;
    size_t target_size_bytes = 0;
    Int32 schema_id = 0;
    String write_format;
    const PersistentTableComponents * persistent_table_components = nullptr;
    ObjectStoragePtr object_storage;
    ContextPtr context;

    ManifestFileCacheKeys parent_manifests;
    std::vector<Candidate> candidates;
    std::unordered_set<String> replaced_manifests;
};

}

#endif
