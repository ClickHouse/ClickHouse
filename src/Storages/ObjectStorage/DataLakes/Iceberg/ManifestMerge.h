#pragma once

#include "config.h"

#if USE_AVRO

#include <Storages/ObjectStorage/DataLakes/Iceberg/IcebergMetadataFilesCache.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/ManifestFile.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/ManifestWriter.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/PersistentTableComponents.h>

namespace DB
{
struct Settings;
}

namespace DB::Iceberg
{

class AvroForIcebergDeserializer;

DataFileColumnStatistics getColumnStatisticsForRewrite(const ParsedManifestFileEntry & entry);

DataFileEntryLineage getEntryLineageForRewrite(const ParsedManifestFileEntry & entry, const ManifestFileCacheKey & manifest);

bool manifestHasKeyMetadata(const AvroForIcebergDeserializer & deserializer);

IcebergPathFromMetadata getManifestListPath(const Poco::JSON::Object::Ptr & metadata, Int64 snapshot_id);

struct ManifestMergeSettings
{
    size_t min_count_to_merge = 0;
    size_t target_size_bytes = 0;
};

std::optional<ManifestMergeSettings> getManifestMergeSettings(const Poco::JSON::Object::Ptr & metadata, const Settings & settings);

class ManifestCompactionSearcher
{
public:
    ManifestCompactionSearcher(ManifestMergeSettings settings_, Int32 partition_spec_id_, DataTypes partition_types_);

    void addManifest(const ManifestFileCacheKey & manifest);

    ManifestFileCacheKeys getManifestsForMerge(const Row & partition) const;

private:
    struct SinglePartitionManifest
    {
        ManifestFileCacheKey manifest;
        Row partition;
    };

    const ManifestMergeSettings settings;
    const Int32 partition_spec_id;
    const DataTypes partition_types;
    std::vector<SinglePartitionManifest> manifests;
};

ManifestFileCacheKeys mergeManifests(
    Manifest & target,
    const ManifestFileCacheKeys & manifests,
    const Row & partition,
    Int32 schema_id,
    const PersistentTableComponents & persistent_table_components,
    ObjectStoragePtr object_storage,
    ContextPtr context);

}

#endif
