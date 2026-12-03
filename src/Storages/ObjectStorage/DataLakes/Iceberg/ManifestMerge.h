#pragma once

#include "config.h"

#if USE_AVRO

#include <functional>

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

ManifestEntry makeExistingManifestEntry(const ProcessedManifestFileEntry & file, const ManifestFileCacheKey & manifest);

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

    ManifestFileCacheKeys getManifestsForMerge(const Row & partition, const std::function<bool(const ManifestFileCacheKey &)> & can_merge) const;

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

bool canMergeManifest(
    const ManifestFileCacheKey & manifest,
    const Row & partition,
    Int32 schema_id,
    const String & file_format,
    const PersistentTableComponents & persistent_table_components,
    ObjectStoragePtr object_storage,
    ContextPtr context);

void mergeManifests(
    Manifest & target,
    const ManifestFileCacheKeys & manifests,
    Int32 schema_id,
    const PersistentTableComponents & persistent_table_components,
    ObjectStoragePtr object_storage,
    ContextPtr context);

}

#endif
