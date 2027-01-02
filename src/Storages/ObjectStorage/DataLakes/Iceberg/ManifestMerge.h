#pragma once

#include "config.h"

#if USE_AVRO

#include <functional>

#include <Storages/ObjectStorage/DataLakes/Iceberg/ExternalPathResolver.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/IcebergMetadataFilesCache.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/ManifestFile.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/ManifestWriter.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/PersistentTableComponents.h>
#include <Common/VectorWithMemoryTracking.h>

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

struct ManifestToMerge
{
    ManifestFileCacheKey manifest;
    VectorWithMemoryTracking<ProcessedManifestFileEntryPtr> data_files;
};

using ManifestsToMerge = VectorWithMemoryTracking<ManifestToMerge>;
using ReadManifestIfMergeable
    = std::function<std::optional<VectorWithMemoryTracking<ProcessedManifestFileEntryPtr>>(const ManifestFileCacheKey &)>;

class ManifestCompactionSearcher
{
public:
    ManifestCompactionSearcher(ManifestMergeSettings settings_, Int32 partition_spec_id_, DataTypes partition_types_);

    void addManifest(const ManifestFileCacheKey & manifest);

    [[nodiscard]] ManifestsToMerge getManifestsForMerge(const Row & partition, const ReadManifestIfMergeable & read_if_mergeable) const;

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

/// `table_format_version` and `table_partition_specs` are the `format-version` and the partition specs of the metadata.json
/// that the manifest is read for.
std::optional<VectorWithMemoryTracking<ProcessedManifestFileEntryPtr>> readManifestIfMergeable(
    const ManifestFileCacheKey & manifest,
    const Row & partition,
    Int32 schema_id,
    Int32 table_format_version,
    const Poco::JSON::Array::Ptr & table_partition_specs,
    const String & file_format,
    const PersistentTableComponents & persistent_table_components,
    ObjectStoragePtr object_storage,
    ExternalStorageCache & external_storages,
    ContextPtr context);

void mergeManifests(
    Manifest & target,
    const ManifestsToMerge & manifests);

}

#endif
