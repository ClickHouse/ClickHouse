#pragma once

#include "config.h"

#if USE_AVRO

#include <optional>
#include <unordered_set>
#include <vector>

#include <Interpreters/Context_fwd.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/ManifestWriter.h>

namespace DB::Iceberg
{

/// How the manifest list of a snapshot describes one of its manifests.
struct ManifestListEntry
{
    explicit ManifestListEntry(const Manifest & manifest);

    IcebergPathFromMetadata path;
    Int64 size = 0;
    Int64 partition_spec_id = 0;
    FileContentType content_type = FileContentType::DATA;
    /// Unset to leave the `partitions` field null.
    std::optional<ManifestPartitionSummary> partition_summary;
    Int64 added_files_count = 0;
    Int64 added_rows_count = 0;
    Int64 existing_files_count = 0;
    Int64 existing_rows_count = 0;
    /// The lineage of a manifest that an earlier snapshot added; unset for the snapshot of the manifest list.
    std::optional<Int64> added_snapshot_id;
    std::optional<Int64> sequence_number;
    std::optional<Int64> min_sequence_number;

    /// Carries over the lineage of earlier snapshots, whose row ids are not known.
    [[nodiscard]] bool keepsLineage() const;
};

/// A delete manifest that the snapshot rewrites, which keeps some of its entries and removes others.
struct DeleteManifestListEntry
{
    IcebergPathFromMetadata path;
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
    std::optional<PartitionFieldSummaries> serialized_partition_summary;
};

/// A new snapshot of a table, which references its manifests through its manifest list.
class Snapshot
{
public:
    /// `snapshot` is the snapshot object of `metadata`, with its manifest list at `manifest_list_path`.
    Snapshot(const Poco::JSON::Object::Ptr & metadata_, const Poco::JSON::Object::Ptr & snapshot_, IcebergPathFromMetadata manifest_list_path_);

    void addManifest(const Manifest & manifest);
    void addManifest(ManifestListEntry entry);
    void addDeleteManifest(DeleteManifestListEntry entry);

    /// Also references the manifests of the parent snapshot: the ones with the serialized paths `paths`, all if unset.
    void carryOverParentManifests(std::optional<std::unordered_set<String>> paths = std::nullopt);
    /// The manifests of the parent snapshot with the paths `paths` are not carried over, because the new manifests hold their files.
    void replaceParentManifests(const std::vector<IcebergPathFromMetadata> & paths);

    /// For a table of format version 3, assigns the row ids of the added rows, which sets `added-rows` of the snapshot and
    /// `next-row-id` of the table.
    void writeManifestList(
        WriteBuffer & buf, const ObjectStoragePtr & object_storage, const IcebergPathResolver & path_resolver, const ContextPtr & context);
    void writeManifestListToObjectStorage(
        const ObjectStoragePtr & object_storage, const IcebergPathResolver & path_resolver, const ContextPtr & context);

    [[nodiscard]] const Poco::JSON::Object::Ptr & getSnapshotObject() const { return snapshot; }
    [[nodiscard]] const IcebergPathFromMetadata & getManifestListPath() const { return manifest_list_path; }
    [[nodiscard]] const std::vector<ManifestListEntry> & getManifests() const { return manifests; }

private:
    Poco::JSON::Object::Ptr metadata;
    Poco::JSON::Object::Ptr snapshot;
    IcebergPathFromMetadata manifest_list_path;
    std::vector<ManifestListEntry> manifests;
    std::vector<DeleteManifestListEntry> delete_manifests;

    bool carry_over_parent_manifests = false;
    std::optional<std::unordered_set<String>> carried_over_parent_manifests;
    std::unordered_set<String> replaced_parent_manifests;
};

}

#endif
