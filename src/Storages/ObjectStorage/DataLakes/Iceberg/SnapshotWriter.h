#pragma once

#include "config.h"

#if USE_AVRO

#include <functional>
#include <optional>
#include <string_view>
#include <unordered_set>
#include <vector>

#include <Interpreters/Context_fwd.h>
#include <Interpreters/StorageID.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/FileNamesGenerator.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/ManifestWriter.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/PersistentTableComponents.h>
#include <Common/Logger.h>

namespace DataLake
{
class ICatalog;
}

namespace DB
{
struct DataLakeStorageSettings;
}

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

/// The fail points of a commit, so that every writer has its own. Null means none.
struct MetadataCommitFailPoints
{
    /// The attempt is refused without being sent.
    const char * refuse = nullptr;
    /// The write of the metadata file is not sent, but reported as not confirmed.
    const char * lose_request = nullptr;
    /// The write of the metadata file lands, but is reported as not confirmed.
    const char * lose_response = nullptr;
    /// Pauses before checking whether an unconfirmed commit landed.
    const char * pause_before_reconciliation = nullptr;
};

/// The Iceberg table a writer works on in a query: `components` are the part shared by the queries to the table, the rest
/// are the storage, the catalog and the context of the query.
struct Table
{
    const PersistentTableComponents & components;
    const DataLakeStorageSettings & settings;
    ObjectStoragePtr object_storage;
    std::shared_ptr<DataLake::ICatalog> catalog;
    StorageID id;
    ContextPtr context;
    LoggerPtr log;

    /// The latest metadata, read through the catalog.
    [[nodiscard]] Poco::JSON::Object::Ptr readLatestMetadata() const;
};

/// How a writer commits a snapshot.
struct SnapshotCommitOptions
{
    /// Names the writer in the messages, e.g. `insert` or `compaction`.
    std::string_view operation;
    MetadataCommitFailPoints fail_points = {};
    size_t max_attempts = 1;
    /// The attempts after a conflict wait a random delay up to the backoff, which doubles up to `max_backoff_ms`.
    UInt64 initial_backoff_ms = 0;
    UInt64 max_backoff_ms = 0;
};

/// A new snapshot of a table, which references its manifests through its manifest list.
class Snapshot
{
public:
    /// `snapshot` is the snapshot object of `metadata`, with its manifest list at `manifest_list_path`.
    Snapshot(const Poco::JSON::Object::Ptr & metadata_, const Poco::JSON::Object::Ptr & snapshot_, IcebergPathFromMetadata manifest_list_path_);
    /// The snapshot that `commit` commits with the metadata file `metadata_file_`, on top of the metadata that the catalog
    /// points to with `base_catalog_metadata_location_`.
    Snapshot(
        const Poco::JSON::Object::Ptr & metadata_,
        const Poco::JSON::Object::Ptr & snapshot_,
        IcebergPathFromMetadata manifest_list_path_,
        GeneratedMetadataFileWithInfo metadata_file_,
        String base_catalog_metadata_location_);

    void addManifest(const Manifest & manifest);
    void addManifest(ManifestListEntry entry);
    void addDeleteManifest(DeleteManifestListEntry entry);

    /// Also references the manifests of the parent snapshot: the ones with the serialized paths `paths`, all if unset.
    void carryOverParentManifests(std::optional<std::unordered_set<String>> paths = std::nullopt);

    /// For a table of format version 3, assigns the row ids of the added rows, which sets `added-rows` of the snapshot and
    /// `next-row-id` of the table.
    void writeManifestList(
        WriteBuffer & buf, const ObjectStoragePtr & object_storage, const IcebergPathResolver & path_resolver, const ContextPtr & context);
    void writeManifestListToObjectStorage(
        const ObjectStoragePtr & object_storage, const IcebergPathResolver & path_resolver, const ContextPtr & context);

    /// Commits the snapshot with optimistic retries. An attempt refused by a concurrent commit removes its manifest list,
    /// and the next attempt commits the snapshot that `rebuild` builds on top of the latest metadata; `rebuild` returns
    /// nothing to give up. Returns false if no attempt succeeded. `commit_outcome_unknown` is set while the files of the attempt may be
    /// referenced, including when it throws: then the caller must keep them.
    using Rebuild = std::function<std::optional<Snapshot>(size_t attempt)>;
    [[nodiscard]] bool commit(
        const Table & table, const SnapshotCommitOptions & options, bool & commit_outcome_unknown, const Rebuild & rebuild) const;

    [[nodiscard]] const Poco::JSON::Object::Ptr & getSnapshotObject() const { return snapshot; }
    [[nodiscard]] Int64 getSnapshotId() const;
    [[nodiscard]] const GeneratedMetadataFileWithInfo & getMetadataFile() const;
    [[nodiscard]] const IcebergPathFromMetadata & getManifestListPath() const { return manifest_list_path; }
    [[nodiscard]] const std::vector<ManifestListEntry> & getManifests() const { return manifests; }

private:
    Poco::JSON::Object::Ptr metadata;
    Poco::JSON::Object::Ptr snapshot;
    IcebergPathFromMetadata manifest_list_path;
    std::optional<GeneratedMetadataFileWithInfo> metadata_file;
    String base_catalog_metadata_location;
    std::vector<ManifestListEntry> manifests;
    std::vector<DeleteManifestListEntry> delete_manifests;

    bool carry_over_parent_manifests = false;
    std::optional<std::unordered_set<String>> carried_over_parent_manifests;
};

}

#endif
