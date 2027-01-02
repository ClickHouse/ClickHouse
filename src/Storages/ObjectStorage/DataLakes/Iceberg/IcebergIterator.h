#pragma once
#include <Storages/ObjectStorage/DataLakes/Iceberg/PersistentTableComponents.h>
#include "config.h"

#if USE_AVRO

#include <Poco/JSON/Array.h>
#include <Poco/JSON/Object.h>
#include <Poco/JSON/Parser.h>

#include <Core/Types.h>
#include <Disks/DiskObjectStorage/ObjectStorages/IObjectStorage.h>
#include <Interpreters/Context_fwd.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/ManifestFileIterator.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/SchemaProcessor.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/Snapshot.h>

#include <condition_variable>
#include <mutex>
#include <unordered_map>
#include <vector>
#include <base/defines.h>

#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Core/BackgroundSchedulePool.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/IcebergDataObjectInfo.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/IcebergMetadataFilesCache.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/IcebergTableStateSnapshot.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/ManifestFilesPruning.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/ManifestListPruning.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/PositionDeleteTransform.h>
#include <Storages/ObjectStorage/Utils.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/ExternalPathResolver.h>

namespace DB
{

namespace Iceberg
{
class ManifestFilesPrefetcher;
class RuntimeFilterFilePruning;
}

class IcebergIterator : public IObjectIterator
{
public:
    explicit IcebergIterator(
        ObjectStoragePtr object_storage_,
        ContextPtr local_context_,
        const ActionsDAG * filter_dag_,
        IDataLakeMetadata::FileProgressCallback callback_,
        Iceberg::TableStateSnapshotPtr table_snapshot_,
        Iceberg::IcebergDataSnapshotPtr data_snapshot_,
        Iceberg::PersistentTableComponents persistent_components,
        std::shared_ptr<ExternalStorageCache> external_storages_);

    ObjectInfoPtr next(size_t) override;

    size_t estimatedKeysCount() override;

    void setJoinRuntimeFilters(std::shared_ptr<const RuntimeFilterPruningPredicate> predicate) override;

    void setTopKFilter(std::shared_ptr<const FormatTopKFilterInfo> top_k_filter) override;

    ~IcebergIterator() override;

private:
    void ensureDeletesReady();
    Iceberg::ProcessedManifestFileEntryPtr nextDataFileEntry();
    /// With a TopN filter: the data files in the order of their bound of the sort column.
    Iceberg::ProcessedManifestFileEntryPtr nextDataFileEntryInTopKOrder();
    Iceberg::ManifestIteratorPtr createManifestIterator(
        const ManifestFileCacheKey & manifest_list_entry, const Iceberg::ManifestFileCacheableInfo & manifest_file) const;
    void checkDeletionVectorBlob(
        const Iceberg::DeletionVectorObject & deletion_vector,
        const Iceberg::IcebergPathFromMetadata & puffin_file,
        const Iceberg::IcebergPathFromMetadata & data_file);
    std::optional<String> storageIdentity(const Iceberg::IcebergPathFromMetadata & path) const;

    LoggerPtr logger;
    ObjectStoragePtr object_storage;
    ContextPtr local_context;
    const Iceberg::TableStateSnapshotPtr table_state_snapshot;
    Iceberg::IcebergDataSnapshotPtr data_snapshot;
    Iceberg::PersistentTableComponents persistent_components;
    /// Shared read-only by the threads parsing data and delete manifests concurrently.
    std::shared_ptr<const ActionsDAG> manifest_filter_dag;
    /// One pruner per partition spec and schema identity across this iterator's manifest walk.
    std::shared_ptr<Iceberg::SharedManifestFilesPruners> shared_file_pruners;
    IDataLakeMetadata::FileProgressCallback callback;

    /// Data manifests left after the manifest list is pruned, and the live files and all entries of the first one.
    size_t data_manifests_count = 0;
    Int64 single_data_manifest_files = 0;
    Int64 single_data_manifest_entries = -1;
    struct TopKFileOrder;
    std::unique_ptr<TopKFileOrder> top_k_file_order;

    /// Filled under `deletes_mutex` and never mutated after `deletes_ready`, so `next` may read them
    /// unguarded once it has gone through `ensureDeletesReady`.
    std::vector<Iceberg::ProcessedManifestFileEntryPtr> position_deletes_files;
    /// `position_deletes_files` grouped by the storage identity of the data file both bounds name.
    Iceberg::PositionDeletesByDataFile position_deletes_by_data_file;
    /// `positionDeleteMatchKey` of the lower and upper `file_path` bounds of `position_deletes_by_data_file.other[i]`.
    std::vector<std::pair<Iceberg::PositionDeleteMatchKey, Iceberg::PositionDeleteMatchKey>> position_delete_bound_keys;
    std::vector<Iceberg::ProcessedManifestFileEntryPtr> equality_deletes_files;
    std::mutex deletes_mutex;
    std::condition_variable delete_manifest_parsed;
    /// Delete manifests not yet taken.
    size_t delete_manifests_left TSA_GUARDED_BY(deletes_mutex) = 0;
    size_t delete_manifests_in_progress TSA_GUARDED_BY(deletes_mutex) = 0;
    bool deletes_ready TSA_GUARDED_BY(deletes_mutex) = false;
    std::exception_ptr deletes_exception TSA_GUARDED_BY(deletes_mutex);
    std::shared_ptr<ExternalStorageCache> external_storages;
    VerifiedLocalDirectories verified_directories;

    std::mutex data_files_mutex;
    std::condition_variable data_manifest_released;
    /// The delete manifests, then the data manifests: one read-ahead window for both.
    std::unique_ptr<Iceberg::ManifestFilesPrefetcher> manifests TSA_GUARDED_BY(data_files_mutex);
    /// Partially read manifests, each used by one thread at a time.
    std::vector<Iceberg::ManifestIteratorPtr> idle_data_manifests TSA_GUARDED_BY(data_files_mutex);
    size_t data_manifests_in_use TSA_GUARDED_BY(data_files_mutex) = 0;
    /// The n-th call of `nextDataFileEntry` returns the n-th produced file, kept here until that call takes it.
    size_t data_file_requests TSA_GUARDED_BY(data_files_mutex) = 0;
    size_t produced_data_files_count TSA_GUARDED_BY(data_files_mutex) = 0;
    std::unordered_map<size_t, Iceberg::ProcessedManifestFileEntryPtr> produced_data_files TSA_GUARDED_BY(data_files_mutex);
    std::exception_ptr data_files_exception TSA_GUARDED_BY(data_files_mutex);

    std::unique_ptr<Iceberg::RuntimeFilterFilePruning> runtime_filter_pruning;

    struct PuffinFooterOnce;
    std::mutex puffin_footers_mutex;
    /// Footers of the Puffin files of the attached deletion vectors, read once per query.
    UnorderedMapWithMemoryTracking<String, std::shared_ptr<PuffinFooterOnce>> puffin_footers TSA_GUARDED_BY(puffin_footers_mutex);
};
}


#endif
