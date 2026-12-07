#include "config.h"
#if USE_AVRO

#include <cstddef>
#include <memory>
#include <Formats/FormatFilterInfo.h>
#include <Formats/FormatParserSharedResources.h>
#include <Processors/Formats/Impl/ParquetV3BlockInputFormat.h>
#include <Poco/JSON/Array.h>
#include <Poco/JSON/Object.h>
#include <Poco/JSON/Stringifier.h>
#include <Common/Exception.h>


#include <Core/NamesAndTypes.h>
#include <Core/Settings.h>
#include <Databases/DataLake/Common.h>
#include <Databases/DataLake/ICatalog.h>
#include <Disks/DiskObjectStorage/ObjectStorages/StoredObject.h>
#include <Formats/FormatFactory.h>
#include <IO/ReadBufferFromFileBase.h>
#include <IO/ReadBufferFromString.h>
#include <IO/ReadHelpers.h>
#include <Interpreters/Context.h>
#include <Processors/QueryPlan/RuntimeFilterLookup.h>

#include <IO/CompressedReadBufferWrapper.h>
#include <IO/Progress.h>
#include <Interpreters/ExpressionActions.h>
#include <Storages/ObjectStorage/DataLakes/Common/Common.h>
#include <Storages/ObjectStorage/DataLakes/DataLakeStorageSettings.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/IcebergMetadataFilesCache.h>
#include <Storages/ObjectStorage/StorageObjectStorageSource.h>
#include <Storages/VirtualColumnUtils.h>

#include <Storages/ColumnsDescription.h>
#include <Storages/ObjectStorage/DataLakes/Common/AvroForIcebergDeserializer.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/Constant.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/IcebergDeletionVectorReader.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/IcebergIterator.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/IcebergMetadata.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/ManifestFile.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/ManifestFilesPruning.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/PositionDeleteTransform.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/Snapshot.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/Utils.h>
#include <Storages/ObjectStorage/Utils.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/ExternalPathResolver.h>

#include <Storages/ObjectStorage/DataLakes/Iceberg/StatelessMetadataFileGetter.h>

#include <Common/ProfileEvents.h>
#include <Common/SharedLockGuard.h>
#include <Common/UniqueLock.h>
#include <Common/logger_useful.h>

#include <Interpreters/IcebergMetadataLog.h>
#include <base/wide_integer_to_string.h>
#include <Common/ElapsedTimeProfileEventIncrement.h>


namespace ProfileEvents
{
extern const Event IcebergIteratorInitializationMicroseconds;
extern const Event IcebergMetadataReadWaitTimeMicroseconds;
extern const Event IcebergMetadataReturnedObjectInfos;
extern const Event IcebergMinMaxNonPrunedDeleteFiles;
extern const Event IcebergMinMaxPrunedDeleteFiles;
extern const Event IcebergPartitionPrunedFiles;
extern const Event IcebergPartitionPrunedManifestFiles;
extern const Event IcebergRuntimeFilterPrunedFiles;
};


namespace DB
{

namespace ErrorCodes
{
extern const int LOGICAL_ERROR;
}
namespace Setting
{
extern const SettingsBool use_iceberg_partition_pruning;
extern const SettingsBool use_iceberg_manifest_list_partition_pruning;
extern const SettingsBool enable_join_runtime_filters_index_analysis;
extern const SettingsBool use_join_runtime_filters_for_iceberg_pruning;
};

namespace Iceberg
{

/// Skips a data file whose manifest bounds cannot contain any key of the JOIN runtime filters every row of the
/// read passes. Files requested before every filter is built are not pruned.
class RuntimeFilterFilePruning
{
public:
    RuntimeFilterFilePruning(
        std::shared_ptr<const RuntimeFilterPruningPredicate> predicate_,
        ContextPtr context_,
        const IcebergSchemaProcessor & schema_processor_,
        Int32 table_schema_id_)
        : predicate(std::move(predicate_))
        , context(std::move(context_))
        , schema_processor(schema_processor_)
        , table_schema_id(table_schema_id_)
    {
    }

    bool canBePruned(const ProcessedManifestFileEntryPtr & entry)
    {
        if (entry->parsed_entry->content_type != FileContentType::DATA)
            return false;
        const ManifestFilesPruner * pruner = getPruner(entry->resolved_schema_id);
        if (!pruner)
            return false;
        const auto hyperrectangles = getDataFileHyperrectangles(
            *entry, pruner->getMinMaxColumnTypes(), IcebergPathFromMetadata::deserialize(entry->manifest_file_path));
        return pruner->canBePruned(entry, hyperrectangles) != PruningReturnStatus::NOT_PRUNED;
    }

private:
    const ManifestFilesPruner * getPruner(Int32 schema_id)
    {
        auto predicate_dag = predicate->tryGet();
        if (!predicate_dag || !*predicate_dag)
            return nullptr;

        std::lock_guard lock(mutex);
        auto & pruner = pruners[schema_id];
        if (!pruner)
            pruner = std::make_unique<ManifestFilesPruner>(
                schema_processor,
                table_schema_id,
                schema_id,
                predicate_dag->get(),
                /*partition_key_=*/nullptr,
                PartitionSpecification{},
                context);
        return pruner.get();
    }

    /// Owns the DAG the pruners point to.
    const std::shared_ptr<const RuntimeFilterPruningPredicate> predicate;
    const ContextPtr context;
    const IcebergSchemaProcessor & schema_processor;
    const Int32 table_schema_id;

    std::mutex mutex;
    /// Never erased, so the pruner `getPruner` returns stays valid after the lock is released.
    std::unordered_map<Int32, std::unique_ptr<ManifestFilesPruner>> pruners TSA_GUARDED_BY(mutex);
};

}


using namespace Iceberg;

namespace
{

/// decode path agrees on whether pruning applies.
std::shared_ptr<const ActionsDAG> makeManifestFilterDag(const ActionsDAG * filter_dag, const ContextPtr & context)
{
    if (!filter_dag)
        return nullptr;
    if (!context)
    {
        throw DB::Exception(
            DB::ErrorCodes::LOGICAL_ERROR,
            "Context is required with non-empty filter_dag to implement "
            "partition pruning for Iceberg table");
    }
    if (!context->getSettingsRef()[Setting::use_iceberg_partition_pruning].value)
        return nullptr;
    return std::make_shared<ActionsDAG>(filter_dag->clone());
}

}

IcebergIterator::IcebergIterator(
    ObjectStoragePtr object_storage_,
    ContextPtr local_context_,
    const ActionsDAG * filter_dag_,
    IDataLakeMetadata::FileProgressCallback callback_,
    Iceberg::TableStateSnapshotPtr table_snapshot_,
    Iceberg::IcebergDataSnapshotPtr data_snapshot_,
    PersistentTableComponents persistent_components_,
    std::shared_ptr<ExternalStorageCache> external_storages_)
    : logger(getLogger("IcebergIterator"))
    , object_storage(std::move(object_storage_))
    , local_context(local_context_)
    , table_state_snapshot(table_snapshot_)
    , data_snapshot(data_snapshot_)
    , persistent_components(persistent_components_)
    , manifest_filter_dag(makeManifestFilterDag(filter_dag_, local_context_))
    , callback(std::move(callback_))
    , external_storages(external_storages_)
{
    chassert(local_context);

    /// Every manifest entry is logged when the trace is requested, so the manifests cannot be skipped then.
    const bool per_entry_trace_requested
        = getIcebergMetadataLogLevel(local_context) >= DB::IcebergMetadataLogLevel::ManifestFileEntry;
    /// A manifest is skipped before it is opened, so before it is known whether its data files are read with the legacy
    /// schema and must not be skipped by partition values (see `ProcessedManifestFileEntry::matched_by_unconfirmed_names`).
    const bool may_match_by_unconfirmed_names = data_snapshot && data_snapshot->legacy_schema_scope
        && !data_snapshot->legacy_schema_scope->namesAreConfirmedByMapping();
    const bool manifest_list_pruning_enabled = manifest_filter_dag && data_snapshot && table_state_snapshot
        && data_snapshot->partition_specs && !per_entry_trace_requested && !may_match_by_unconfirmed_names
        && local_context->getSettingsRef()[Setting::use_iceberg_partition_pruning]
        && local_context->getSettingsRef()[Setting::use_iceberg_manifest_list_partition_pruning];

    /// The filter sets are shared with the reader of this table, which prepares them on its own
    /// thread, so they must be ready before any manifest is pruned.
    if (data_snapshot && manifest_filter_dag)
        VirtualColumnUtils::buildOrderedSetsForDAG(*manifest_filter_dag, local_context);

    /// The key conditions of the pruner are built over the filter DAG, so they need its ordered sets
    /// to be ready.
    std::unique_ptr<Iceberg::ManifestListPruner> manifest_list_pruner;
    if (manifest_list_pruning_enabled)
        manifest_list_pruner = std::make_unique<Iceberg::ManifestListPruner>(
            *persistent_components.schema_processor,
            table_state_snapshot->schema_id,
            data_snapshot->schema_id_on_snapshot_commit,
            data_snapshot->partition_specs,
            data_snapshot->manifest_list_entries,
            manifest_filter_dag.get(),
            local_context);

    ManifestFileCacheKeys delete_manifest_keys;
    ManifestFileCacheKeys data_manifest_keys;
    if (data_snapshot)
    {
        for (const auto & manifest_list_entry : data_snapshot->manifest_list_entries)
        {
            if (manifest_list_entry.content_type == Iceberg::ManifestFileContentType::DELETE)
            {
                delete_manifest_keys.push_back(manifest_list_entry);
                continue;
            }
            if (manifest_list_pruner
                && manifest_list_pruner->canBePruned(manifest_list_entry.partition_spec_id, manifest_list_entry.partition_summaries))
            {
                ProfileEvents::increment(ProfileEvents::IcebergPartitionPrunedManifestFiles);
                /// The data files of a skipped manifest are skipped by partition pruning just as the ones
                /// rejected entry by entry, so they are counted the same way; without this the counter
                /// silently drops to zero exactly when pruning got better.
                ProfileEvents::increment(ProfileEvents::IcebergPartitionPrunedFiles, manifest_list_entry.live_files_count);
                continue;
            }
            data_manifest_keys.push_back(manifest_list_entry);
        }
    }

    delete_manifests_left = delete_manifest_keys.size();
    ManifestFileCacheKeys manifest_keys = std::move(delete_manifest_keys);
    manifest_keys.insert(
        manifest_keys.end(), std::make_move_iterator(data_manifest_keys.begin()), std::make_move_iterator(data_manifest_keys.end()));
    manifests = std::make_unique<Iceberg::ManifestFilesPrefetcher>(
        object_storage, persistent_components, local_context, logger, std::move(manifest_keys), external_storages);
}

void IcebergIterator::setJoinRuntimeFilters(std::shared_ptr<const RuntimeFilterPruningPredicate> predicate)
{
    const auto & settings = local_context->getSettingsRef();
    if (!table_state_snapshot || !settings[Setting::use_join_runtime_filters_for_iceberg_pruning]
        || !settings[Setting::enable_join_runtime_filters_index_analysis] || !settings[Setting::use_iceberg_partition_pruning])
        return;

    LOG_DEBUG(logger, "Data files are pruned by {} JOIN runtime filter(s) once they are built", predicate->getDescriptors().size());
    runtime_filter_pruning = std::make_unique<Iceberg::RuntimeFilterFilePruning>(
        std::move(predicate), local_context, *persistent_components.schema_processor, table_state_snapshot->schema_id);
}

void IcebergIterator::ensureDeletesReady()
{
    /// Threads arriving before the deletes are ready share the delete manifests; the last one to finish sorts.
    UniqueLock lock(deletes_mutex);
    while (!deletes_ready)
    {
        /// Stored rather than rethrown from a fresh parse, so that every `next` thread sees one error.
        if (deletes_exception)
            std::rethrow_exception(copyMutableException(deletes_exception));

        if (delete_manifests_left == 0)
        {
            if (delete_manifests_in_progress != 0)
            {
                delete_manifest_parsed.wait(lock.getUnderlyingLock());
                continue;
            }

            ProfileEventTimeIncrement<Microseconds> watch(ProfileEvents::IcebergIteratorInitializationMicroseconds);
            /// Sort objects by common_partition_specification, partition_key_value and added_sequence_number.
            /// This is needed to efficiently match delete and data manifests in defineDeletesSpan().
            LOG_DEBUG(logger, "Taken {} position deletes file and {} equality deletes files in iceberg iterator", position_deletes_files.size(), equality_deletes_files.size());
            std::sort(equality_deletes_files.begin(), equality_deletes_files.end());
            std::sort(position_deletes_files.begin(), position_deletes_files.end());
            auto storage_identity = [this](const Iceberg::IcebergPathFromMetadata & path) { return storageIdentity(path); };
            position_deletes_by_data_file = Iceberg::groupPositionDeletesByDataFile(position_deletes_files, storage_identity);
            const auto & other_position_deletes = position_deletes_by_data_file.other;
            std::vector<std::pair<Iceberg::PositionDeleteMatchKey, Iceberg::PositionDeleteMatchKey>> bound_keys;
            bound_keys.reserve(other_position_deletes.size());
            for (const auto & position_delete : other_position_deletes)
            {
                const auto & lower = position_delete->parsed_entry->lower_reference_data_file_path;
                const auto & upper = position_delete->parsed_entry->upper_reference_data_file_path;
                auto match_key = [&](const Iceberg::IcebergPathFromMetadata & path)
                { return Iceberg::IcebergPathResolver::positionDeleteMatchKey(path, storageIdentity(path)); };
                auto lower_key = lower ? match_key(*lower) : Iceberg::PositionDeleteMatchKey{};
                auto upper_key = upper == lower ? lower_key : (upper ? match_key(*upper) : Iceberg::PositionDeleteMatchKey{});
                bound_keys.emplace_back(std::move(lower_key), std::move(upper_key));
            }
            position_delete_bound_keys = std::move(bound_keys);
            deletes_ready = true;
            delete_manifest_parsed.notify_all();
            break;
        }

        Iceberg::ManifestFilesPrefetcher::FetchPtr fetch;
        try
        {
            /// Lock order: `deletes_mutex`, then `data_files_mutex`.
            std::lock_guard data_lock(data_files_mutex);
            fetch = manifests->take();
        }
        catch (...)
        {
            deletes_exception = std::current_exception();
            delete_manifest_parsed.notify_all();
            throw;
        }

        if (!fetch)
        {
            /// Every slot is held by a delete manifest another thread is parsing.
            if (delete_manifests_in_progress == 0)
            {
                deletes_exception = std::make_exception_ptr(Exception(
                    ErrorCodes::LOGICAL_ERROR, "No read-ahead slot is free while no Iceberg delete manifest is being parsed"));
                delete_manifest_parsed.notify_all();
                continue;
            }
            delete_manifest_parsed.wait(lock.getUnderlyingLock());
            continue;
        }
        chassert(fetch->key().content_type == Iceberg::ManifestFileContentType::DELETE);
        --delete_manifests_left;
        ++delete_manifests_in_progress;
        lock.unlock();

        std::vector<Iceberg::ProcessedManifestFileEntryPtr> delete_files;
        std::exception_ptr error;
        try
        {
            ProfileEventTimeIncrement<Microseconds> watch(ProfileEvents::IcebergIteratorInitializationMicroseconds);
            auto manifest_file_iterator = createManifestIterator(fetch->key(), fetch->get());
            fetch.reset();
            while (auto entry = manifest_file_iterator->next())
                delete_files.push_back(std::move(entry));
        }
        catch (...)
        {
            error = std::current_exception();
        }
        fetch.reset();

        lock.lock();
        --delete_manifests_in_progress;
        if (!error)
        {
            try
            {
                for (auto & delete_file : delete_files)
                {
                    if (delete_file->parsed_entry->equality_ids.has_value())
                        equality_deletes_files.emplace_back(std::move(delete_file));
                    else
                        position_deletes_files.emplace_back(std::move(delete_file));
                }
            }
            catch (...)
            {
                error = std::current_exception();
            }
        }
        if (error && !deletes_exception)
            deletes_exception = error;
        delete_manifest_parsed.notify_all();
    }
}

Iceberg::ManifestIteratorPtr IcebergIterator::createManifestIterator(
    const ManifestFileCacheKey & manifest_list_entry, const Iceberg::ManifestFileCacheableInfo & manifest_file) const
{
    return Iceberg::ManifestFileIterator::create(
        manifest_file.getDeserializer(),
        manifest_list_entry.manifest_file_path,
        persistent_components.path_resolver,
        *persistent_components.schema_processor,
        manifest_list_entry.added_sequence_number,
        manifest_list_entry.added_snapshot_id,
        manifest_list_entry.first_row_id,
        manifest_list_entry.partition_spec_id,
        local_context,
        manifest_filter_dag,
        table_state_snapshot->schema_id,
        data_snapshot ? data_snapshot->legacy_schema_scope : nullptr);
}

struct IcebergIterator::PuffinFooterOnce
{
    std::once_flag read;
    std::shared_ptr<const Iceberg::PuffinBlobDescriptors> descriptors;
};

void IcebergIterator::checkDeletionVectorBlob(
    const Iceberg::DeletionVectorObject & deletion_vector,
    const Iceberg::IcebergPathFromMetadata & puffin_file,
    const Iceberg::IcebergPathFromMetadata & data_file)
{
    /// A Puffin file starts with its magic, so a vector at offset 0 is a bare blob without a footer.
    if (deletion_vector.content_offset == 0)
        return;

    std::shared_ptr<PuffinFooterOnce> footer;
    {
        std::lock_guard lock(puffin_footers_mutex);
        auto & slot = puffin_footers[deletion_vector.file_path];
        if (!slot)
            slot = std::make_shared<PuffinFooterOnce>();
        footer = slot;
    }
    std::call_once(
        footer->read,
        [&]
        {
            auto [puffin_storage, puffin_key] = resolveObjectStorageForPath(
                persistent_components.table_location, deletion_vector.file_path, object_storage, *external_storages, local_context,
                persistent_components.path_resolver);
            footer->descriptors = Iceberg::readPuffinBlobDescriptors(puffin_key, puffin_storage, local_context, logger);
        });

    Iceberg::checkIcebergDeletionVectorBlob(
        *footer->descriptors,
        deletion_vector.content_offset,
        deletion_vector.content_size_in_bytes,
        data_file,
        puffin_file,
        [this](const Iceberg::IcebergPathFromMetadata & path) { return storageIdentity(path); });
}

std::optional<String> IcebergIterator::storageIdentity(const Iceberg::IcebergPathFromMetadata & path) const
{
    return tryResolveStorageIdentity(
        persistent_components.table_location, path, object_storage, *external_storages, local_context,
        persistent_components.path_resolver);
}

Iceberg::ProcessedManifestFileEntryPtr IcebergIterator::nextDataFileEntry()
{
    /// The threads calling `next` share the data manifests: each one continues an idle partially read
    /// manifest, or else parses the next one, so with one thread the files come in the manifests' order.
    UniqueLock lock(data_files_mutex);
    while (true)
    {
        if (data_files_exception)
            std::rethrow_exception(copyMutableException(data_files_exception));

        Iceberg::ManifestIteratorPtr manifest;
        Iceberg::ManifestFilesPrefetcher::FetchPtr fetch;
        if (!idle_data_manifests.empty())
        {
            manifest = std::move(idle_data_manifests.back());
            idle_data_manifests.pop_back();
        }
        else
        {
            try
            {
                fetch = manifests->take();
            }
            catch (...)
            {
                data_files_exception = std::current_exception();
                data_manifest_released.notify_all();
                throw;
            }

            if (!fetch)
            {
                if (data_manifests_in_use == 0)
                    return nullptr;
                data_manifest_released.wait(lock.getUnderlyingLock());
                continue;
            }
        }

        ++data_manifests_in_use;
        lock.unlock();

        Iceberg::ProcessedManifestFileEntryPtr entry;
        std::exception_ptr error;
        try
        {
            if (fetch)
            {
                manifest = createManifestIterator(fetch->key(), fetch->get());
                fetch.reset();
            }
            entry = manifest->next();
        }
        catch (...)
        {
            error = std::current_exception();
        }
        fetch.reset();
        if (!entry)
            manifest.reset();

        lock.lock();
        --data_manifests_in_use;
        if (!error && entry)
        {
            try
            {
                idle_data_manifests.push_back(std::move(manifest));
            }
            catch (...)
            {
                error = std::current_exception();
            }
        }
        if (error && !data_files_exception)
            data_files_exception = error;
        data_manifest_released.notify_all();

        if (!error && entry)
            return entry;
    }
}

ObjectInfoPtr IcebergIterator::next(size_t)
{
    ProfileEventTimeIncrement<Microseconds> watch(ProfileEvents::IcebergMetadataReadWaitTimeMicroseconds);
    ensureDeletesReady();
    while (auto manifest_file_entry = nextDataFileEntry())
    {
        if (runtime_filter_pruning && runtime_filter_pruning->canBePruned(manifest_file_entry))
        {
            ProfileEvents::increment(ProfileEvents::IcebergRuntimeFilterPrunedFiles);
            continue;
        }
        const auto & raw_metadata_path = manifest_file_entry->parsed_entry->file_path_key.serialize();
        std::optional<bool> in_table_directory;
        auto [storage_to_use, resolved_key] = resolveObjectStorageForPath(
            persistent_components.table_location, raw_metadata_path,
            object_storage, *external_storages, local_context,
            persistent_components.path_resolver, &in_table_directory, &verified_directories);

        IcebergDataObjectInfoPtr object_info = std::make_shared<IcebergDataObjectInfo>(
            manifest_file_entry,
            raw_metadata_path,
            table_state_snapshot->schema_id,
            Iceberg::getIdentityPartitionColumnValues(*manifest_file_entry, *persistent_components.schema_processor),
            storage_to_use,
            resolved_key);

        object_info->info.requires_external_storage = (storage_to_use != object_storage);
        if (in_table_directory)
            object_info->setInTableDirectory(*in_table_directory);

        const auto & data_file_path = object_info->info.data_object_file_path_key;
        const size_t suitable_position_deletes
            = defineDeletesSpan(manifest_file_entry, position_deletes_files, /* is_equality_delete */ false, logger).size();
        size_t applied_position_deletes = 0;
        auto apply_position_delete = [&](const Iceberg::ProcessedManifestFileEntryPtr & position_delete, Iceberg::PositionDeleteScope scope)
        {
            const auto & lower = position_delete->parsed_entry->lower_reference_data_file_path;
            const auto & upper = position_delete->parsed_entry->upper_reference_data_file_path;
            LOG_TEST(
                logger,
                "Processing position delete file `{}` for data file `{}` with reference data file bounds: "
                "(lower bound: `{}`, upper bound: `{}`)",
                position_delete->parsed_entry->file_path_key,
                data_file_path,
                lower.has_value() ? maskCredentialsInURI(lower->serialize()) : "[no lower bound]",
                upper.has_value() ? maskCredentialsInURI(upper->serialize()) : "[no upper bound]");
            const auto delete_path = position_delete->parsed_entry->file_path_key.serialize();
            if (position_delete->parsed_entry->isDeletionVector())
            {
                object_info->addDeletionVector(position_delete, delete_path);
                checkDeletionVectorBlob(
                    *object_info->info.deletion_vector, position_delete->parsed_entry->file_path_key, data_file_path);
            }
            else
                object_info->addPositionDeleteFile(position_delete, delete_path, scope == Iceberg::PositionDeleteScope::ThisFile);
            ++applied_position_deletes;
        };
        if (suitable_position_deletes != 0)
        {
            const auto & path_resolver = persistent_components.path_resolver;
            const auto data_file_key = Iceberg::IcebergPathResolver::positionDeleteMatchKey(
                data_file_path, Iceberg::IcebergPathFromMetadata::makeStorageIdentity(storage_to_use, resolved_key).serialize());
            /// Both bounds name this data file, possibly spelled otherwise, so no bounds check is needed.
            const auto & single_data_file = position_deletes_by_data_file.single_data_file;
            if (auto it = data_file_key.identity ? single_data_file.find(*data_file_key.identity) : single_data_file.end();
                it != single_data_file.end())
            {
                for (const auto & position_delete : defineDeletesSpan(manifest_file_entry, it->second, /* is_equality_delete */ false, logger))
                    apply_position_delete(position_delete, Iceberg::PositionDeleteScope::ThisFile);
            }
            const auto & other = position_deletes_by_data_file.other;
            for (const auto & position_delete : defineDeletesSpan(manifest_file_entry, other, /* is_equality_delete */ false, logger))
            {
                const auto & lower = position_delete->parsed_entry->lower_reference_data_file_path;
                const auto & upper = position_delete->parsed_entry->upper_reference_data_file_path;
                const auto & [lower_key, upper_key] = position_delete_bound_keys[static_cast<size_t>(&position_delete - other.data())];
                const auto scope = path_resolver.matchPositionDeleteBounds(lower, lower_key, upper, upper_key, data_file_path, data_file_key);
                /// Skip position deletes that do not match the data file path.
                if (scope == Iceberg::PositionDeleteScope::None)
                {
                    LOG_TEST(
                        logger,
                        "Skipping position delete file `{}` for data file `{}` because position delete has out of bounds reference data file "
                        "bounds: "
                        "(lower bound: `{}`, upper bound: `{}`)",
                        position_delete->parsed_entry->file_path_key,
                        data_file_path,
                        lower.has_value() ? maskCredentialsInURI(lower->serialize()) : "[no lower bound]",
                        upper.has_value() ? maskCredentialsInURI(upper->serialize()) : "[no upper bound]");
                    continue;
                }
                apply_position_delete(position_delete, scope);
            }
            /// Includes the delete files of other data files, which the lookup never visits.
            ProfileEvents::increment(ProfileEvents::IcebergMinMaxPrunedDeleteFiles, suitable_position_deletes - applied_position_deletes);
            ProfileEvents::increment(ProfileEvents::IcebergMinMaxNonPrunedDeleteFiles, applied_position_deletes);
        }

        if (object_info->info.hasPositionDeletes())
        {
            LOG_DEBUG(
                logger,
                "Finally got {} position delete elements for data file {}",
                object_info->info.position_deletes_objects.size(),
                object_info->info.data_object_file_path_key);
        }

        for (const auto & equality_delete :
             defineDeletesSpan(manifest_file_entry, equality_deletes_files, /* is_equality_delete */ true, logger))
        {
            object_info->addEqualityDeleteObject(
                equality_delete, equality_delete->parsed_entry->file_path_key.serialize());
        }

        if (!object_info->info.equality_deletes_objects.empty())
        {
            LOG_DEBUG(
                logger,
                "Finally got {} equality delete elements for data file {}",
                object_info->info.equality_deletes_objects.size(),
                object_info->info.data_object_file_path_key);
        }

        /// Only distributed tasks need compatibility checks, which resolve every delete-file path.
        if (tasks_go_to_other_replicas)
        {
            /// Replicas need not share the coordinator's filesystem, so the first local file outside the table is reported.
            /// A key in the base storage may still leave the queried directory, e.g. through `..` segments.
            auto check_external_local = [&](const ObjectStoragePtr & storage, const String & key, const String & file_path)
            {
                if (storage->getType() == ObjectStorageType::Local && !object_info->getExternalLocalPath()
                    && !isObjectInTableDirectory(
                        storage, key, object_storage, persistent_components.path_resolver.getTableRoot(), &verified_directories))
                    object_info->setExternalLocalPath(file_path);
            };
            check_external_local(storage_to_use, resolved_key, raw_metadata_path);

            /// Old workers open delete paths as keys in the base storage, so they receive the resolved keys.
            /// A delete file in another storage requires the new protocol.
            auto resolve_delete_path = [&](const String & file_path)
            {
                auto [del_storage, del_key] = resolveObjectStorageForPath(
                    persistent_components.table_location, file_path, object_storage, *external_storages, local_context,
                    persistent_components.path_resolver);
                check_external_local(del_storage, del_key, file_path);
                if (del_storage != object_storage)
                    object_info->info.requires_external_storage = true;
                else
                    object_info->info.delete_file_keys_in_base_storage.emplace(file_path, std::move(del_key));
            };
            for (const auto & del : object_info->info.position_deletes_objects)
                resolve_delete_path(del.file_path);
            for (const auto & del : object_info->info.equality_deletes_objects)
                resolve_delete_path(del.file_path);
            if (object_info->info.deletion_vector.has_value())
                resolve_delete_path(object_info->info.deletion_vector->file_path);
        }

        ProfileEvents::increment(ProfileEvents::IcebergMetadataReturnedObjectInfos);

        if (callback)
            callback(FileProgress(0, size_t(manifest_file_entry->parsed_entry->file_size_in_bytes)));

        return object_info;
    }

    return nullptr;
}

size_t IcebergIterator::estimatedKeysCount()
{
    if (!data_snapshot)
        return 0;

    size_t data_files_count = 0;
    for (const auto & manifest_list_entry : data_snapshot->manifest_list_entries)
    {
        if (manifest_list_entry.content_type != Iceberg::ManifestFileContentType::DATA)
            continue;
        if (manifest_list_entry.live_files_count <= 0)
            return std::numeric_limits<size_t>::max();
        data_files_count += static_cast<size_t>(manifest_list_entry.live_files_count);
    }
    return data_files_count;
}

IcebergIterator::~IcebergIterator() = default;
}

#endif
