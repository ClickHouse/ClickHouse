#pragma once

#include <Storages/IPartitionStrategy.h>
#include <Formats/FormatSettings.h>
#include <Storages/prepareReadingFromFormat.h>
#include <Interpreters/ActionsDAG.h>
#include <Disks/DiskObjectStorage/ObjectStorages/IObjectStorage.h>
#include <Storages/ObjectStorage/DataLakes/DataLakeStorageSettings.h>
#include <Interpreters/SecretArgumentsSpec.h>
#include <Parsers/StorageID.h>
#include <Databases/DataLake/ICatalog.h>
#include <Databases/LoadingStrictnessLevel.h>
#include <Storages/MutationCommands.h>
#include <Storages/AlterCommands.h>
#include <Storages/PartitionCommands.h>
#include <Storages/IStorage.h>
#include <Common/Exception.h>
#include <Storages/StorageFactory.h>
#include <Formats/FormatFilterInfo.h>
#include <Storages/ObjectStorage/DataLakes/IDataLakeMetadata.h>
#include <unordered_set>
#include <unordered_map>
#include <deque>
#include <chrono>
#include <optional>
#include <Common/CopyableMutex.h>
#include <IO/StorageCredentialsProvider.h>
#include <Storages/MergeTree/BackgroundJobsAssignee.h>
#include <Common/SettingsChanges.h>
#include <Common/SharedMutex.h>

namespace DB
{

class StorageObjectStorage;
class NamedCollection;
class SinkToStorage;
class IDataLakeMetadata;
struct IObjectIterator;
using SinkToStoragePtr = std::shared_ptr<SinkToStorage>;
using ObjectIterator = std::shared_ptr<IObjectIterator>;

struct StorageParsedArguments;

namespace ErrorCodes
{
    extern const int NOT_IMPLEMENTED;
}


struct StorageObjectStorageQuerySettings
{
    /// Insert settings:
    bool truncate_on_insert = false;
    bool create_new_file_on_insert = false;
    /// If not zero, a new file is started as soon as this number of bytes is written into the current one.
    size_t split_on_write_by_size_bytes = 0;

    /// Schema inference settings:
    bool schema_inference_use_cache = false;
    SchemaInferenceMode schema_inference_mode = SchemaInferenceMode::DEFAULT;

    /// List settings:
    bool skip_empty_files = false;
    size_t list_object_keys_size = 0;
    bool throw_on_zero_files_match = false;
    bool ignore_non_existent_file = false;
    /// Number of threads used to list a globbed path in parallel (1 = serial listing).
    size_t list_object_parallelism = 1;
    /// Skip objects with a path segment starting with '_' or '.' below the non-glob prefix
    /// when listing by glob. Tables with hive partition strategy skip them unconditionally.
    bool skip_hidden_files = false;
};


class StorageObjectStorageConfiguration
{
public:
    StorageObjectStorageConfiguration() = default;
    virtual ~StorageObjectStorageConfiguration() = default;


    static constexpr auto SCHEMA_HASH_WILDCARD = "{_schema_hash}";

    struct Path
    {
        Path() = default;
        /// A partial prefix is a prefix that does not represent an actual object (directory or file), usually strings that do not end with a slash character.
        /// Example: `table_root/year=20`. AWS S3 supports partial prefixes, but HDFS does not.
        Path(const std::string & path_) : path(path_) {} /// NOLINT(google-explicit-constructor)

        std::string path;

        [[nodiscard]] bool hasPartitionWildcard() const;
        [[nodiscard]] bool hasSchemaHashWildcard() const;
        [[nodiscard]] bool hasGlobsIgnorePlaceholders() const;
        [[nodiscard]] bool hasGlobs() const;
        [[nodiscard]] std::string cutGlobs(bool supports_partial_prefix) const;
    };

    using Paths = std::vector<Path>;

    /// Initialize configuration from either AST or NamedCollection.
    /// `mode` distinguishes a fresh `CREATE TABLE` from `ATTACH`/server-startup paths; some
    /// validations (for example the data lake `compression_method` rejection) only apply
    /// when the user supplies a fresh definition, i.e. `mode == LoadingStrictnessLevel::CREATE`.
    /// Every other mode replays a definition that was already accepted when the table was
    /// created - `ATTACH`/`FORCE_ATTACH`/`FORCE_RESTORE`, and `SECONDARY_CREATE` (`RESTORE TABLE`
    /// and `DatabaseReplicated::recoverLostReplica`) - and skips the validation, so old persisted
    /// metadata still loads after an upgrade.
    static void initialize(
        StorageObjectStorageConfiguration & configuration_to_initialize,
        ASTs & engine_args,
        ContextPtr local_context,
        bool with_table_structure,
        const StorageID * table_id = nullptr,
        LoadingStrictnessLevel mode = LoadingStrictnessLevel::CREATE,
        bool is_restore_from_backup = false);

    /// Storage type: s3, hdfs, azure, local.
    [[nodiscard]] virtual ObjectStorageType getType() const = 0;
    [[nodiscard]] virtual std::string getTypeName() const = 0;
    /// Engine name: S3, HDFS, Azure.
    [[nodiscard]] virtual std::string getEngineName() const = 0;
    /// The spec of the engine, for the checks of named collection overrides.
    [[nodiscard]] virtual SecretArgumentsSpec getSecretArgumentsSpec() const = 0;
    /// Sometimes object storages have something similar to chroot or namespace, for example
    /// buckets in S3. If object storage doesn't have any namepaces return empty string.
    [[nodiscard]] virtual std::string getNamespaceType() const { return "namespace"; }


    /// Base path for the object key. May be modified after construction by placeholder resolution.
    [[nodiscard]] virtual Path getRawPath() const = 0;
    virtual void setRawPath(const Path & path) = 0;

    /// The URI that source grant filters are matched against; empty when only the whole-source grant applies.
    [[nodiscard]] virtual String getRawURI() const = 0;

    /// The function returns the URI of the object at `write_path` in the form the source access check uses, so that a
    /// write to a path computed at write time is checked against the same filtered grants. An empty string means that
    /// only an unfiltered grant allows the write, e.g. when the raw URI does not end with the raw path.
    [[nodiscard]] virtual String getURIForAccessCheck(const String & write_path) const;

    [[nodiscard]] const Path & getPathForRead() const;
    // Path used for writing, it should not be globbed and might contain a partition key
    [[nodiscard]] Path getPathForWrite(const std::string & partition_id = "") const;
    /// The keys of the objects of a partition when the data written into it is split into several objects,
    /// see `IPartitionStrategy::getNumberedPathsForWrite`. `path_for_write` is what `getPathForWrite` has
    /// returned for this partition.
    [[nodiscard]] NumberedFileNames getNumberedPathsForWrite(const std::string & partition_id, const std::string & path_for_write) const;

    void setPathForRead(const Path & path)
    {
        read_path = path;
    }

    /*
     * When using `s3_create_new_file_on_insert`, each new file path generated will be appended to the path list.
     * This list is used to determine the next file name and the set of files that shall be read from remote storage.
     * This is not ideal, there are much better ways to implement reads and writes. It should be eventually removed
     */
    /// The list is mutated by the writes - an insert with `*_create_new_file_on_insert` or
    /// `*_split_on_write_by_size_bytes` appends the keys it writes to it, and a truncating insert retires them -
    /// while the reads snapshot it at planning time, so it is guarded by `paths_mutex` and handed out by value.
    /// The backends keep the storage of the list (`keys`, `blobs_paths`, `paths`) and reach it only through
    /// `getPathsUnlocked` / `getMutablePathsUnlocked` / `setPathsUnlocked`, which are called with the mutex held.
    [[nodiscard]] Paths getPaths() const
    {
        std::lock_guard lock(paths_mutex);
        return getPathsUnlocked();
    }

    [[nodiscard]] size_t getPathsCount() const
    {
        std::lock_guard lock(paths_mutex);
        return getPathsUnlocked().size();
    }

    void setPaths(const Paths & paths)
    {
        std::lock_guard lock(paths_mutex);
        setPathsUnlocked(paths);
    }

    /// Appends a path to the list, unless it is already there.
    /// An insert split by size publishes every object it writes, so the list is mutated in place rather than
    /// copied per object - a split export of thousands of objects would otherwise copy the whole list as many times.
    /// `written_by_split` marks a key written by an insert with `*_split_on_write_by_size_bytes`, see `getSplitTailPaths`.
    /// Either both the path and its provenance are registered, or nothing is: if it throws (e.g. on an allocation),
    /// the list is left as it was, and the writer removes the object that it has not managed to register.
    void appendPath(const Path & path, bool written_by_split);

    /// The keys after the first one that were written by an insert split by size, in the order of the list.
    /// A truncating insert that is not split itself deletes only these: the keys that an insert stepped aside
    /// into with `*_create_new_file_on_insert` alone are kept, as they always were.
    [[nodiscard]] Strings getSplitTailPaths() const
    {
        std::lock_guard lock(paths_mutex);
        const Paths & paths = getPathsUnlocked();
        Strings result;
        for (size_t i = 1; i < paths.size(); ++i)
            if (paths_written_by_split.contains(paths[i].path))
                result.push_back(paths[i].path);
        return result;
    }

    /// Drops a path from the list. Used to retire a key as soon as it has been removed from the object storage.
    void retirePath(const String & path)
    {
        std::lock_guard lock(paths_mutex);
        paths_written_by_split.erase(path);
        Paths & paths = getMutablePathsUnlocked();
        if (std::erase_if(paths, [&](const auto & p) { return p.path == path; }) == 0)
            return;
        onPathsUpdatedUnlocked();
    }

    /// A key that a write has chosen but has not committed yet is in the list of the paths of neither the
    /// table nor the object storage: the readers must not see it before the object is there, and the object
    /// appears only when the write is finalized. Nothing would then stop a concurrent insert into the same
    /// table from generating the same key and overwriting the data of the first one. A writer therefore
    /// reserves every key it generates, and the key generation of the other writers steps over the reserved
    /// keys exactly like it steps over the objects that already exist. The reservations are writer-only:
    /// no read ever sees them, and they are released when the insert is over - see `WrittenPathReservations`.
    ///
    /// Returns false when the key is already reserved by another insert into this table, or names an object
    /// that this table has already published or committed, see `commitPathWrittenByInsert`. A published key is
    /// checked here as well, under the same lock, and not only in the object storage: the insert that wrote it
    /// publishes it before it releases the reservation, so a key is never free for a moment in between, whatever
    /// the object storage reports about a just written object - not every S3 implementation answers `HEAD`
    /// consistently right after the `PUT` has returned.
    /// The list is scanned once per generated key, that is once per object written, which is negligible next to
    /// writing the object itself.
    bool tryReservePathForWrite(const String & path)
    {
        std::lock_guard lock(paths_mutex);
        const Paths & paths = getPathsUnlocked();
        if (std::find_if(paths.begin(), paths.end(), [&](const auto & p) { return p.path == path; }) != paths.end())
            return false;
        if (paths_committed_by_writes.contains(path))
            return false;
        return paths_reserved_for_write.paths.insert(path).second;
    }

    /// The same for the key an insert starts with - the raw path of a plain table, or the path of a partition.
    /// It is a part of the table already, so it is published whether its object exists or not, and it is
    /// reserved against the concurrent inserts into the table only: when the object is not there yet, the
    /// reservation is the only thing that tells the concurrent inserts apart, and they would all write it.
    /// Returns false when another insert into this table is writing this key right now.
    /// A truncating insert reserves the published keys it removes in the same way, see `removeStaleSplitObjects`.
    bool tryReserveStartingPathForWrite(const String & path)
    {
        std::lock_guard lock(paths_mutex);
        return paths_reserved_for_write.paths.insert(path).second;
    }

    void releasePathReservedForWrite(const String & path)
    {
        std::lock_guard lock(paths_mutex);
        paths_reserved_for_write.paths.erase(path);
    }

    /// A partitioned insert writes the keys of the partitions, which are not in the list of the paths of the table:
    /// the table reads the raw path, not the keys it has generated from it. A key it has committed is kept here
    /// instead, so that it stays taken for the other inserts into the table after the insert that wrote it has
    /// released the reservation - exactly like a published key, see `tryReservePathForWrite`. Otherwise only the
    /// object storage would tell that the key is taken, and it may not report a just written object yet.
    /// The raw path of a plain table is kept here as well once an insert has committed its object: it is in the
    /// list of the paths whether its object exists or not, so the list does not tell whether it is taken.
    /// The set only bridges the time until the object storage reports a just written object: a key is kept for
    /// `CommittedPaths::retention` after its object is committed, and then the object storage alone tells that it is
    /// taken. Otherwise a long-lived table that keeps writing new partitions would keep one key per object it has
    /// ever written. A truncating insert and `TRUNCATE TABLE` drop the keys of the objects they remove right away.
    void commitPathWrittenByInsert(const String & path)
    {
        std::lock_guard lock(paths_mutex);
        paths_committed_by_writes.commit(path);
    }

    [[nodiscard]] bool isPathCommittedByInsert(const String & path) const
    {
        std::lock_guard lock(paths_mutex);
        return paths_committed_by_writes.contains(path);
    }

    void forgetPathCommittedByInsert(const String & path)
    {
        std::lock_guard lock(paths_mutex);
        paths_committed_by_writes.forget(path);
    }

    [[nodiscard]] virtual String getDataSourceDescription() const = 0;
    [[nodiscard]] virtual String getNamespace() const = 0;

    [[nodiscard]] virtual String getDataSourceDescriptionForNamespace(const String &) const { return getDataSourceDescription(); }

    [[nodiscard]] virtual StorageObjectStorageQuerySettings getQuerySettings(const ContextPtr &) const = 0;

    /// Add/replace structure and format arguments in the AST arguments if they have 'auto' values.
    virtual void addStructureAndFormatToArgsIfNeeded(
        ASTs & args, const String & structure_, const String & format_, ContextPtr context, bool with_structure) = 0;

    [[nodiscard]] bool isNamespaceWithGlobs() const;

    [[nodiscard]] virtual bool isArchive() const { return false; }
    [[nodiscard]] bool isPathInArchiveWithGlobs() const;
    [[nodiscard]] virtual std::string getPathInArchive() const;

    virtual void check(ContextPtr context);
    /// Throws if `http_forbid_headers` forbids a header of the definition or of its client.
    virtual void checkHeaders(ContextPtr /* context */, IObjectStorage & /* object_storage */) const {}
    virtual void validateNamespace(const String & /* name */) const {}

    virtual ObjectStoragePtr createObjectStorage(ContextPtr context, bool is_readonly, StorageCredentialsProviderPtr credentials_provider) = 0;
    [[nodiscard]] virtual bool isStaticConfiguration() const { return true; }

    [[nodiscard]] virtual bool isDataLakeConfiguration() const { return false; }

    /// True if the URL had user information, which was ignored (only S3 URLs). `initialize` rejects it in a new definition.
    [[nodiscard]] virtual bool isURLUserInfoIgnored() const { return false; }
    [[nodiscard]] virtual bool isIcebergConfiguration() const { return false; }
    [[nodiscard]] virtual bool isDeltaLakeConfiguration() const { return false; }

    /// Data file formats a data lake engine can actually read back. A data lake stores its data
    /// files in one of a few columnar/row formats named by the table format's own specification;
    /// anything else either corrupts the table on write or is silently misread, because the
    /// readers never consult the file extension to decide how to parse a data file.
    /// Empty means "no restriction" - that is the case for the plain object storage engines.
    [[nodiscard]] virtual Strings getSupportedDataLakeFormats() const { return {}; }

    [[nodiscard]] virtual bool supportsFullyQualifiedPaths() const { return false; }

    /// Set by an Iceberg or Delta Lake table function that only a filtered source grant allows, before the metadata is built.
    /// It checks the grant for a path in the storage, or for a URI in another bucket.
    using SourceAccessCheck = std::function<void(const String & path, bool is_uri)>;
    void setSourceAccessCheck(SourceAccessCheck check) { source_access_check = std::move(check); }
    [[nodiscard]] const SourceAccessCheck & getSourceAccessCheck() const { return source_access_check; }
    [[nodiscard]] bool isSourceAccessFiltered() const { return static_cast<bool>(source_access_check); }

    [[nodiscard]] virtual bool supportsTotalRows(ContextPtr, ObjectStorageType) const { return false; }
    virtual std::optional<size_t> totalRows(ContextPtr, const std::optional<DataLakeTableStateSnapshot> &) { return {}; }
    [[nodiscard]] virtual bool supportsTotalBytes(ContextPtr, ObjectStorageType) const { return false; }
    virtual std::optional<size_t> totalBytes(ContextPtr) { return {}; }
    virtual std::optional<MinMaxCountStatistics>
    getMinMaxCountStatistics(const MinMaxCountColumns &, ContextPtr, const std::optional<DataLakeTableStateSnapshot> &) { return {}; }
    /// NOTE: In this function we are going to check is data which we are going to read sorted by sorting key specified in StorageMetadataPtr.
    /// It may look confusing that this function checks only StorageMetadataPtr, and not StorageSnapshot.
    /// However snapshot_id is specified in StorageMetadataPtr, so we can extract necessary information from it.
    [[nodiscard]] virtual bool isDataSortedBySortingKey(StorageMetadataPtr, ContextPtr) const { return false; }

    virtual std::shared_ptr<IDataLakeMetadata> getExternalMetadata() { return {}; }

    virtual void setExplicitMetadataFilePath(const String & /*path*/) {}

    [[nodiscard]] virtual std::shared_ptr<NamesAndTypesList> getInitialSchemaByPath(ContextPtr, ObjectInfoPtr) const { return {}; }

    [[nodiscard]] virtual std::shared_ptr<const ActionsDAG> getSchemaTransformer(ContextPtr, ObjectInfoPtr) const { return {}; }

    virtual void modifyFormatSettings(FormatSettings &, const Context &) const {}

    virtual void addDeleteTransformers(
        ObjectInfoPtr object_info,
        QueryPipelineBuilder & builder,
        const std::optional<FormatSettings> & format_settings,
        FormatParserSharedResourcesPtr parser_shared_resources,
        ContextPtr local_context) const;

    virtual ReadFromFormatInfo prepareReadingFromFormat(
        ObjectStoragePtr object_storage,
        const Strings & requested_columns,
        const StorageSnapshotPtr & storage_snapshot,
        bool supports_subset_of_columns,
        bool supports_tuple_elements,
        ContextPtr local_context,
        const PrepareReadingFromFormatHiveParams & hive_parameters);

    static String computeSchemaHash(const ColumnsDescription & columns);
    void setSchemaHash(const String & hash);

    void initPartitionStrategy(ASTPtr partition_by, const ColumnsDescription & columns, ContextPtr context);

    [[nodiscard]] virtual std::optional<DataLakeTableStateSnapshot> getTableStateSnapshot(ContextPtr local_context) const;
    [[nodiscard]] virtual std::unique_ptr<StorageInMemoryMetadata> buildStorageMetadataFromState(const DataLakeTableStateSnapshot & state, ContextPtr local_context) const;
    [[nodiscard]] virtual bool shouldReloadSchemaForConsistency(ContextPtr local_context) const;
    [[nodiscard]] virtual std::optional<ColumnsDescription> tryGetTableStructureFromMetadata(ContextPtr local_context) const;

    [[nodiscard]] virtual bool supportsFileIterator() const { return false; }
    [[nodiscard]] virtual bool supportsParallelInsert() const { return false; }
    [[nodiscard]] virtual bool supportsWrites() const { return true; }

    [[nodiscard]] virtual bool supportsCreateFromExistingTableInCatalog() const { return false; }

    [[nodiscard]] virtual bool supportsPartialPathPrefix() const { return true; }

    virtual ObjectIterator iterate(
        const ActionsDAG * /* filter_dag */,
        std::function<void(FileProgress)> /* callback */,
        size_t /* list_batch_size */,
        StorageMetadataPtr /*storage_metadata*/,
        ContextPtr /*context*/)
    {
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Method iterate() is not implemented for configuration type {}", getTypeName());
    }

    virtual void update(ObjectStoragePtr object_storage, ContextPtr local_context);

    /// Request settings given as explicit arguments, which `update` keeps over the server config.
    virtual std::map<String, String> getExplicitRequestSettings() const { return {}; }

    /// The settings that the other nodes of a cluster must use when they read this storage for the query of the initiator,
    /// whatever the settings of that query are. They are put into the `SETTINGS` clause of the query that is sent to them.
    virtual SettingsChanges getSettingsToForceOnClusterNodes() const { return {}; }
    virtual void lazyInitializeIfNeeded(ObjectStoragePtr object_storage, ContextPtr local_context);

    /// For a table created on top of a server disk: the config section of the disk that holds the
    /// backend object storage settings. Follows `disk` references of layered disk configs (e.g. a
    /// cache disk over an S3 disk resolves to the S3 disk's section) and descends into the local
    /// location's subsection for multi-location disks. Returns std::nullopt when the disk is not
    /// present in the config (e.g. a custom disk created from SQL).
    static std::optional<String> tryGetDiskConfigurationPrefix(const Poco::Util::AbstractConfiguration & config, const String & disk_name);

    virtual void create(
        ObjectStoragePtr object_storage,
        ContextPtr local_context,
        const std::optional<ColumnsDescription> & columns,
        ASTPtr partition_by,
        ASTPtr order_by,
        bool if_not_exists,
        std::shared_ptr<DataLake::ICatalog> catalog,
        const StorageID & table_id_);

    virtual SinkToStoragePtr write(
        SharedHeader /* sample_block */,
        StorageMetadataPtr /* metadata_snapshot */,
        const StorageID & /* table_id */,
        ObjectStoragePtr /* object_storage */,
        const std::optional<FormatSettings> & /* format_settings */,
        ContextPtr /* context */,
        std::shared_ptr<DataLake::ICatalog> /* catalog */)
    {
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Method write() is not implemented for configuration type {}", getTypeName());
    }

    /// See `IStorage::beginWrite`. nullptr if the sinks from `write` finish their part of the insert themselves.
    virtual StorageWriteSessionPtr beginWrite(
        SharedHeader /* sample_block */,
        StorageMetadataPtr /* metadata_snapshot */,
        const StorageID & /* table_id */,
        ObjectStoragePtr /* object_storage */,
        const std::optional<FormatSettings> & /* format_settings */,
        ContextPtr /* context */,
        std::shared_ptr<DataLake::ICatalog> /* catalog */)
    {
        return nullptr;
    }

    [[nodiscard]] virtual bool supportsDelete() const { return false; }
    [[nodiscard]] virtual bool supportsTruncate() const { return false; }
    virtual void mutate(const MutationCommands & /*commands*/,
        ContextPtr /*context*/,
        StoragePtr /*storage_ptr*/,
        const StorageID & /*storage_id*/,
        StorageMetadataPtr /*metadata_snapshot*/,
        std::shared_ptr<DataLake::ICatalog> /*catalog*/,
        const std::optional<FormatSettings> & /*format_settings*/)
    {
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Table engine {} doesn't support mutations", getTypeName());
    }
    virtual void checkMutationIsPossible(ObjectStoragePtr /*object_storage*/, ContextPtr /*context*/, const MutationCommands & /*commands*/)
    {
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Table engine {} doesn't support mutations", getTypeName());
    }

    virtual void checkAlterIsPossible(ObjectStoragePtr /*object_storage*/, ContextPtr /*context*/, const AlterCommands & commands)
    {
        for (const auto & command : commands)
        {
            if (!command.isCommentAlter())
                throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Alter of type '{}' is not supported by storage {}",
                    command.type, getEngineName());
        }
    }

    virtual void checkAlterPartitionIsPossible(ObjectStoragePtr /*object_storage*/, ContextPtr /*context*/, const PartitionCommands & /*commands*/)
    {
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Alter partition commands are not supported by storage {}", getEngineName());
    }

    virtual void alter(
        ObjectStoragePtr /*object_storage*/,
        const AlterCommands & /*params*/,
        ContextPtr /*context*/,
        const StorageID & /*storage_id*/,
        std::shared_ptr<DataLake::ICatalog> /*catalog*/) {}

    virtual Pipe alterPartition(
        ObjectStoragePtr /* object_storage */,
        const PartitionCommands & /* commands */,
        ContextPtr /* context */,
        std::shared_ptr<DataLake::ICatalog> /* catalog */,
        StorageID /* storage_id */)
    {
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Alter partition commands are not supported by storage {}", getEngineName());
    }

    [[nodiscard]] virtual DataLakeStorageSettingsPtr getDataLakeSettings() const
    {
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Method getDataLakeSettings() is not implemented for configuration type {}", getTypeName());
    }

    virtual void setDataLakeSettings(ContextPtr /*context*/, DataLakeStorageSettingsPtr /*new_settings*/)
    {
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Method setDataLakeSettings() is not implemented for configuration type {}", getTypeName());
    }

    [[nodiscard]] virtual ColumnMapperPtr getColumnMapperForObject(ObjectInfoPtr /**/) const { return nullptr; }

    [[nodiscard]] virtual ColumnMapperPtr getColumnMapperForCurrentSchema(StorageMetadataPtr /**/, ContextPtr /**/) const { return nullptr; }

    [[nodiscard]] virtual ColumnMapperPtr getCurrentSchemaColumnMapperForFilters(StorageMetadataPtr /**/, ContextPtr /**/) const { return nullptr; }


    [[nodiscard]] virtual std::shared_ptr<DataLake::ICatalog> getCatalog(ContextPtr /*context*/, const StorageID & /*table_id*/) const
    {
        return nullptr;
    }

    virtual ASTs completeEngineArgsFromCatalog(const StorageID & /*table_id*/, ContextPtr /*context*/)
    {
        return {};
    }

    [[nodiscard]] virtual std::string getMetadataLocationURI() const;

    virtual bool optimize(
        ObjectStoragePtr /*object_storage*/,
        const StorageMetadataPtr & /*metadata_snapshot*/,
        ContextPtr /*context*/,
        const std::optional<FormatSettings> & /*format_settings*/,
        std::shared_ptr<DataLake::ICatalog> /*catalog*/)
    {
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Table engine {} doesn't support optimize", getTypeName());
    }

    [[nodiscard]] virtual bool supportsPrewhere() const
    {
        return true;
    }

    /// Whether LIMIT lazy materialization can be used (see optimizeLazyMaterialization2).
    /// It requires that the physical row numbers of the main read match a later positional
    /// re-read of the same files, which for data lakes depends on how deletes and schema
    /// evolution are applied.
    [[nodiscard]] virtual bool supportsLazyMaterialization(StorageMetadataPtr /*storage_metadata_snapshot*/, ContextPtr /*context*/) const
    {
        return true;
    }

    /// See `IDataLakeMetadata::estimateRead`. Plain object storage has no metadata to estimate from.
    virtual std::optional<DataLakeReadEstimate>
    estimateRead(StorageMetadataPtr /*storage_metadata_snapshot*/, const ActionsDAG * /*filter*/, const Names & /*column_names*/, ContextPtr /*context*/) const
    {
        return std::nullopt;
    }

    /// Whether the data files that back this configuration are immutable, i.e. an existing data
    /// file is never overwritten in place (a change writes a new file). This holds for data lakes
    /// (a new snapshot references new files) but not for plain object storage, where the object at
    /// a given path can be overwritten. Lazy materialization rereads the surviving files in a
    /// second pass; with immutable files that reread is race-free even on backends that cannot pin
    /// a read to a captured object generation (see ReadFromObjectStorageStep::canUseLazyMaterialization).
    [[nodiscard]] virtual bool dataFilesAreImmutable() const
    {
        return false;
    }

    virtual void drop(ContextPtr) {}

    [[nodiscard]] virtual bool isBackgroundExecutable() const
    {
        return false;
    }

    virtual bool scheduleDataProcessingJob(BackgroundJobsAssignee & /*assignee*/, StorageObjectStorage & /*storage_object_storage*/)
    {
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Method scheduleDataProcessingJob() is not implemented for configuration type {}", getTypeName());
    }

    virtual void finishAllBackgroundJobs() {}

    [[nodiscard]] virtual Int32 getBiasBackoffSeconds() const
    {
        return 0;
    }

    String format = "auto";
    String compression_method = "auto";
    /// Set by the parsing paths when the user explicitly supplied a
    /// `compression_method` argument (positional, key-value, or a named-collection
    /// `compression_method`/`compression` key), even if the value is `auto`. Used by `initialize`
    /// to reject a real codec (anything but `auto`, `none` or an empty string) on data lake
    /// engines at CREATE time while still letting ATTACH/RESTORE of existing tables succeed.
    bool compression_method_user_provided = false;
    /// See `StorageParsedArguments::ignored_compression_argument`.
    String ignored_compression_argument;
    String structure = "auto";
    PartitionStrategyFactory::StrategyType partition_strategy_type = PartitionStrategyFactory::StrategyType::NONE;
    /// Tracks whether `partition_strategy` was explicitly provided in the engine arguments or a named collection.
    bool partition_strategy_was_set = false;
    /// Whether partition column values are contained in the actual data.
    /// And alternative is with hive partitioning, when they are contained in file path.
    bool partition_columns_in_data_file = true;
    /// Tracks whether `partition_columns_in_data_file` was explicitly provided by the user.
    /// When false, `initPartitionStrategy` recomputes the default once the effective strategy is known
    /// (which may have been chosen implicitly via `file_like_engine_default_partition_strategy`).
    bool partition_columns_in_data_file_was_set = false;
    /// Set when `initPartitionStrategy` evaluates an omitted partition strategy.
    bool partition_strategy_was_inferred = false;
    std::shared_ptr<IPartitionStrategy> partition_strategy;

    /// Set by the storage when it is being loaded from existing metadata (server startup or RESTORE), so the
    /// S3 client build can downgrade restricted server-managed credentials to anonymous instead of aborting
    /// startup (see `getClient` and the `s3_load_table_anonymously_if_credentials_restricted` server setting).
    /// Azure uses it the same way.
    bool is_loading_from_existing_metadata = false;

    /// Set by the storage when the table definition is replayed from stored metadata (see `isReplayedTableDefinition`):
    /// the inferred `format` or `structure` stored over a `NOT OVERRIDABLE` `'auto'` of the named collection is then accepted.
    bool is_replayed_definition = false;

    /// Set when the object storage is made for a table: a table engine, or `CREATE TABLE ... AS f(...)`.
    /// Unlike the one of a table function that a query calls, it is used by other sessions and is made again
    /// when the table is loaded, so what a query may choose only for itself must not be taken from the session
    /// that happens to make it (see `StorageSFTPConfiguration::createObjectStorage`).
    bool belongs_to_table = false;

    /// Set by the table function when its arguments come from a stored definition: unknown S3 key-value arguments
    /// and unknown HDFS and Local named collection overrides are then accepted, and a forbidden S3 header does not stop
    /// the load. Unlike `is_replayed_definition`, it exempts no other check.
    bool arguments_from_stored_definition = false;

    /// Whether the storage loads with its format unresolved when it cannot be detected: only a stored definition that is loaded.
    /// The other builds from a replayed definition are retried when they fail: a new definition on a secondary replica
    /// (see `isReplayedNewTableDefinition`), and a table function that `StorageTableFunctionProxy` builds on first use.
    bool may_keep_format_unresolved = false;

    /// Set by `initialize` to the named collection the arguments come from.
    String named_collection_name;
    /// The named collection, with the overrides of the engine arguments.
    std::shared_ptr<const NamedCollection> named_collection;

    /// False when the storage is instantiated from anything other than a user-issued `CREATE`
    /// (ATTACH, server startup, RESTORE, replicated-DDL replay). `initPartitionStrategy` must not
    /// apply the `file_like_engine_default_partition_strategy` default to such tables: a pre-26.6
    /// table with a `{_partition_id}` path was created under the implicit wildcard strategy, and
    /// re-deriving `hive` from the current default on ATTACH would refuse to load it and abort
    /// server startup/upgrade. Defaults to true so table functions keep strict validation.
    bool is_create_query = true;

    /// Set for server-internal tables (e.g. the system log-pipeline S3Queue tables) so their S3 client build
    /// always downgrades restricted server-managed credentials to anonymous instead of aborting, even when the
    /// operator disabled `s3_load_table_anonymously_if_credentials_restricted`. Not user-controllable: user
    /// tables never set it, so it does not weaken the operator's hard-fail choice for user queries. The internal
    /// table's bootstrap re-credentials the client afterwards.
    bool force_anonymous_load_fallback = false;

    /// Set when a base-URL setting (e.g. `s3_base`) rewrote a relative URL coming from a named
    /// collection. `initialize` materializes it back into the engine args so that the persisted
    /// DDL does not depend on the setting at attach time.
    String url_overridden_by_base_setting;

    std::optional<String> source_disk_name;

protected:
    [[nodiscard]] virtual const Paths & getPathsUnlocked() const = 0;
    /// The list itself, for the mutations that touch a single element of it.
    virtual Paths & getMutablePathsUnlocked() = 0;
    virtual void setPathsUnlocked(const Paths & paths) = 0;
    /// Called after `getMutablePathsUnlocked` has been mutated in place, so that a backend which derives
    /// something from the list (`Local` keeps its raw path in sync with the first element) can update it.
    virtual void onPathsUpdatedUnlocked() {}

    /// The mutex belongs to the object, so a copy of the configuration gets its own fresh one.
    mutable CopyableMutex paths_mutex;

    /// The keys of the objects that the inserts into this table are writing right now, see `tryReservePathForWrite`.
    /// Guarded by `paths_mutex`. The reservations belong to the writers of this very object, so a copy of the
    /// configuration starts with none of them, like it starts with a fresh mutex.
    struct ReservedPaths
    {
        std::unordered_set<String> paths;

        ReservedPaths() = default;
        /// Nothing is copied: the copy starts empty, whatever the source holds.
        ReservedPaths(const ReservedPaths &) {}
        /// Nothing is copied, so self-assignment needs no special handling.
        ReservedPaths & operator=(const ReservedPaths &) { paths.clear(); return *this; }  /// NOLINT(cert-oop54-cpp)
    };
    ReservedPaths paths_reserved_for_write;
    /// The keys of the list of the paths written by an insert split by size, see `getSplitTailPaths`.
    /// Guarded by `paths_mutex`. They name the keys of the list, so they are copied with it.
    std::unordered_set<String> paths_written_by_split;
    /// See `commitPathWrittenByInsert`. Guarded by `paths_mutex`. Unlike the reservations, the keys name
    /// the committed objects, which a copy of the configuration reads as well, so they are copied with it.
    struct CommittedPaths
    {
        using Clock = std::chrono::steady_clock;

        /// Much longer than an S3 implementation takes to report an object after the `PUT` has returned,
        /// and short enough to keep only the keys of the objects written recently.
        static constexpr auto retention = std::chrono::minutes(10);

        /// The time each key was committed at, and the keys in the order they were committed, to expire them.
        /// A key that is committed again or forgotten leaves its old entry in `order`, and it is skipped there.
        std::unordered_map<String, Clock::time_point> paths;
        std::deque<std::pair<Clock::time_point, String>> order;

        /// Every access drops the expired entries, so the keys of a large export do not stay resident
        /// once the table only checks the keys, deletes the objects, or writes again after an idle period.
        void expire(Clock::time_point now)
        {
            while (!order.empty() && now - order.front().first >= retention)
            {
                auto it = paths.find(order.front().second);
                if (it != paths.end() && it->second == order.front().first)
                    paths.erase(it);
                order.pop_front();
            }
            if (paths.empty())
            {
                /// Every remaining entry in `order` belongs to a key that was forgotten or committed again.
                order.clear();
                order.shrink_to_fit();
            }
        }

        void commit(const String & path)
        {
            const auto now = Clock::now();
            expire(now);
            paths[path] = now;
            order.emplace_back(now, path);
        }

        bool contains(const String & path)
        {
            const auto now = Clock::now();
            expire(now);
            auto it = paths.find(path);
            return it != paths.end() && now - it->second < retention;
        }

        void forget(const String & path)
        {
            paths.erase(path);
            expire(Clock::now());
        }
    };
    /// Mutable, because a lookup in a const accessor drops the expired keys as well.
    mutable CommittedPaths paths_committed_by_writes;
    void checkFormat() const;

    void initializeFromParsedArguments(const StorageParsedArguments & parsed_arguments);
    virtual void fromNamedCollection(const NamedCollection & collection, ContextPtr context) = 0;
    virtual void fromAST(ASTs & args, ContextPtr context, bool with_structure) = 0;
    virtual void fromDisk(const String & /*disk_name*/, ASTs & /*args*/, ContextPtr /*context*/, bool /*with_structure*/)
    {
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "method fromDisk is not implemented");
    }

    void assertInitialized() const;

    bool initialized = false;
    String schema_hash;

private:
    // Path used for reading, by default it is the same as `getRawPath`
    // When using `partition_strategy=hive`, a recursive reading pattern will be appended `'table_root/**.parquet'
    Path read_path;

    SourceAccessCheck source_access_check;
};

using StorageObjectStorageConfigurationPtr = std::shared_ptr<StorageObjectStorageConfiguration>;
using StorageObjectStorageConfigurationWeakPtr = std::weak_ptr<StorageObjectStorageConfiguration>;


}
