#include <Storages/ObjectStorage/DataLakes/DeltaLake/NativeTableSnapshot.h>

#if USE_PARQUET && USE_DELTA_KERNEL_RS

#include <Common/escapeForFileName.h>
#include <Common/Exception.h>
#include <Common/ProfileEvents.h>
#include <Common/SipHash.h>
#include <Common/logger_useful.h>
#include <Core/Settings.h>
#include <DataTypes/DataTypeNullable.h>
#include <IO/WriteHelpers.h>
#include <Interpreters/ActionsDAG.h>
#include <Interpreters/Context.h>
#include <Storages/ObjectStorage/DataLakes/Common/Common.h>
#include <Storages/ObjectStorage/DataLakes/DeltaLake/KernelUtils.h>
#include <Storages/ObjectStorage/DataLakes/DeltaLake/PartitionPruner.h>
#include <Storages/ObjectStorage/DataLakes/DeltaLake/PartitionValues.h>

#include <fmt/ranges.h>

namespace DB::ErrorCodes
{
    extern const int INCORRECT_DATA;
    extern const int NOT_IMPLEMENTED;
}

namespace DB::Setting
{
    extern const SettingsBool delta_lake_enable_engine_predicate;
}

namespace ProfileEvents
{
    extern const Event DeltaLakePartitionPrunedFiles;
    extern const Event DeltaLakeSnapshotInitializations;
    extern const Event DeltaLakeScannedFiles;
}

namespace DeltaLake
{

namespace
{

constexpr auto SIDECARS_DIRECTORY = "_sidecars/";

/// The hash of the identifier of a data file in the log: of its path and of the identifier of its deletion vector.
UInt128 hashDataFile(std::string_view path, const std::optional<DeletionVectorDescriptor> & deletion_vector)
{
    SipHash hash;
    hash.update(path.size());
    hash.update(path.data(), path.size());
    if (deletion_vector)
    {
        const auto id = deletion_vector->getUniqueId();
        hash.update(id.data(), id.size());
    }
    return hash.get128();
}

}

bool tryGetProtocol(const ProtocolColumns & columns, size_t row, Protocol & protocol)
{
    if (!columns.has(row))
        return false;

    protocol.min_reader_version = columns.min_reader_version.get(row);
    protocol.min_writer_version = columns.min_writer_version.get(row);
    protocol.reader_features = columns.reader_features.get(row);
    protocol.writer_features = columns.writer_features.get(row);
    protocol.has_reader_features = columns.reader_features.has(row);
    protocol.has_writer_features = columns.writer_features.has(row);
    return true;
}

bool tryGetMetadata(const MetadataColumns & columns, size_t row, Metadata & metadata)
{
    if (!columns.has(row))
        return false;

    metadata.id = columns.id.get(row);
    metadata.schema_string = columns.schema_string.get(row);
    metadata.partition_columns = columns.partition_columns.get(row);
    metadata.configuration.clear();
    for (auto & [key, value] : columns.configuration.get(row))
        metadata.configuration.emplace(std::move(key), std::move(value));
    return true;
}

void readProtocolAndMetadata(
    const LogSegment & segment,
    const DB::ObjectStoragePtr & object_storage,
    const DB::ContextPtr & context,
    const LoggerPtr & log,
    Protocol & protocol,
    Metadata & metadata)
{
    const ActionsHeader header(ActionsToRead{.metadata = true, .protocol = true});
    bool has_protocol = false;
    bool has_metadata = false;

    auto read_file = [&](const LogFile & file)
    {
        ActionsReader reader(file, header, object_storage, context, log);
        DB::Block block;
        while (!(has_protocol && has_metadata) && reader.pull(block))
        {
            const ProtocolColumns protocol_columns(block, reader);
            const MetadataColumns metadata_columns(block);
            for (size_t row = 0; row < block.rows() && !(has_protocol && has_metadata); ++row)
            {
                if (!has_protocol && tryGetProtocol(protocol_columns, row, protocol))
                    has_protocol = true;
                if (!has_metadata && tryGetMetadata(metadata_columns, row, metadata))
                    has_metadata = true;
            }
        }
    };

    /// The newest actions are in the newest commits. A checkpoint has the actions of all of the commits before it.
    /// The main files of a V2 checkpoint have them too: its sidecars have only the data files.
    for (auto it = segment.commits.rbegin(); it != segment.commits.rend() && !(has_protocol && has_metadata); ++it)
        read_file(*it);
    for (auto it = segment.checkpoint_parts.begin(); it != segment.checkpoint_parts.end() && !(has_protocol && has_metadata); ++it)
        read_file(*it);

    if (!has_protocol || !has_metadata)
        throw DB::Exception(
            DB::ErrorCodes::INCORRECT_DATA,
            "The transaction log of the Delta Lake table in `{}` has no {} for the version {}",
            segment.log_path,
            has_protocol ? "table metadata" : has_metadata ? "protocol" : "table metadata and protocol",
            segment.version);
}

DataFilesReader::DataFilesReader(
    std::shared_ptr<const LogSegment> segment_,
    DB::ObjectStoragePtr object_storage_,
    DB::ContextPtr context_,
    const DataSkipper * data_skipper_,
    LoggerPtr log_)
    : segment(std::move(segment_))
    , object_storage(std::move(object_storage_))
    , context(std::move(context_))
    , data_skipper(data_skipper_)
    , log(std::move(log_))
    , commit_header(ActionsToRead{.add = true, .remove = true})
    /// The `remove` actions of a checkpoint are the tombstones for the cleanup of the data files.
    , checkpoint_header(ActionsToRead{.add = true, .sidecar = true})
    , sidecar_header(ActionsToRead{.add = true})
{
}

bool DataFilesReader::openNextFile()
{
    while (true)
    {
        switch (stage)
        {
            case Stage::Commits:
            {
                if (opened_commits == segment->commits.size())
                {
                    stage = Stage::Checkpoint;
                    break;
                }
                const auto & file = segment->commits[segment->commits.size() - 1 - opened_commits];
                ++opened_commits;
                reader = std::make_unique<ActionsReader>(file, commit_header, object_storage, context, log);
                reader_is_commit = true;
                return true;
            }
            case Stage::Checkpoint:
            {
                if (opened_checkpoint_parts == segment->checkpoint_parts.size())
                {
                    stage = Stage::Sidecars;
                    break;
                }
                const auto & file = segment->checkpoint_parts[opened_checkpoint_parts];
                ++opened_checkpoint_parts;
                reader = std::make_unique<ActionsReader>(file, checkpoint_header, object_storage, context, log);
                reader_is_commit = false;
                return true;
            }
            case Stage::Sidecars:
            {
                if (opened_sidecars == sidecars.size())
                {
                    stage = Stage::Finished;
                    break;
                }
                const auto & file = sidecars[opened_sidecars];
                ++opened_sidecars;
                reader = std::make_unique<ActionsReader>(file, sidecar_header, object_storage, context, log);
                reader_is_commit = false;
                return true;
            }
            case Stage::Finished:
                return false;
        }
    }
}

bool DataFilesReader::readNext(std::vector<DataFile> & files)
{
    while (true)
    {
        if (!reader && !openNextFile())
            return false;

        DB::Block block;
        if (reader->pull(block))
        {
            processBlock(block, files);
            return true;
        }
        reader.reset();
    }
}

void DataFilesReader::processBlock(const DB::Block & block, std::vector<DataFile> & files)
{
    const AddColumns add(block);
    std::optional<RemoveColumns> remove;
    if (reader_is_commit)
        remove.emplace(block);
    std::optional<SidecarColumns> sidecar;
    if (!reader_is_commit && block.has("sidecar"))
        sidecar.emplace(block);

    for (size_t row = 0; row < block.rows(); ++row)
    {
        if (add.has(row))
        {
            auto deletion_vector = add.deletion_vector.get(row);
            const auto key = hashDataFile(add.path.get(row), deletion_vector);
            if (reader_is_commit)
            {
                if (!seen_in_commits.insert(key).second)
                    continue;
            }
            else if (seen_in_commits.contains(key))
                continue;

            const bool has_stats = add.stats.has(row);
            auto partition_values = add.partition_values.get(row);
            if (data_skipper && data_skipper->canSkip(has_stats ? add.stats.get(row) : std::string_view{}, &partition_values))
                continue;

            auto & file = files.emplace_back();
            file.path = add.path.get(row);
            file.size = add.size.get(row);
            file.partition_values = std::move(partition_values);
            if (has_stats)
                file.num_records = tryGetNumRecords(add.stats.get(row));
            file.deletion_vector = std::move(deletion_vector);
        }
        else if (remove && remove->has(row))
        {
            seen_in_commits.insert(hashDataFile(remove->path.get(row), remove->deletion_vector.get(row)));
        }
        else if (sidecar && sidecar->has(row))
        {
            /// The path of a sidecar is URI-encoded
            /// (https://github.com/delta-io/delta/blob/master/PROTOCOL.md#sidecar-file-information).
            const std::string path = DB::unescapeForFileName(std::string(sidecar->path.get(row)));
            if (path.contains("://"))
                throw DB::Exception(
                    DB::ErrorCodes::NOT_IMPLEMENTED,
                    "The checkpoint of the Delta Lake table in `{}` refers to the sidecar file `{}` outside of the table",
                    segment->log_path, path);

            LogFile file;
            file.type = LogFile::Type::UUIDCheckpoint;
            file.version = segment->checkpoint_version.value_or(0);
            /// The path of a sidecar is the name of a file in the directory of the sidecars. It is read from the log,
            /// so it is not trusted: a path with `..` must not lead to a file outside of this directory.
            file.path = DB::resolvePathInsideTable(segment->log_path + SIDECARS_DIRECTORY, path);
            sidecars.push_back(std::move(file));
        }
    }
}

/// The data files are read from the log when they are requested, so a query with `LIMIT` does not read all of the log.
class NativeTableSnapshot::Iterator final : public DB::IObjectIterator
{
public:
    Iterator(
        std::shared_ptr<const NativeTableSnapshot> snapshot_,
        const DB::ActionsDAG * filter_dag,
        DB::IDataLakeMetadata::FileProgressCallback callback_,
        DB::ContextPtr context_,
        bool enable_data_skipping)
        : snapshot(std::move(snapshot_))
        , callback(std::move(callback_))
        , context(std::move(context_))
        , log(snapshot->log)
        , expression_schema(snapshot->schema.table_schema)
    {
        const auto & physical_names_map = snapshot->schema.physical_names_map;

        /// The fields of structs have physical names too, as in the columns read from the data files: a requested
        /// subcolumn (e.g. `c-t.c-t-x` for `t.x`) is found by its physical name in the type of the transform output.
        if (!physical_names_map.empty())
        {
            for (auto & [name, type] : expression_schema)
            {
                const auto logical_path = appendToLogicalPath({}, name);
                name = getPhysicalName(logical_path, physical_names_map);
                type = replaceTypeNamesToPhysicalRecursively(type, logical_path, name, physical_names_map);
            }
        }

        for (const auto & name : snapshot->schema.partition_columns)
        {
            partition_columns.push_back(PartitionColumn{
                .physical_name = getPhysicalColumnName(name, physical_names_map),
                .type = DB::removeNullable(snapshot->schema.table_schema.tryGetByName(name)->type)});
        }

        if (filter_dag)
        {
            filter = filter_dag->clone();
            pruner.emplace(
                *filter, snapshot->schema.table_schema, snapshot->schema.partition_columns, physical_names_map,
                DB::Context::getGlobalContextInstance());

            if (enable_data_skipping)
            {
                data_skipper = std::make_unique<DataSkipper>(
                    *filter, snapshot->schema.table_schema, snapshot->schema.partition_columns, physical_names_map, context);
                if (data_skipper->empty())
                    data_skipper.reset();
            }
        }

        reader.emplace(snapshot->segment, snapshot->object_storage, context, data_skipper.get(), log);
    }

    size_t estimatedKeysCount() override
    {
        /// The number of the data files is not known before the log is read.
        return std::numeric_limits<size_t>::max();
    }

    std::optional<UInt64> getSnapshotVersion() const override { return snapshot->segment->version; }

    DB::ObjectInfoPtr next(size_t) override
    {
        while (true)
        {
            DataFile file;
            {
                std::lock_guard lock(mutex);
                while (next_file == files.size())
                {
                    if (finished)
                        return nullptr;

                    files.clear();
                    next_file = 0;
                    if (!reader->readNext(files))
                    {
                        finished = true;
                        onFinished();
                        return nullptr;
                    }
                }
                file = std::move(files[next_file]);
                ++next_file;

                total_bytes += file.size;
                if (file.num_records && !file.deletion_vector && total_rows)
                    *total_rows += *file.num_records;
                else
                    total_rows.reset();
            }

            if (auto object = makeObject(file))
                return object;
        }
    }

private:
    struct PartitionColumn
    {
        std::string physical_name;
        /// Without `Nullable`.
        DB::DataTypePtr type;
    };

    /// Returns null if the data file is pruned by the values of its partition columns.
    DB::ObjectInfoPtr makeObject(const DataFile & file) const
    {
        ProfileEvents::increment(ProfileEvents::DeltaLakeScannedFiles);

        auto path = snapshot->helper->resolveDataFilePath(file.path, context);
        DB::ObjectInfoPtr object = file.size > 0
            ? std::make_shared<DB::ObjectInfoWithFileSizeHint>(DB::RelativePathWithMetadata(std::move(path)), static_cast<size_t>(file.size))
            : std::make_shared<DB::ObjectInfo>(DB::RelativePathWithMetadata(std::move(path)));

        auto & object_metadata = object->data_lake_metadata.emplace();
        if (file.num_records)
            object_metadata.num_rows = *file.num_records;

        if (!partition_columns.empty())
        {
            ConstantColumns constants;
            for (const auto & column : partition_columns)
            {
                /// A partition without a value or with NULL is the partition of NULL, and so is an empty string
                /// for a column which is not a string (see `parsePartitionValue`).
                DB::Field value;
                for (const auto & [name, serialized_value] : file.partition_values)
                {
                    if (name == column.physical_name)
                    {
                        value = parsePartitionValue(serialized_value, column.type);
                        break;
                    }
                }
                constants.emplace(column.physical_name, std::move(value));
            }
            object_metadata.schema_transform = makeFileTransform(expression_schema, constants);
        }

        if (pruner && pruner->canBePruned(*object))
        {
            ProfileEvents::increment(ProfileEvents::DeltaLakePartitionPrunedFiles);
            LOG_TEST(log, "Skipping file {} according to partition pruning", object->getPath());
            return nullptr;
        }

        if (file.deletion_vector)
        {
            const auto deleted_rows
                = readDeletionVector(*file.deletion_vector, *snapshot->helper, snapshot->object_storage, context, log);
            object_metadata.excluded_rows = toRowsBitmap(deleted_rows);
        }

        LOG_TEST(
            log, "Data file: {}, size: {}, number of records: {}, has deletion vector: {}",
            object->getPath(), file.size, file.num_records ? DB::toString(*file.num_records) : "unknown", file.deletion_vector.has_value());

        if (callback)
            callback(DB::FileProgress(0, object->getFileSizeHint().value_or(0)));
        return object;
    }

    /// All of the data files have been read. Without a filter they are all of the data files of the snapshot.
    void onFinished() const TSA_REQUIRES(mutex)
    {
        LOG_TRACE(
            log, "All data files at version {} were listed (total rows: {}, total bytes: {})",
            snapshot->segment->version, total_rows ? DB::toString(*total_rows) : "unknown", total_bytes);

        if (data_skipper)
            return;

        snapshot->trySetSnapshotStats(SnapshotStats{.total_bytes = total_bytes, .total_rows = total_rows});
    }

    const std::shared_ptr<const NativeTableSnapshot> snapshot;
    const DB::IDataLakeMetadata::FileProgressCallback callback;
    const DB::ContextPtr context;
    const LoggerPtr log;

    /// The result of the transform of a data file: the columns of the table, with physical names.
    DB::NamesAndTypesList expression_schema;
    std::vector<PartitionColumn> partition_columns;

    std::optional<DB::ActionsDAG> filter;
    std::optional<PartitionPruner> pruner;
    std::unique_ptr<DataSkipper> data_skipper;

    std::mutex mutex;
    std::optional<DataFilesReader> reader TSA_GUARDED_BY(mutex);
    std::vector<DataFile> files TSA_GUARDED_BY(mutex);
    size_t next_file TSA_GUARDED_BY(mutex) = 0;
    bool finished TSA_GUARDED_BY(mutex) = false;
    size_t total_bytes TSA_GUARDED_BY(mutex) = 0;
    std::optional<size_t> total_rows TSA_GUARDED_BY(mutex) = 0;
};

NativeTableSnapshot::NativeTableSnapshot(
    std::optional<size_t> version_,
    KernelHelperPtr helper_,
    DB::ObjectStoragePtr object_storage_,
    DB::ContextPtr context,
    LoggerPtr log_)
    : NativeTableSnapshot(
        LogSegment::build(*object_storage_, helper_->getDataPath(), version_, log_), helper_, object_storage_, context, log_)
{
}

NativeTableSnapshot::NativeTableSnapshot(
    LogSegment segment_,
    KernelHelperPtr helper_,
    DB::ObjectStoragePtr object_storage_,
    DB::ContextPtr context,
    LoggerPtr log_)
    : helper(std::move(helper_))
    , object_storage(std::move(object_storage_))
    , log(std::move(log_))
    , segment(std::make_shared<const LogSegment>(std::move(segment_)))
{
    ProfileEvents::increment(ProfileEvents::DeltaLakeSnapshotInitializations);

    readProtocolAndMetadata(*segment, object_storage, context, log, protocol, metadata);
    protocol.validate();
    if (protocol.hasReaderFeature("catalogManaged") || protocol.hasReaderFeature("catalogOwned-preview"))
        throw DB::Exception(
            DB::ErrorCodes::NOT_IMPLEMENTED,
            "The Delta Lake table in `{}` is managed by a catalog: its latest commits are known only to the catalog, "
            "so it can be read only through a data lake catalog that manages it: "
            "use a `DataLakeCatalog` database with `catalog_type = 'unity'`",
            segment->log_path);
    schema = parseTableSchema(protocol, metadata);

    LOG_TRACE(
        log, "Initialized snapshot. Snapshot version: {}, table logical schema: {}, read schema: {}, "
        "partition columns: {}, physical names map size: {}",
        segment->version,
        fmt::join(schema.table_schema.getNames(), ", "),
        fmt::join(schema.read_schema.getNames(), ", "),
        fmt::join(schema.partition_columns, ", "),
        schema.physical_names_map.size());
}

NativeTableSnapshot::SnapshotStats NativeTableSnapshot::getSnapshotStats(const DB::ContextPtr & context) const
{
    std::lock_guard lock(mutex);
    if (snapshot_stats)
        return *snapshot_stats;

    protocol.checkSupportedForRead();

    SnapshotStats stats;
    stats.total_rows = 0;

    DataFilesReader reader(segment, object_storage, context, /* data_skipper */ nullptr, log);
    std::vector<DataFile> files;
    while (reader.readNext(files))
    {
        for (const auto & file : files)
        {
            stats.total_bytes += file.size;
            /// The number of the records of a data file counts the rows which its deletion vector removes.
            if (file.num_records && !file.deletion_vector && stats.total_rows)
                *stats.total_rows += *file.num_records;
            else
                stats.total_rows.reset();
        }
        files.clear();
    }

    LOG_TEST(
        log, "Snapshot at version {}: total rows: {}, total bytes: {}",
        segment->version, stats.total_rows ? DB::toString(*stats.total_rows) : "unknown", stats.total_bytes);

    snapshot_stats = stats;
    return stats;
}

void NativeTableSnapshot::trySetSnapshotStats(const SnapshotStats & stats) const
{
    std::unique_lock lock(mutex, std::try_to_lock);
    if (lock.owns_lock() && !snapshot_stats)
        snapshot_stats = stats;
}

std::optional<size_t> NativeTableSnapshot::getTotalRows(DB::ContextPtr context) const
{
    return getSnapshotStats(context).total_rows;
}

std::optional<size_t> NativeTableSnapshot::getTotalBytes(DB::ContextPtr context) const
{
    return getSnapshotStats(context).total_bytes;
}

DB::ObjectIterator NativeTableSnapshot::iterate(
    const DB::ActionsDAG * filter_dag,
    DB::IDataLakeMetadata::FileProgressCallback callback,
    size_t /* list_batch_size */,
    DB::ContextPtr context)
{
    protocol.checkSupportedForRead();
    return std::make_shared<Iterator>(
        shared_from_this(), filter_dag, std::move(callback), context,
        context->getSettingsRef()[DB::Setting::delta_lake_enable_engine_predicate]);
}

}

#endif
