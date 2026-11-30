#include <Storages/ObjectStorage/DataLakes/DeltaLake/NativeTableChanges.h>

#if USE_PARQUET && USE_DELTA_KERNEL_RS

#include <Common/Exception.h>
#include <Common/HashTable/Hash.h>
#include <Common/ProfileEvents.h>
#include <Common/SipHash.h>
#include <Common/logger_useful.h>
#include <Core/DecimalFunctions.h>
#include <Core/Settings.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesNumber.h>
#include <IO/WriteHelpers.h>
#include <Interpreters/ActionsDAG.h>
#include <Interpreters/Context.h>
#include <Storages/ObjectStorage/DataLakes/DeltaLake/DataObjectInfo.h>
#include <Storages/ObjectStorage/DataLakes/DeltaLake/DataSkipping.h>
#include <Storages/ObjectStorage/DataLakes/DeltaLake/KernelUtils.h>
#include <Storages/ObjectStorage/DataLakes/DeltaLake/PartitionValues.h>
#include <Storages/ObjectStorage/DataLakes/DeltaLake/TableChanges.h>

#include <deque>
#include <unordered_map>
#include <unordered_set>

namespace DB::ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int INCORRECT_DATA;
    extern const int NOT_IMPLEMENTED;
}

namespace DB::Setting
{
    extern const SettingsBool delta_lake_enable_engine_predicate;
}

namespace ProfileEvents
{
    extern const Event DeltaLakeScannedFiles;
}

namespace DeltaLake
{

namespace
{

constexpr auto COMMIT_VERSION_COLUMN = "_commit_version";
constexpr auto COMMIT_TIMESTAMP_COLUMN = "_commit_timestamp";
constexpr auto CHANGE_TYPE_INSERT = "insert";
constexpr auto CHANGE_TYPE_DELETE = "delete";

constexpr Int64 MICROSECONDS_IN_MILLISECOND = 1000;

[[noreturn]] void throwChangeDataFeedUnsupported(size_t version)
{
    throw DB::Exception(
        DB::ErrorCodes::BAD_ARGUMENTS, "Change data feed is unsupported for the Delta Lake table at version {}", version);
}

bool isSameSchema(const TableSchema & lhs, const TableSchema & rhs)
{
    return lhs.table_schema == rhs.table_schema && lhs.physical_names_map == rhs.physical_names_map
        && lhs.partition_columns == rhs.partition_columns;
}

}

/// The changes are read commit by commit, when they are requested.
class NativeTableChanges::Iterator final : public DB::IObjectIterator
{
public:
    Iterator(
        std::vector<LogFile> commits_,
        std::shared_ptr<const NativeTableSnapshot> start_snapshot_,
        std::shared_ptr<const NativeTableSnapshot> end_snapshot_,
        KernelHelperPtr helper_,
        DB::ObjectStoragePtr object_storage_,
        const DB::NamesAndTypesList & schema_,
        const DB::ActionsDAG * filter_dag,
        const DB::NameToNameMap & physical_names_map,
        DB::IDataLakeMetadata::FileProgressCallback callback_,
        DB::ContextPtr context_,
        LoggerPtr log_)
        : commits(std::move(commits_))
        , end_snapshot(std::move(end_snapshot_))
        , helper(std::move(helper_))
        , object_storage(std::move(object_storage_))
        , callback(std::move(callback_))
        , context(std::move(context_))
        , log(std::move(log_))
        , header(getActionsHeader(
              ActionsToRead{.add = true, .remove = true, .cdc = true, .metadata = true, .protocol = true, .commit_info = true}))
        , files_header(getActionsHeader(ActionsToRead{.add = true, .remove = true, .cdc = true}))
        , expression_schema(schema_)
        , protocol(start_snapshot_->getProtocol())
        , metadata(start_snapshot_->getMetadata())
    {
        /// The logical schema of the change data feed, with physical names, is the result of the transform of every file.
        /// The fields of structs have physical names too, as in the columns read from the data files.
        if (!physical_names_map.empty())
        {
            for (auto & [name, type] : expression_schema)
            {
                if (TableChanges::isChangeDataFeedColumn(name))
                    continue;
                const auto logical_path = appendToLogicalPath({}, name);
                name = getPhysicalName(logical_path, physical_names_map);
                type = replaceTypeNamesToPhysicalRecursively(type, logical_path, name, physical_names_map);
            }
        }

        const auto & table_schema = end_snapshot->getTableSchema();
        for (const auto & name : end_snapshot->getPartitionColumns())
        {
            partition_columns.push_back(PartitionColumn{
                .physical_name = getPhysicalColumnName(name, physical_names_map),
                .type = DB::removeNullable(table_schema.tryGetByName(name)->type)});
        }

        if (filter_dag && context->getSettingsRef()[DB::Setting::delta_lake_enable_engine_predicate])
        {
            filter = filter_dag->clone();
            data_skipper = std::make_unique<DataSkipper>(
                *filter, table_schema, end_snapshot->getPartitionColumns(), physical_names_map, context);
            if (data_skipper->empty())
                data_skipper.reset();
        }
    }

    size_t estimatedKeysCount() override
    {
        /// The number of files is not known before the log is read, as for the data files of a snapshot.
        return std::numeric_limits<size_t>::max();
    }

    DB::ObjectInfoPtr next(size_t) override
    {
        std::lock_guard lock(mutex);
        while (objects.empty())
        {
            if (!current)
            {
                if (next_commit == commits.size())
                    return nullptr;
                startCommit(commits[next_commit]);
                ++next_commit;
            }

            /// The files of a commit are made from its actions block by block, so a commit of any size can be read.
            DB::Block block;
            if (current->reader->pull(block))
                addObjects(block);
            else
                current.reset();
        }

        auto object = std::move(objects.front());
        objects.pop_front();

        if (emit_profile_events)
            ProfileEvents::increment(ProfileEvents::DeltaLakeScannedFiles);
        if (callback)
            callback(DB::FileProgress(0, object->getFileSizeHint().value_or(0)));
        return object;
    }

private:
    struct PartitionColumn
    {
        std::string physical_name;
        /// Without `Nullable`.
        DB::DataTypePtr type;
    };

    using PartitionValues = std::vector<std::pair<std::string, std::string>>;
    using PathHash = UInt128;

    static PathHash hashPath(std::string_view path) { return sipHash128(path.data(), path.size()); }

    /// The first pass over the actions of a commit: the changes of the protocol and of the metadata, the timestamp
    /// of the commit, and the `remove` actions which are paired with the `add` actions of the same data files
    /// (such a pair replaces the deletion vector of a data file). The actions are not kept in memory:
    /// only the hashes of the paths of the changed data files are, and the files are made by the second pass.
    void startCommit(const LogFile & commit) TSA_REQUIRES(mutex)
    {
        bool has_protocol = false;
        bool has_metadata = false;
        bool has_cdc = false;
        std::optional<Int64> in_commit_timestamp;
        std::unordered_set<PathHash, UInt128Hash> added_paths;
        std::unordered_map<PathHash, std::optional<DeletionVectorDescriptor>, UInt128Hash> removed_deletion_vectors;

        {
            ActionsReader reader(commit, header, object_storage, context, log);
            DB::Block block;
            while (reader.pull(block))
            {
                const AddColumns add(block);
                const RemoveColumns remove(block);
                const CDCColumns cdc(block);
                const ProtocolColumns protocol_columns(block);
                const MetadataColumns metadata_columns(block);
                const CommitInfoColumns commit_info(block);

                for (size_t row = 0; row < block.rows(); ++row)
                {
                    has_protocol |= tryGetProtocol(protocol_columns, row, protocol);
                    has_metadata |= tryGetMetadata(metadata_columns, row, metadata);
                    if (!in_commit_timestamp && commit_info.in_commit_timestamp.has(row))
                        in_commit_timestamp = commit_info.in_commit_timestamp.get(row);

                    if (cdc.has(row))
                        has_cdc = true;
                    else if (add.has(row) && isDataChange(add.data_change, row))
                        added_paths.insert(hashPath(add.path.get(row)));
                    else if (remove.has(row) && isDataChange(remove.data_change, row))
                        removed_deletion_vectors.emplace(hashPath(remove.path.get(row)), remove.deletion_vector.get(row));
                }
            }
        }

        if (has_protocol)
        {
            protocol.validate();
            try
            {
                protocol.checkSupportedForRead();
            }
            catch (const DB::Exception &)
            {
                throwChangeDataFeedUnsupported(commit.version);
            }
        }
        if (has_metadata)
        {
            if (!isSameSchema(parseTableSchema(protocol, metadata), end_snapshot->getSchema()))
                throw DB::Exception(
                    DB::ErrorCodes::BAD_ARGUMENTS,
                    "Change data feed encountered a schema at version {} which differs from the schema at version {}",
                    commit.version, end_snapshot->getVersion());
        }
        if ((has_protocol || has_metadata) && !isChangeDataFeedEnabled(protocol, metadata))
            throwChangeDataFeedUnsupported(commit.version);

        Int64 commit_timestamp_ms = 0;
        if (isInCommitTimestampEnabled(protocol, metadata))
        {
            if (!in_commit_timestamp)
                throw DB::Exception(
                    DB::ErrorCodes::INCORRECT_DATA,
                    "In-commit timestamps are enabled, but the commit of version {} has no timestamp", commit.version);
            commit_timestamp_ms = *in_commit_timestamp;
        }
        else if (const auto last_modified = commit.getLastModifiedMilliseconds())
        {
            commit_timestamp_ms = *last_modified;
        }
        else
        {
            throw DB::Exception(
                DB::ErrorCodes::NOT_IMPLEMENTED,
                "Cannot read the change data feed: the storage does not report the modification time of the commit of version {}",
                commit.version);
        }

        /// The `cdc` files have all of the changes of a commit. Without them, only the removed files which are
        /// added again in the commit are needed for the second pass.
        if (has_cdc)
            removed_deletion_vectors.clear();
        else
            std::erase_if(removed_deletion_vectors, [&](const auto & removed) { return !added_paths.contains(removed.first); });

        current.emplace();
        current->info = CommitInfo{.version = commit.version, .timestamp_microseconds = commit_timestamp_ms * MICROSECONDS_IN_MILLISECOND};
        current->has_cdc = has_cdc;
        current->removed_deletion_vectors = std::move(removed_deletion_vectors);
        current->reader = std::make_unique<ActionsReader>(commit, files_header, object_storage, context, log);
    }

    /// The second pass: the files with the changes from a block of the actions of the current commit, in the order of the actions.
    void addObjects(const DB::Block & block) TSA_REQUIRES(mutex)
    {
        const auto & info = current->info;
        const auto & removed_deletion_vectors = current->removed_deletion_vectors;

        const AddColumns add(block);
        const RemoveColumns remove(block);
        const CDCColumns cdc(block);

        for (size_t row = 0; row < block.rows(); ++row)
        {
            if (current->has_cdc)
            {
                if (cdc.has(row))
                    addObject(
                        info, cdc.path.get(row), cdc.size.has(row) ? cdc.size.get(row) : -1, cdc.partition_values.get(row),
                        /* change_type */ {}, /* rows */ nullptr, /* rows_are_selection */ false);
            }
            else if (add.has(row) && isDataChange(add.data_change, row))
            {
                /// The added files are skipped by their statistics, but not by their partition values:
                /// the removed files and the files with changes have no statistics, so they are never skipped.
                if (data_skipper && add.stats.has(row) && data_skipper->canSkip(add.stats.get(row), /* partition_values */ nullptr))
                    continue;

                const auto path = add.path.get(row);
                const Int64 size = add.size.has(row) ? add.size.get(row) : -1;
                const auto partition_values = add.partition_values.get(row);
                const auto deletion_vector = add.deletion_vector.get(row);

                const auto removed = removed_deletion_vectors.find(hashPath(path));
                if (removed == removed_deletion_vectors.end())
                {
                    addObject(
                        info, path, size, partition_values, CHANGE_TYPE_INSERT,
                        toRowsBitmap(readRows(deletion_vector)), /* rows_are_selection */ false);
                    continue;
                }

                /// The deletion vector of the data file is replaced.
                const auto old_deleted_rows = readRows(removed->second);
                const auto new_deleted_rows = readRows(deletion_vector);
                if (auto deleted_rows = toRowsBitmap(new_deleted_rows - old_deleted_rows))
                    addObject(info, path, size, partition_values, CHANGE_TYPE_DELETE, deleted_rows, /* rows_are_selection */ true);
                if (auto restored_rows = toRowsBitmap(old_deleted_rows - new_deleted_rows))
                    addObject(info, path, size, partition_values, CHANGE_TYPE_INSERT, restored_rows, /* rows_are_selection */ true);
            }
            else if (remove.has(row) && isDataChange(remove.data_change, row))
            {
                const auto path = remove.path.get(row);
                if (removed_deletion_vectors.contains(hashPath(path)))
                    continue;

                addObject(
                    info, path, remove.size.has(row) ? remove.size.get(row) : -1, remove.partition_values.get(row), CHANGE_TYPE_DELETE,
                    toRowsBitmap(readRows(remove.deletion_vector.get(row))), /* rows_are_selection */ false);
            }
        }
    }

    struct CommitInfo
    {
        UInt64 version = 0;
        Int64 timestamp_microseconds = 0;
    };

    /// The commit whose files are being made.
    struct CurrentCommit
    {
        CommitInfo info;
        /// The `cdc` files have all of the changes of the commit, so the other actions are not used.
        bool has_cdc = false;
        /// The deletion vectors of the removed data files which the commit adds again, by the hashes of their paths.
        std::unordered_map<PathHash, std::optional<DeletionVectorDescriptor>, UInt128Hash> removed_deletion_vectors;
        /// Reads the actions for the second pass.
        std::unique_ptr<ActionsReader> reader;
    };

    /// An action without `dataChange` only rearranges the data, e.g. when the data files are compacted.
    static bool isDataChange(const OptionalIntColumn & data_change, size_t row)
    {
        return !data_change.has(row) || data_change.get(row) != 0;
    }

    [[nodiscard]] DeletedRows readRows(const std::optional<DeletionVectorDescriptor> & deletion_vector) const
    {
        if (!deletion_vector)
            return {};
        return readDeletionVector(*deletion_vector, *helper, object_storage, context, log);
    }

    /// `change_type` is empty for a `cdc` file, which has the change types of its rows in the `_change_type` column.
    /// `rows` are the rows to read if `rows_are_selection`, and the rows to skip otherwise.
    void addObject(
        const CommitInfo & commit,
        std::string_view path,
        Int64 size,
        const PartitionValues & partition_values,
        std::string_view change_type,
        DB::DataLakeObjectMetadata::ExcludedRowsPtr rows,
        bool rows_are_selection) TSA_REQUIRES(mutex)
    {
        /// The path can be an absolute URI, e.g. in a shallow clone, which references the files of its source table.
        auto object = std::make_shared<DataObjectInfo>(helper->resolveDataFilePath(std::string(path), context), size);
        auto & object_metadata = object->data_lake_metadata.emplace();

        ConstantColumns constants;
        for (const auto & column : partition_columns)
        {
            DB::Field value;
            for (const auto & [name, serialized_value] : partition_values)
            {
                if (name == column.physical_name)
                {
                    if (!serialized_value.empty())
                        value = parsePartitionValue(serialized_value, column.type);
                    break;
                }
            }
            constants.emplace(column.physical_name, std::move(value));
        }
        constants.emplace(COMMIT_VERSION_COLUMN, DB::Field(static_cast<Int64>(commit.version)));
        constants.emplace(
            COMMIT_TIMESTAMP_COLUMN, DB::Field(DB::DecimalField<DB::DateTime64>(DB::DateTime64(commit.timestamp_microseconds), 6)));

        const bool is_cdc = change_type.empty();
        if (is_cdc)
            object_metadata.additional_file_columns = std::make_shared<const DB::NamesAndTypesList>(
                DB::NamesAndTypesList{{TableChanges::CHANGE_TYPE_COLUMN, std::make_shared<DB::DataTypeString>()}});
        else
            constants.emplace(TableChanges::CHANGE_TYPE_COLUMN, DB::Field(String(change_type)));

        object_metadata.schema_transform = makeFileTransform(expression_schema, constants);

        if (rows && rows_are_selection)
            object_metadata.selected_rows = std::move(rows);
        else if (rows)
            object_metadata.excluded_rows = std::move(rows);

        LOG_TEST(
            log, "Change data feed file: {}, size: {}, version: {}, change type: {}",
            object->getPath(), size, commit.version, is_cdc ? "from the file" : change_type);

        objects.push_back(std::move(object));
    }

    const std::vector<LogFile> commits;
    const std::shared_ptr<const NativeTableSnapshot> end_snapshot;
    const KernelHelperPtr helper;
    const DB::ObjectStoragePtr object_storage;
    const DB::IDataLakeMetadata::FileProgressCallback callback;
    const DB::ContextPtr context;
    const LoggerPtr log;
    /// The actions for the first and for the second passes over a commit.
    const DB::Block header;
    const DB::Block files_header;

    /// The result of the transform of a file: the columns of the change data feed, with physical names.
    DB::NamesAndTypesList expression_schema;
    std::vector<PartitionColumn> partition_columns;
    std::optional<DB::ActionsDAG> filter;
    std::unique_ptr<DataSkipper> data_skipper;

    std::mutex mutex;
    /// The protocol and the metadata of the table after the commits which have been processed.
    Protocol protocol TSA_GUARDED_BY(mutex);
    Metadata metadata TSA_GUARDED_BY(mutex);
    size_t next_commit TSA_GUARDED_BY(mutex) = 0;
    std::optional<CurrentCommit> current TSA_GUARDED_BY(mutex);
    std::deque<DB::ObjectInfoPtr> objects TSA_GUARDED_BY(mutex);
};

NativeTableChanges::NativeTableChanges(
    std::shared_ptr<const NativeTableSnapshot> start_snapshot_,
    std::shared_ptr<const NativeTableSnapshot> end_snapshot_,
    KernelHelperPtr helper_,
    DB::ObjectStoragePtr object_storage_,
    LoggerPtr log_)
    : start_snapshot(std::move(start_snapshot_))
    , end_snapshot(std::move(end_snapshot_))
    , helper(std::move(helper_))
    , object_storage(std::move(object_storage_))
    , log(std::move(log_))
{
    if (start_snapshot->getVersion() > end_snapshot->getVersion())
        throw DB::Exception(
            DB::ErrorCodes::BAD_ARGUMENTS,
            "The start version {} of the change data feed cannot be greater than the end version {}",
            start_snapshot->getVersion(), end_snapshot->getVersion());

    for (const auto & snapshot : {start_snapshot, end_snapshot})
    {
        snapshot->getProtocol().checkSupportedForRead();
        if (!isChangeDataFeedEnabled(snapshot->getProtocol(), snapshot->getMetadata()))
            throwChangeDataFeedUnsupported(snapshot->getVersion());
    }

    if (!isSameSchema(start_snapshot->getSchema(), end_snapshot->getSchema()))
        throw DB::Exception(
            DB::ErrorCodes::BAD_ARGUMENTS,
            "Cannot read the change data feed: the schemas of the Delta Lake table at the start version {} "
            "and at the end version {} are different",
            start_snapshot->getVersion(), end_snapshot->getVersion());

    schema = end_snapshot->getTableSchema();
    schema.emplace_back(TableChanges::CHANGE_TYPE_COLUMN, std::make_shared<DB::DataTypeString>());
    schema.emplace_back(COMMIT_VERSION_COLUMN, std::make_shared<DB::DataTypeInt64>());
    schema.emplace_back(COMMIT_TIMESTAMP_COLUMN, std::make_shared<DB::DataTypeDateTime64>(6));

    LOG_TRACE(log, "Change data feed schema: {}", schema.toString());
}

DB::ObjectIterator NativeTableChanges::iterate(
    const DB::ActionsDAG * filter_dag,
    const DB::NameToNameMap & physical_names_map,
    DB::IDataLakeMetadata::FileProgressCallback callback,
    DB::ContextPtr context) const
{
    auto commits = listCommits(*object_storage, helper->getDataPath(), start_snapshot->getVersion(), end_snapshot->getVersion());

    LOG_TRACE(
        log, "Reading the change data feed of versions [{}, {}] from {} commit(s)",
        start_snapshot->getVersion(), end_snapshot->getVersion(), commits.size());

    return std::make_shared<Iterator>(
        std::move(commits), start_snapshot, end_snapshot, helper, object_storage, schema, filter_dag, physical_names_map,
        std::move(callback), context, log);
}

}

#endif
