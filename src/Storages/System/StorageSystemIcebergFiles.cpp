#include <Storages/System/StorageSystemIcebergFiles.h>
#include <Storages/System/SystemTableSourceRegistry.h>

#include <Access/ContextAccess.h>
#include <Columns/ColumnArray.h>
#include <Columns/ColumnMap.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnsNumber.h>
#include <Core/Settings.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeEnum.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesNumber.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Processors/ISource.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <Processors/QueryPlan/SourceStepWithFilter.h>
#include <QueryPipeline/QueryPipelineBuilder.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/IcebergMetadata.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/ManifestFile.h>
#include <Storages/ObjectStorage/StorageObjectStorage.h>
#include <Storages/StorageProxy.h>
#include <Storages/VirtualColumnUtils.h>
#include <Databases/IDatabase.h>


namespace DB
{
namespace Setting
{
    extern const SettingsSeconds lock_acquire_timeout;
    extern const SettingsBool use_iceberg_metadata_files_cache;
}
namespace
{

class SystemIcebergFilesSource : public ISource
{
public:
    SystemIcebergFilesSource(
        SharedHeader header_,
        ContextPtr context_,
        size_t max_block_size_,
        ExpressionActionsPtr database_filter_,
        ExpressionActionsPtr virtual_columns_filter_)
        : ISource(std::move(header_))
        , max_block_size(max_block_size_)
        , virtual_columns_filter(std::move(virtual_columns_filter_))
        , log(getLogger("SystemIcebergFiles"))
    {
        context_copy = Context::createCopy(context_);
        Settings settings_copy = context_copy->getSettingsCopy();
        // Do not use the cache for now. It has previously caused correctness issues in system.iceberg_history (https://github.com/ClickHouse/ClickHouse/pull/89003).
        settings_copy[Setting::use_iceberg_metadata_files_cache] = false;
        context_copy->setSettings(settings_copy);

        access = context_copy->getAccess();
        check_access_for_tables = !access->isGranted(AccessType::SHOW_TABLES);

        auto all_databases = DatabaseCatalog::instance().getDatabases(GetDatabasesOptions{.with_datalake_catalogs = true, .with_remote_databases = true});

        /// Names the user may not SHOW never reach the query's condition. The temporary database holds the
        /// temporary tables of all sessions, and no Iceberg table can be temporary.
        const bool need_to_check_access_for_databases = !access->isGranted(AccessType::SHOW_DATABASES);
        std::erase_if(all_databases, [&](const auto & database)
        {
            return database.first == DatabaseCatalog::TEMPORARY_DATABASE
                || (need_to_check_access_for_databases && !access->isGranted(AccessType::SHOW_DATABASES, database.first));
        });

        if (database_filter_)
        {
            MutableColumnPtr db_col = ColumnString::create();
            for (const auto & [db_name, _] : all_databases)
                db_col->insert(db_name);
            Block check_block{{std::move(db_col), make_intrusive<DataTypeString>(), "database"}};
            VirtualColumnUtils::filterBlockWithExpression(database_filter_, check_block);

            std::unordered_set<std::string_view> allowed;
            const auto & filtered_col = check_block.getByPosition(0).column;
            for (size_t i = 0, n = filtered_col->size(); i < n; ++i)
                allowed.insert(filtered_col->getDataAt(i));

            for (auto & kv : all_databases)
                if (allowed.contains(kv.first))
                    databases.emplace(kv.first, std::move(kv.second));
        }
        else
        {
            databases = std::move(all_databases);
        }

        current_database_iterator = databases.begin();
        if (current_database_iterator != databases.end())
            current_table_iterator = current_database_iterator->second->getTablesIterator(context_copy, {}, true);
    }

    String getName() const override { return "SystemIcebergFilesSource"; }

protected:
    Chunk generate() override
    {
        MutableColumnPtr col_database = ColumnString::create();
        MutableColumnPtr col_table = ColumnString::create();
        MutableColumnPtr col_snapshot_id = ColumnInt64::create();
        MutableColumnPtr col_content = ColumnInt8::create();

        MutableColumnPtr col_file_path = ColumnString::create();
        MutableColumnPtr col_file_format = ColumnString::create();
        MutableColumnPtr col_record_count = ColumnInt64::create();
        MutableColumnPtr col_file_size_in_bytes = ColumnInt64::create();

        MutableColumnPtr col_partition = ColumnString::create();
        MutableColumnPtr col_schema_id = ColumnInt32::create();
        MutableColumnPtr col_sequence_number = ColumnInt64::create();
        MutableColumnPtr col_sort_order_id = ColumnNullable::create(ColumnInt32::create(), ColumnUInt8::create());

        auto make_int32_int64_map = [] -> MutableColumnPtr
        {
            MutableColumns tuple_columns;
            tuple_columns.emplace_back(ColumnInt32::create());
            tuple_columns.emplace_back(ColumnInt64::create());
            MutableColumnPtr nested = ColumnArray::create(ColumnTuple::create(std::move(tuple_columns)));
            return ColumnMap::create(std::move(nested));
        };

        MutableColumnPtr col_null_value_counts = make_int32_int64_map();
        MutableColumnPtr col_column_sizes = make_int32_int64_map();
        MutableColumnPtr col_value_counts = make_int32_int64_map();
        MutableColumnPtr col_equality_ids = ColumnArray::create(ColumnInt32::create());
        MutableColumnPtr col_first_row_id = ColumnNullable::create(ColumnUInt64::create(), ColumnUInt8::create());

        std::vector<IColumn *> col_ptrs{
            col_database.get(), col_table.get(), col_snapshot_id.get(), col_content.get(),
            col_file_path.get(), col_file_format.get(), col_record_count.get(), col_file_size_in_bytes.get(),
            col_partition.get(), col_schema_id.get(), col_sequence_number.get(), col_sort_order_id.get(),
            col_null_value_counts.get(), col_column_sizes.get(), col_value_counts.get(), col_equality_ids.get(),
            col_first_row_id.get()};

        size_t num_rows = 0;

#if USE_AVRO
        auto get_total_size = [&] -> size_t
        {
            size_t total_size = 0;
            for (const auto & col : col_ptrs)
                total_size += col->byteSize();
            return total_size;
        };

        /// Appends rows produced by a single manifest list entry of current cursor's table.
        auto process_one_manifest = [&](TableCursor & cur)
        {
            std::vector<ColumnCheckpointPtr> checkpoints(col_ptrs.size());
            for (size_t i = 0; i < col_ptrs.size(); ++i)
                checkpoints[i] = col_ptrs[i]->getCheckpoint();
            size_t num_rows_checkpoint = num_rows;

            try
            {
                auto files = cur.iceberg_metadata->getFilesForManifest(
                    cur.data_snapshot, cur.table_state, cur.next_manifest_index, context_copy, verified_directories);

                for (auto & file : files)
                {
                    col_database->insert(cur.database_name);
                    col_table->insert(cur.table_name);
                    col_snapshot_id->insert(file.snapshot_id);
                    col_content->insert(static_cast<Int8>(file.content));
                    col_file_path->insert(file.file_path);
                    col_file_format->insert(file.file_format);
                    col_record_count->insert(file.record_count);
                    col_file_size_in_bytes->insert(file.file_size_in_bytes);
                    col_partition->insert(file.partition);
                    col_schema_id->insert(file.schema_id);
                    col_sequence_number->insert(file.sequence_number);

                    if (file.sort_order_id.has_value())
                        col_sort_order_id->insert(*file.sort_order_id);
                    else
                        col_sort_order_id->insertDefault();

                    auto insert_id_to_int_map = [&](MutableColumnPtr & col, const std::map<Int32, Int64> & values)
                    {
                        Map map_field;
                        map_field.reserve(values.size());
                        for (const auto & [key, value] : values)
                            map_field.push_back(Tuple{key, value});
                        col->insert(map_field);
                    };

                    insert_id_to_int_map(col_null_value_counts, file.null_value_counts);
                    insert_id_to_int_map(col_column_sizes, file.column_sizes);
                    insert_id_to_int_map(col_value_counts, file.value_counts);

                    Array equality_ids_array;
                    equality_ids_array.reserve(file.equality_ids.size());
                    for (auto id : file.equality_ids)
                        equality_ids_array.push_back(id);
                    col_equality_ids->insert(equality_ids_array);

                    if (file.first_row_id.has_value())
                        col_first_row_id->insert(*file.first_row_id);
                    else
                        col_first_row_id->insertDefault();

                    ++num_rows;
                }
            }
            catch (...)
            {
                for (size_t i = 0; i < col_ptrs.size(); ++i)
                    col_ptrs[i]->rollback(*checkpoints[i]);
                num_rows = num_rows_checkpoint;
                /// A broken manifest drops the remainder of this table; rows already emitted from
                /// earlier manifests of the same table in previous chunks are kept as-is.
                tryLogCurrentException(log, fmt::format("Ignoring broken manifest in table {}.{}", cur.database_name, cur.table_name));
                cur.broken = true;
            }
        };

        auto try_open_current_table = [&] -> bool
        {
            StoragePtr storage = current_table_iterator->table();
            if (!storage)
                return false;

            TableLockHolder lock = storage->tryLockForShare(
                context_copy->getCurrentQueryId(), context_copy->getSettingsRef()[Setting::lock_acquire_timeout]);
            if (!lock)
                return false;

            auto object_storage_table = castStorage<StorageObjectStorage>(storage, DeferredTable::Skip);
            if (!object_storage_table || !object_storage_table->isIcebergStorage())
                return false;

            try
            {
                auto iceberg_metadata = std::dynamic_pointer_cast<IcebergMetadata>(object_storage_table->getExternalMetadata(context_copy));
                if (!iceberg_metadata)
                    return false;

                auto [data_snapshot, table_state] = iceberg_metadata->getRelevantState(context_copy);
                if (!data_snapshot)
                    return false;

                TableCursor cur;
                cur.storage = std::move(storage);
                cur.lock = std::move(lock);
                cur.iceberg_metadata = iceberg_metadata;
                cur.data_snapshot = std::move(data_snapshot);
                cur.table_state = std::move(table_state);
                cur.database_name = current_table_iterator->databaseName();
                cur.table_name = current_table_iterator->name();
                current_table_cursor = std::move(cur);
                return true;
            }
            catch (...)
            {
                tryLogCurrentException(log, fmt::format(
                    "Ignoring broken table {}.{}",
                    current_table_iterator->databaseName(), current_table_iterator->name()));
                return false;
            }
        };
#endif

        while (true)
        {
#if USE_AVRO
            if (current_table_cursor.has_value())
            {
                auto & cur = *current_table_cursor;
                if (cur.broken || cur.next_manifest_index == cur.data_snapshot->manifest_list_entries.size())
                {
                    current_table_cursor.reset();
                    current_table_iterator->next();
                    continue;
                }

                process_one_manifest(cur);
                ++cur.next_manifest_index;

                /// Yield mid-table once we've reached the requested chunk size.
                if (num_rows && max_block_size && get_total_size() >= max_block_size)
                    break;

                continue;
            }
#endif

            if (current_database_iterator == databases.end())
                break;

            if (!current_table_iterator || !current_table_iterator->isValid())
            {
                ++current_database_iterator;
                if (current_database_iterator != databases.end())
                    current_table_iterator = current_database_iterator->second->getTablesIterator(context_copy, {}, true);
                continue;
            }

            /// Names the user may not SHOW never reach the query's condition.
            if (check_access_for_tables && !access->isGranted(AccessType::SHOW_TABLES, current_table_iterator->databaseName(), current_table_iterator->name()))
            {
                current_table_iterator->next();
                continue;
            }

            if (virtual_columns_filter)
            {
                MutableColumnPtr db_col = ColumnString::create();
                MutableColumnPtr tbl_col = ColumnString::create();
                db_col->insert(current_database_iterator->first);
                tbl_col->insert(current_table_iterator->name());
                Block check_block
                {
                    { std::move(db_col), make_intrusive<DataTypeString>(), "database" },
                    { std::move(tbl_col), make_intrusive<DataTypeString>(), "table" },
                };
                VirtualColumnUtils::filterBlockWithExpression(virtual_columns_filter, check_block);
                if (!check_block.rows())
                {
                    current_table_iterator->next();
                    continue;
                }
            }

#if USE_AVRO
            if (!try_open_current_table())
                current_table_iterator->next();
            /// If we opened a cursor, the next loop iteration will process its first manifest.
#else
            /// Without Avro support there is no Iceberg storage to read from.
            current_table_iterator->next();
#endif
        }

        if (!num_rows)
            return {};

        Columns columns{
            std::move(col_database), std::move(col_table), std::move(col_snapshot_id), std::move(col_content),
            std::move(col_file_path), std::move(col_file_format), std::move(col_record_count), std::move(col_file_size_in_bytes),
            std::move(col_partition), std::move(col_schema_id), std::move(col_sequence_number), std::move(col_sort_order_id),
            std::move(col_null_value_counts), std::move(col_column_sizes), std::move(col_value_counts), std::move(col_equality_ids),
            std::move(col_first_row_id)};

        return Chunk(std::move(columns), num_rows);
    }

private:
    ContextMutablePtr context_copy;
    std::shared_ptr<const ContextAccessWrapper> access;
    [[maybe_unused]] const size_t max_block_size;
    ExpressionActionsPtr virtual_columns_filter;
    LoggerPtr log;
    DB::Databases databases;
    DB::Databases::const_iterator current_database_iterator;
    DB::DatabaseTablesIteratorPtr current_table_iterator;
    bool check_access_for_tables = true;

#if USE_AVRO
    /// Per-table iteration state. Lives across `generate()` calls so we can stream a table's
    /// manifests in chunks of size <= `max_block_size`, instead of materializing all file
    /// records of a table in a single `IcebergMetadata::getFiles` call.
    struct TableCursor
    {
        StoragePtr storage;
        TableLockHolder lock;
        std::shared_ptr<IcebergMetadata> iceberg_metadata;   /// Owning: a concurrent update() may replace the storage's metadata mid-scan.
        Iceberg::IcebergDataSnapshotPtr data_snapshot;
        Iceberg::TableStateSnapshot table_state;
        String database_name;
        String table_name;
        size_t next_manifest_index = 0;
        bool broken = false;
    };
    std::optional<TableCursor> current_table_cursor;
    VerifiedLocalDirectories verified_directories;
#endif
};

class ReadFromSystemIcebergFiles final : public SourceStepWithFilter
{
public:
    ReadFromSystemIcebergFiles(
        const Names & column_names_,
        const SelectQueryInfo & query_info_,
        const StorageSnapshotPtr & storage_snapshot_,
        const ContextPtr & context_,
        const Block & header,
        size_t max_block_size_)
        : SourceStepWithFilter(
            std::make_shared<const Block>(header),
            column_names_,
            query_info_,
            storage_snapshot_,
            context_)
        , storage_limits(query_info.storage_limits)
        , max_block_size(max_block_size_)
    {
    }

    [[nodiscard]] String getName() const override { return "ReadFromSystemIcebergFiles"; }

    void applyFilters(ActionDAGNodes added_filter_nodes) override
    {
        SourceStepWithFilter::applyFilters(std::move(added_filter_nodes));

        if (filter_actions_dag)
        {
            Block block_to_filter
            {
                { ColumnString::create(), make_intrusive<DataTypeString>(), "database" },
                { ColumnString::create(), make_intrusive<DataTypeString>(), "table" },
            };

            auto dag = VirtualColumnUtils::splitFilterDagForAllowedInputs(filter_actions_dag->getOutputs().at(0), &block_to_filter, context);
            if (dag)
                virtual_columns_filter = VirtualColumnUtils::buildFilterExpression(std::move(*dag), context);

            /// Database-only filter, used to skip whole databases before calling getTablesIterator on them.
            Block database_block{{ColumnString::create(), make_intrusive<DataTypeString>(), "database"}};
            auto database_dag = VirtualColumnUtils::splitFilterDagForAllowedInputs(filter_actions_dag->getOutputs().at(0), &database_block, context);
            if (database_dag)
                database_filter = VirtualColumnUtils::buildFilterExpression(std::move(*database_dag), context);
        }
    }

    void initializePipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings &) override
    {
        auto source = std::make_shared<SystemIcebergFilesSource>(getOutputHeader(), context, max_block_size, database_filter, virtual_columns_filter);
        source->setStorageLimits(storage_limits);
        processors.emplace_back(source);
        pipeline.init(Pipe(std::move(source)));
    }

private:
    std::shared_ptr<const StorageLimitsList> storage_limits;
    const size_t max_block_size;
    ExpressionActionsPtr database_filter;
    ExpressionActionsPtr virtual_columns_filter;
};

}

StorageSystemIcebergFiles::StorageSystemIcebergFiles(const StorageID & table_id_)
    : StorageWithCommonVirtualColumns(table_id_)
{
    StorageInMemoryMetadata storage_metadata;

    // Values match `Iceberg::FileContentType` in `Storages/ObjectStorage/DataLakes/Iceberg/ManifestFile.h`,
    // duplicated here because that header is only available when `USE_AVRO` is enabled.
    auto content_enum = make_intrusive<DataTypeEnum8>(DataTypeEnum8::Values{
        {"DATA", 0},
        {"POSITION_DELETE", 1},
        {"EQUALITY_DELETE", 2},
    });

    storage_metadata.setColumns(ColumnsDescription
    {
        {"database", make_intrusive<DataTypeString>(), "Database name."},
        {"table", make_intrusive<DataTypeString>(), "Table name."},
        {"snapshot_id", make_intrusive<DataTypeInt64>(), "Snapshot ID at which the file was added."},
        {"content", content_enum, "File content kind."},
        {"file_path", make_intrusive<DataTypeString>(), "Path of the file as written in the manifest, which may be an absolute URI outside the table location."},
        {"file_format", make_intrusive<DataTypeString>(), "File format, e.g. 'PARQUET'."},
        {"record_count", make_intrusive<DataTypeInt64>(), "Number of records in the file."},
        {"file_size_in_bytes", make_intrusive<DataTypeInt64>(), "Size of the file in bytes."},
        {"partition", make_intrusive<DataTypeString>(), "Textual representation of the partition tuple."},
        {"schema_id", make_intrusive<DataTypeInt32>(), "Schema ID resolved for this manifest entry."},
        {"sequence_number", make_intrusive<DataTypeInt64>(), "Resolved sequence number of the manifest entry (always 0 for format v1)."},
        {"sort_order_id", make_intrusive<DataTypeNullable>(make_intrusive<DataTypeInt32>()), "Sort order ID of the file, if specified."},
        {"null_value_counts", make_intrusive<DataTypeMap>(make_intrusive<DataTypeInt32>(), make_intrusive<DataTypeInt64>()), "Per-column null value count (column id -> count)."},
        {"column_sizes", make_intrusive<DataTypeMap>(make_intrusive<DataTypeInt32>(), make_intrusive<DataTypeInt64>()), "Per-column on-disk size in bytes (column id -> bytes)."},
        {"value_counts", make_intrusive<DataTypeMap>(make_intrusive<DataTypeInt32>(), make_intrusive<DataTypeInt64>()), "Per-column total value count (column id -> count)."},
        {"equality_ids", make_intrusive<DataTypeArray>(make_intrusive<DataTypeInt32>()), "Equality field IDs for equality delete files (empty for non-equality-delete files)."},
        {"first_row_id", make_intrusive<DataTypeNullable>(make_intrusive<DataTypeUInt64>()), "Row lineage `_row_id` assigned to the first row of the file, with inheritance from the manifest list resolved (NULL before format v3)."},
    });
    setInMemoryMetadata(storage_metadata);
}

void StorageSystemIcebergFiles::readImpl(
    QueryPlan & query_plan,
    const Names & column_names,
    const StorageSnapshotPtr & storage_snapshot,
    SelectQueryInfo & query_info,
    ContextPtr context,
    QueryProcessingStage::Enum /*processed_stage*/,
    size_t max_block_size,
    size_t /*num_streams*/)
{
    storage_snapshot->check(column_names);
    auto header = storage_snapshot->metadata->getSampleBlockWithVirtuals(VirtualsKind::All, VirtualsMaterializationPlace::Reader);
    auto read_step = std::make_unique<ReadFromSystemIcebergFiles>(
        column_names,
        query_info,
        storage_snapshot,
        context,
        header,
        max_block_size);
    query_plan.addStep(std::move(read_step));
}

}

/// Register the source file of this system table for `system.documentation`.
namespace DB { REGISTER_SYSTEM_TABLE_SOURCE(StorageSystemIcebergFiles) }
