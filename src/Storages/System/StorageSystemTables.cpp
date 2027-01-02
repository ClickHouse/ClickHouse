#include <Storages/System/StorageSystemTables.h>
#include <Storages/System/DatabaseTablesCursor.h>
#include <Storages/System/SystemTableSourceRegistry.h>

#include <set>

#include <Access/ContextAccess.h>
#include <Access/EnabledRowPolicies.h>
#include <Common/Exception.h>
#include <Core/UUID.h>
#if CLICKHOUSE_CLOUD
#include <Backups/BackupsHelper.h>
#endif
#include <Columns/ColumnString.h>
#include <Core/Settings.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeDateTime.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypeUUID.h>
#include <DataTypes/DataTypesNumber.h>
#include <Databases/RenderedCreateQuery.h>
#include <Disks/IStoragePolicy.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/formatWithPossiblyHidingSecrets.h>
#include <Parsers/ASTCreateQuery.h>
#include <Parsers/ASTSelectWithUnionQuery.h>
#if CLICKHOUSE_CLOUD
#include <Interpreters/SharedDatabaseCatalog.h>
#endif
#include <Processors/ISource.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <Processors/QueryPlan/SourceStepWithFilter.h>
#include <QueryPipeline/Pipe.h>
#include <QueryPipeline/QueryPipelineBuilder.h>
#include <Storages/MergeTree/MergeTreeData.h>
#include <Storages/SelectQueryInfo.h>
#include <Storages/StorageAlias.h>
#include <Storages/StorageDictionary.h>
#include <Storages/StorageMaterializedView.h>
#include <Storages/StorageView.h>
#include <Storages/System/extractTablesFilter.h>
#include <Storages/System/getQueriedColumnsMaskAndHeader.h>
#include <Storages/VirtualColumnUtils.h>
#include <Storages/tryGetOwnerTable.h>
#include <Storages/StorageProxy.h>
#include <Common/StringUtils.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>

#include <ranges>


namespace DB
{

namespace ErrorCodes
{
    extern const int NOT_IMPLEMENTED;
}
namespace Setting
{
    extern const SettingsSeconds lock_acquire_timeout;
    extern const SettingsUInt64 select_sequential_consistency;
    extern const SettingsBool show_data_lake_catalogs_in_system_tables;
    extern const SettingsBool show_remote_databases_in_system_tables;
}

namespace detail
{
ColumnPtr getFilteredDatabases(const ActionsDAG::Node * predicate, ContextPtr context)
{
    MutableColumnPtr column = ColumnString::create();

    const auto & settings = context->getSettingsRef();
    const auto databases = DatabaseCatalog::instance().getDatabases(GetDatabasesOptions{
        .with_datalake_catalogs = settings[Setting::show_data_lake_catalogs_in_system_tables],
        .with_remote_databases = settings[Setting::show_remote_databases_in_system_tables]});
    /// The exact database names the query can ask for, when it pins them down. The block filter
    /// below only sees `database`, so it cannot use a condition that names the database together
    /// with the table, such as `(database, name) IN ((db, t))`; the extraction reads that shape
    /// too, and shortlists the databases first. Then the block filter applies whatever else the
    /// query says about `database` alone, `LIKE` included.
    const auto database_name_filter = extractNameFilter(predicate, "database", context);

    for (const auto & database_name : databases | std::views::keys)
    {
        if (database_name == DatabaseCatalog::TEMPORARY_DATABASE)
            continue; /// We don't want to show the internal database for temporary tables in system.tables

        if (database_name_filter && !database_name_filter(database_name))
            continue;

        column->insert(database_name);
    }

    Block block{ColumnWithTypeAndName(std::move(column), make_intrusive<DataTypeString>(), "database")};
    VirtualColumnUtils::filterBlockWithPredicate(predicate, block, context);
    return block.getByPosition(0).column;
}

ColumnPtr getFilteredTables(
    const ActionsDAG::Node * predicate,
    const ColumnPtr & filtered_databases_column,
    ContextPtr context,
    const bool is_detached,
    const TablesFilter & tables_filter)
{
    /// `system.detached_tables` names the column holding the table name `table`, `system.tables`
    /// names it `name`.
    const String name_column = is_detached ? "table" : "name";

    Block sample{
        ColumnWithTypeAndName(nullptr, make_intrusive<DataTypeString>(), name_column),
        ColumnWithTypeAndName(nullptr, make_intrusive<DataTypeUUID>(), "uuid"),
        ColumnWithTypeAndName(nullptr, make_intrusive<DataTypeString>(), "engine")};

    MutableColumnPtr table_column = ColumnString::create();
    MutableColumnPtr uuid_column;
    MutableColumnPtr engine_column;

    auto dag = VirtualColumnUtils::splitFilterDagForAllowedInputs(predicate, &sample, context);

    const auto filter_by_table_name = tables_filter.getFilterByTableName();

    if (dag)
    {
        bool filter_by_engine = false;
        bool filter_by_uuid = false;
        for (const auto * input : dag->getInputs())
        {
            if (input->result_name == "engine")
                filter_by_engine = true;

            if (input->result_name == "uuid")
                filter_by_uuid = true;
        }

        if (filter_by_engine && !is_detached)
            engine_column = ColumnString::create();

        if (filter_by_uuid)
            uuid_column = ColumnUUID::create();
    }

    for (size_t database_idx = 0; database_idx < filtered_databases_column->size(); ++database_idx)
    {
        const auto database_name = filtered_databases_column->getDataAt(database_idx);
        DatabasePtr database = DatabaseCatalog::instance().tryGetDatabase(database_name);
        if (!database)
            continue;

        if (is_detached)
        {
            DatabaseDetachedTablesSnapshotIteratorPtr table_it;
            try
            {
                table_it = database->getDetachedTablesIterator(context, filter_by_table_name, false);
            }
            catch (const Exception & e)
            {
                if (e.code() == ErrorCodes::NOT_IMPLEMENTED)
                    continue;
                throw;
            }
            for (; table_it->isValid(); table_it->next())
            {
                table_column->insert(table_it->table());
                if (uuid_column)
                    uuid_column->insert(table_it->uuid());
            }
        }
        else
        {
            if (engine_column || uuid_column)
            {
                auto table_it = database->getTablesIteratorWithHint(context,
                                                                       /* filter_by_table_name */ {},
                                                                       /* skip_not_loaded */ false,
                                                                       tables_filter);
                for (; table_it->isValid(); table_it->next())
                {
                    const auto & table = table_it->table();
                    /// A null table means the storage object could not be resolved (concurrent
                    /// drop, or unresolvable DataLakeCatalog metadata). Keep the name with an
                    /// empty engine / Nil uuid rather than dropping the row, so predicates on
                    /// `engine`/`uuid` see it (and it can be filtered out) instead of the table
                    /// silently vanishing from system.tables.
                    table_column->insert(table_it->name());
                    if (engine_column)
                        engine_column->insert(table ? table->getName() : "");
                    if (uuid_column)
                        uuid_column->insert(table ? table->getStorageID().uuid : UUIDHelpers::Nil);
                }
            }
            else
            {
                auto table_details = database->getLightweightTablesIteratorWithHint(context,
                                                                      /* filter_by_table_name */ {},
                                                                      /* skip_not_loaded */ false,
                                                                      tables_filter);
                for (const auto & table_detail : table_details)
                {
                    table_column->insert(table_detail.name);
                }
            }
        }
    }

    Block block{ColumnWithTypeAndName(std::move(table_column), make_intrusive<DataTypeString>(), name_column)};
    if (engine_column)
        block.insert(ColumnWithTypeAndName(std::move(engine_column), make_intrusive<DataTypeString>(), "engine"));
    if (uuid_column)
        block.insert(ColumnWithTypeAndName(std::move(uuid_column), make_intrusive<DataTypeUUID>(), "uuid"));

    if (dag)
        VirtualColumnUtils::filterBlockWithExpression(VirtualColumnUtils::buildFilterExpression(std::move(*dag), context), block);

    return block.getByPosition(0).column;
}

}

StorageSystemTables::StorageSystemTables(const StorageID & table_id_)
    : StorageWithCommonVirtualColumns(table_id_)
{
    StorageInMemoryMetadata storage_metadata;

    auto description = ColumnsDescription{
        {"database", make_intrusive<DataTypeString>(), "The name of the database the table is in."},
        {"name", make_intrusive<DataTypeString>(), "Table name."},
        {"uuid", make_intrusive<DataTypeUUID>(), "Table uuid (Atomic database)."},
        {"engine", make_intrusive<DataTypeString>(), "Table engine name (without parameters)."},
        {"is_temporary", make_intrusive<DataTypeUInt8>(), "Flag that indicates whether the table is temporary."},
        {"data_paths", make_intrusive<DataTypeArray>(make_intrusive<DataTypeString>()), "Paths to the table data in the file systems."},
        {"metadata_path", make_intrusive<DataTypeString>(), "Path to the table metadata in the file system."},
        {"metadata_modification_time", make_intrusive<DataTypeDateTime>(), "Time of latest modification of the table metadata."},
        {"metadata_version", make_intrusive<DataTypeInt32>(), "Metadata version for ReplicatedMergeTree table, 0 for non ReplicatedMergeTree table."},
        {"dependencies_database", make_intrusive<DataTypeArray>(make_intrusive<DataTypeString>()), "Database dependencies."},
        {"dependencies_table", make_intrusive<DataTypeArray>(make_intrusive<DataTypeString>()), "Table dependencies (materialized views the current table)."},
        {"create_table_query", make_intrusive<DataTypeString>(), "The query that was used to create the table."},
        {"engine_full", make_intrusive<DataTypeString>(), "Parameters of the table engine."},
        {"as_select", make_intrusive<DataTypeString>(), "SELECT query for view."},
        {"parameterized_view_parameters",
            make_intrusive<DataTypeArray>(make_intrusive<DataTypeTuple>(DataTypes{make_intrusive<DataTypeString>(), make_intrusive<DataTypeString>()}, Names{"name", "type"})),
            "Parameters of parameterized view."
        },
        {"partition_key", make_intrusive<DataTypeString>(), "The partition key expression specified in the table."},
        {"sorting_key", make_intrusive<DataTypeString>(), "The sorting key expression specified in the table."},
        {"primary_key", make_intrusive<DataTypeString>(), "The primary key expression specified in the table."},
        {"sampling_key", make_intrusive<DataTypeString>(), "The sampling key expression specified in the table."},
        {"unique_key", make_intrusive<DataTypeString>(), "The unique key expression specified in the table (UNIQUE KEY clause)."},
        {"skipping_indices_types", make_intrusive<DataTypeArray>(make_intrusive<DataTypeString>()), "An array of the distinct types of data skipping indices defined on the table (for example minmax, set, bloom_filter, ngrambf_v1, tokenbf_v1, text, vector_similarity). Empty for tables without skip indices."},
        {"storage_policy", make_intrusive<DataTypeString>(), "The storage policy. Relevant for tables using MergeTree and Distributed engines."},
        {"total_rows", make_intrusive<DataTypeNullable>(make_intrusive<DataTypeUInt64>()),
            "Total number of rows, if it is possible to quickly determine exact number of rows in the table, otherwise NULL (including underlying Buffer table)."
        },
        {"total_bytes", make_intrusive<DataTypeNullable>(make_intrusive<DataTypeUInt64>()),
            "Total number of bytes, if it is possible to quickly determine exact number "
            "of bytes for the table on storage, otherwise NULL (does not includes any underlying storage). "
            "If the table stores data on disk, returns used space on disk (i.e. compressed). "
            "If the table stores data in memory, returns approximated number of used bytes in memory."
        },
        {"total_bytes_uncompressed", make_intrusive<DataTypeNullable>(make_intrusive<DataTypeUInt64>()),
            "Total number of uncompressed bytes, if it's possible to quickly determine the exact number "
            "of bytes from the part checksums for the table on storage, otherwise NULL (does not take underlying storage (if any) into account)."
        },
        {"parts", make_intrusive<DataTypeNullable>(make_intrusive<DataTypeUInt64>()), "The total number of parts in this table."},
        {"active_parts", make_intrusive<DataTypeNullable>(make_intrusive<DataTypeUInt64>()), "The number of active parts in this table."},
        {"total_marks", make_intrusive<DataTypeNullable>(make_intrusive<DataTypeUInt64>()), "The total number of marks in all parts in this table."},
        {"active_on_fly_data_mutations", make_intrusive<DataTypeUInt64>(), "Total number of active data mutations (UPDATEs and DELETEs) suitable for applying on the fly."},
        {"active_on_fly_alter_mutations", make_intrusive<DataTypeUInt64>(), "Total number of active alter mutations (MODIFY COLUMN) suitable for applying on the fly."},
        {"active_on_fly_metadata_mutations", make_intrusive<DataTypeUInt64>(), "Total number of active metadata mutations (RENAMEs) suitable for applying on the fly."},
        {"columns_descriptions_cache_size", make_intrusive<DataTypeUInt64>(), "Size of columns description cache for *MergeTree tables"},
        {"lifetime_rows", make_intrusive<DataTypeNullable>(make_intrusive<DataTypeUInt64>()),
            "Total number of rows INSERTed since server start (only for Buffer tables)."
        },
        {"lifetime_bytes", make_intrusive<DataTypeNullable>(make_intrusive<DataTypeUInt64>()),
            "Total number of bytes INSERTed since server start (only for Buffer tables)."
        },
        {"comment", make_intrusive<DataTypeString>(), "The comment for the table."},
        {"has_own_data", make_intrusive<DataTypeUInt8>(),
            "Flag that indicates whether the table itself stores some data on disk or only accesses some other source."
        },
        {"loading_dependencies_database", make_intrusive<DataTypeArray>(make_intrusive<DataTypeString>()),
            "Database loading dependencies (list of objects which should be loaded before the current object)."
        },
        {"loading_dependencies_table", make_intrusive<DataTypeArray>(make_intrusive<DataTypeString>()),
            "Table loading dependencies (list of objects which should be loaded before the current object)."
        },
        {"loading_dependent_database", make_intrusive<DataTypeArray>(make_intrusive<DataTypeString>()),
            "Dependent loading database."
        },
        {"loading_dependent_table", make_intrusive<DataTypeArray>(make_intrusive<DataTypeString>()),
            "Dependent loading table."
        },
        {"target_database", make_intrusive<DataTypeString>(),
            "For a materialized view, the database of the destination table the view writes to "
            "(the `TO` target, or the implicit `.inner.*` table). Empty for other engines."
        },
        {"target_table", make_intrusive<DataTypeString>(),
            "For a materialized view, the name of the destination table the view writes to "
            "(the `TO` target, or the implicit `.inner.*` table). Empty for other engines."
        },
        {"owner_table", make_intrusive<DataTypeString>(),
            "For an inner table of a materialized view or a `TimeSeries` table, the name of that view or table "
            "(always in the same database). Empty for other tables."
        },
        {"definer", make_intrusive<DataTypeString>(), "SQL security definer's name used for the table."},
        {"modification_hash", make_intrusive<DataTypeNullable>(make_intrusive<DataTypeUInt128>()),
            "A value that changes whenever the data behind the table changes (similar to an ETag). For engines "
            "that can provide a loop-free signal (e.g. MergeTree, Memory, Log) it never returns to an earlier "
            "value across a change-and-change-back; for URL and object storage it is the resource's strong ETag, "
            "which is best-effort, as it can repeat if the content is rewritten back to an identical state. "
            "Merge and Distributed combine their underlying tables' values and are likewise best-effort if the "
            "set of underlying tables changes during a query. It covers the table's regular columns and data "
            "only, not query-visible virtual columns that expose placement or external metadata (e.g. _disk_name, "
            "_tags, _headers). "
            "NULL if the engine cannot tell whether its data has changed. Computing it may be expensive for some "
            "engines (e.g. Merge, Distributed, URL), so it is only calculated when this column is selected."
        },
#if CLICKHOUSE_CLOUD
        {"local_group_settings", make_intrusive<DataTypeString>(), "Table settings changed for the replica group of this server with `MODIFY SETTING ... ON LOCAL GROUP`, for example `parts_to_throw_insert = 1000`."},
#endif
    };

    description.setAliases({
        {"table", make_intrusive<DataTypeString>(), "name"}
    });

    storage_metadata.setColumns(std::move(description));
    storage_metadata.setVirtuals(createVirtuals());
    setInMemoryMetadata(storage_metadata);
}

VirtualColumnsDescription StorageSystemTables::createVirtuals()
{
    VirtualColumnsDescription desc;
    desc.addEphemeral("_table", make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>()), "", VirtualsMaterializationPlace::Plan);
    desc.addEphemeral("_database", make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>()), "", VirtualsMaterializationPlace::Plan);
    return desc;
}

class TablesBlockSource final : public ISource
{
public:
    TablesBlockSource(
        std::vector<UInt8> columns_mask_,
        SharedHeader header,
        UInt64 max_block_size_,
        ColumnPtr databases_,
        ColumnPtr tables_,
        ContextPtr context_,
        TablesFilter tables_filter_)
        : ISource(std::move(header))
        , columns_mask(std::move(columns_mask_))
        , max_block_size(max_block_size_)
        , databases_cursor(std::move(databases_))
        , context(Context::createCopy(context_))
        , totals_context(Context::createCopy(context_))
        , tables_filter(std::move(tables_filter_))
    {
        /// Table sizes are reported approximately, so there is no need to pay for a Keeper round trip
        /// or a data lake metadata read per table.
        Settings settings = context_->getSettingsCopy();
        settings[Setting::select_sequential_consistency] = 0;
        totals_context->setSettings(settings);
        totals_context->setTotalsWithoutStorageAccess(true);

        size_t size = tables_->size();
        tables.reserve(size);
        for (size_t idx = 0; idx < size; ++idx)
            tables.insert(std::string{tables_->getDataAt(idx)});
    }

    String getName() const override { return "Tables"; }

protected:
    /// The names that survived `getFilteredTables` are exactly the ones this source can emit, so
    /// hand them to the database as the enumeration filter: a query that pins the table names
    /// down never makes a database resolve, or fetch from a remote catalog, anything else.
    IDatabase::FilterByNameFunction getFilterByTableName() const
    {
        return [this](const String & name) { return tables.contains(name); };
    }

    NameToNameMap getSelectParamters(const StorageMetadataPtr & metadata_snapshot)
    {
        const SelectQueryDescription & query_description = metadata_snapshot->getSelectQuery();
        ASTPtr inner_query = query_description.inner_query;
        if (!inner_query || !inner_query->as<ASTSelectWithUnionQuery>())
            return {};

        return inner_query->as<ASTSelectWithUnionQuery>()->getQueryParameters();
    }

    void fillSkippingIndicesTypes(MutableColumns & columns, const StorageMetadataPtr & metadata_snapshot, size_t & res_index)
    {
        Array skipping_indices_types;
        if (metadata_snapshot)
        {
            /// Collect distinct types, sorted, so the result is deterministic.
            /// Skip implicitly created indices (e.g. via add_minmax_index_for_numeric_columns)
            /// so the column reports only skip indices explicitly defined on the table.
            std::set<String> types;
            for (const auto & index : metadata_snapshot->getSecondaryIndices())
                if (!index.isImplicitlyCreated())
                    types.insert(index.type);

            skipping_indices_types.reserve(types.size());
            for (const auto & type : types)
                skipping_indices_types.push_back(type);
        }
        columns[res_index]->insert(skipping_indices_types);
        ++res_index;
    }

    void fillParametralizedViewData(MutableColumns & columns, const StoragePtr & table, size_t & res_index)
    {
        /// `table` can be null for an unresolvable table (e.g. a DataLakeCatalog table whose
        /// metadata cannot be fetched). Always advance `res_index` so the column stays aligned
        /// with the others; otherwise the whole system.tables scan aborts.
        const auto metadata_snapshot = table ? table->getInMemoryMetadataPtr(context, false) : nullptr;
        if (!metadata_snapshot)
        {
            columns[res_index]->insertDefault();
            ++res_index;
            return;
        }

        NameToNameMap query_parameters_array = getSelectParamters(metadata_snapshot);
        if (!query_parameters_array.empty())
        {
            Array changes;
            for (const auto & [key, value] : query_parameters_array)
                changes.push_back(Tuple{key, value});
            columns[res_index]->insert(changes);
            ++res_index;
        }
        else
        {
            columns[res_index]->insertDefault();
            ++res_index;
        }
    }


    /// The caller has already verified `SHOW_TABLES` for this database,
    /// so no per-table access check is needed.
    size_t fillTableNamesOnly(MutableColumns & res_columns)
    {
        auto table_details = databases_cursor.getDatabase()->getLightweightTablesIteratorWithHint(context,
                                getFilterByTableName(),
                                /* skip_not_loaded */ false,
                                tables_filter);

        size_t count = 0;

        for (const auto & table_detail: table_details)
        {
            if (!tables.contains(table_detail.name))
                continue;

            size_t src_index = 0;
            size_t res_index = 0;

            if (columns_mask[src_index])
            {
                res_columns[res_index]->insert(databases_cursor.getDatabaseName());
                ++res_index;
            }
            ++src_index;

            if (columns_mask[src_index])
            {
                res_columns[res_index]->insert(table_detail.name);
                ++res_index;
            }
            ++src_index;

            ++count;
        }
        return count;
    }

    Chunk generate() override
    {
        if (done)
            return {};

        auto component_guard = Coordination::setCurrentComponent("TablesBlockSource::generate");

        MutableColumns res_columns = getPort().getHeader().cloneEmptyColumns();

        const auto access = context->getAccess();
        const bool need_to_check_access_for_databases = !access->isGranted(AccessType::SHOW_TABLES);
        const bool need_to_check_access_for_columns = !access->isGranted(AccessType::SHOW_COLUMNS);

        /// The name of another table is `SHOW TABLES`-grade information about that table, so it is
        /// checked against that table, not against the row being emitted.
        auto is_dependency_visible = [&](const StorageID & dependency_id)
        {
            return !need_to_check_access_for_databases
                || access->isGranted(AccessType::SHOW_TABLES, dependency_id.database_name, dependency_id.table_name);
        };

        size_t rows_count = 0;
        while (rows_count < max_block_size)
        {
            /// This is for temporary tables. They are output in single block regardless to max_block_size.
            if (!databases_cursor.advanceToNextDatabase())
            {
                if (context->hasSessionContext())
                {
                    Tables external_tables = context->getSessionContext()->getExternalTables();
                    const auto filter_by_table_name = tables_filter.getFilterByTableName();

                    for (auto & table : external_tables)
                    {
                        if (filter_by_table_name && !filter_by_table_name(table.first))
                            continue;

                        const auto * alias = table.second->as<StorageAlias>();
                        const bool can_expose_metadata
                            = !alias || alias->isTargetTableGranted(context, AccessType::SHOW_TABLES, {});
                        const bool can_show_columns_temp
                            = !alias || alias->isTargetTableGranted(context, AccessType::SHOW_COLUMNS, {});
                        const bool can_expose_declared_definition
                            = !alias || alias->isDeclaredTargetGranted(context, AccessType::SHOW_TABLES, {});
                        /// As for a persistent alias below, the CREATE query is checked against the declared
                        /// target rather than the whole chain.
                        const bool can_show_declared_columns_temp
                            = !alias || alias->isDeclaredTargetGranted(context, AccessType::SHOW_COLUMNS, {});
                        size_t src_index = 0;
                        size_t res_index = 0;

                        // database
                        if (columns_mask[src_index])
                        {
                            res_columns[res_index]->insertDefault();
                            ++res_index;
                        }
                        ++src_index;

                        // name
                        if (columns_mask[src_index])
                        {
                            res_columns[res_index]->insert(table.first);
                            ++res_index;
                        }
                        ++src_index;

                        // uuid
                        if (columns_mask[src_index])
                        {
                            res_columns[res_index]->insert(table.second->getStorageID().uuid);
                            ++res_index;
                        }
                        ++src_index;

                        // engine
                        if (columns_mask[src_index])
                        {
                            res_columns[res_index]->insert(table.second->getName());
                            ++res_index;
                        }
                        ++src_index;

                        // is_temporary
                        if (columns_mask[src_index])
                        {
                            res_columns[res_index]->insert(1u);
                            ++res_index;
                        }
                        ++src_index;

                        // data_paths
                        if (columns_mask[src_index])
                        {
                            res_columns[res_index]->insertDefault();
                            ++res_index;
                        }
                        ++src_index;

                        // metadata_path
                        if (columns_mask[src_index])
                        {
                            res_columns[res_index]->insertDefault();
                            ++res_index;
                        }
                        ++src_index;

                        // metadata_modification_time
                        if (columns_mask[src_index])
                        {
                            res_columns[res_index]->insertDefault();
                            ++res_index;
                        }
                        ++src_index;

                        // metadata_version
                        // Temporary tables does not support replication
                        if (columns_mask[src_index])
                        {
                            res_columns[res_index]->insertDefault();
                            ++res_index;
                        }
                        ++src_index;

                        // dependencies_database
                        if (columns_mask[src_index])
                        {
                            res_columns[res_index]->insertDefault();
                            ++res_index;
                        }
                        ++src_index;

                        // dependencies_table
                        if (columns_mask[src_index])
                        {
                            res_columns[res_index]->insertDefault();
                            ++res_index;
                        }
                        ++src_index;

                        // create_table_query
                        if (columns_mask[src_index])
                        {
                            auto temp_db = DatabaseCatalog::instance().getDatabaseForTemporaryTables();
                            ASTPtr ast = can_expose_declared_definition && can_show_declared_columns_temp && temp_db
                                ? temp_db->tryGetCreateTableQuery(table.second->getStorageID().getTableName(), context)
                                : nullptr;
                            res_columns[res_index]->insert(ast ? format({context, *ast}) : "");
                            ++res_index;
                        }
                        ++src_index;

                        // engine_full
                        if (columns_mask[src_index])
                        {
                            res_columns[res_index]->insert(table.second->getName());
                            ++res_index;
                        }
                        ++src_index;

                        while (src_index < columns_mask.size())
                        {
                            // total_rows
                            if (src_index == 14 && columns_mask[src_index])
                            {
                                // parameterized view parameters
                                fillParametralizedViewData(
                                    res_columns, can_expose_metadata && can_show_columns_temp ? table.second : nullptr, res_index);
                            }
                            // skipping_indices_types
                            else if (src_index == 20 && columns_mask[src_index])
                            {
                                const auto metadata_snapshot = can_expose_metadata && can_show_columns_temp
                                    ? table.second->getInMemoryMetadataPtr(context, false)
                                    : nullptr;
                                fillSkippingIndicesTypes(res_columns, metadata_snapshot, res_index);
                            }
                            else if (src_index == 22 && columns_mask[src_index])
                            {
                                try
                                {
                                    if (auto total_rows = table.second->totalRows(totals_context))
                                        res_columns[res_index]->insert(*total_rows);
                                    else
                                        res_columns[res_index]->insertDefault();
                                }
                                catch (const Exception &)
                                {
                                    /// Even if the method throws, it should not prevent querying system.tables.
                                    tryLogCurrentException("StorageSystemTables");
                                    res_columns[res_index]->insertDefault();
                                }
                                ++res_index;
                            }
                            // total_bytes
                            else if (src_index == 23 && columns_mask[src_index])
                            {
                                try
                                {
                                    if (auto total_bytes = table.second->totalBytes(totals_context))
                                        res_columns[res_index]->insert(*total_bytes);
                                    else
                                        res_columns[res_index]->insertDefault();
                                }
                                catch (const Exception &)
                                {
                                    /// Even if the method throws, it should not prevent querying system.tables.
                                    tryLogCurrentException("StorageSystemTables");
                                    res_columns[res_index]->insertDefault();
                                }
                                ++res_index;
                            }
                            /// Fill the rest columns with defaults
                            else if (columns_mask[src_index])
                            {
                                res_columns[res_index]->insertDefault();
                                ++res_index;
                            }
                            src_index++;
                        }
                    }
                }

                UInt64 num_rows = res_columns.at(0)->size();
                done = true;
                return Chunk(std::move(res_columns), num_rows);
            }

            const String & database_name = databases_cursor.getDatabaseName();
            const bool need_to_check_access_for_tables = need_to_check_access_for_databases && !access->isGranted(AccessType::SHOW_TABLES, database_name);

            /// This is for queries similar to 'show tables', where only name of the table is needed
            auto needed_columns = getPort().getHeader().getColumnsWithTypeAndName();
            bool needs_one_column = (needed_columns.size() == 1 && needed_columns[0].name == "name");

            bool needs_two_columns = (needed_columns.size() == 2 &&
                        ((needed_columns[0].name == "name" && needed_columns[1].name == "database") ||
                            (needed_columns[0].name == "database" && needed_columns[1].name == "name")));

            /// A database whose iterator survived a block boundary was started on the
            /// slow path and must be finished there, not re-emitted whole.
            if ((needs_one_column || needs_two_columns) && !need_to_check_access_for_tables && !databases_cursor.hasTablesIterator())
            {
                size_t rows_added = fillTableNamesOnly(res_columns);
                rows_count += rows_added;
                databases_cursor.skipCurrentDatabase();
                continue;
            }

            const DatabasePtr & database = databases_cursor.getDatabase();
            if (!databases_cursor.hasTablesIterator())
                databases_cursor.setTablesIterator(database->getTablesIteratorWithHint(context,
                        getFilterByTableName(),
                        /* skip_not_loaded */ false,
                        tables_filter));

            auto & tables_it = databases_cursor.getTablesIterator();
            for (; rows_count < max_block_size && tables_it.isValid(); tables_it.next())
            {
                auto table_name = tables_it.name();
                if (!tables.contains(table_name))
                    continue;

                if (need_to_check_access_for_tables && !access->isGranted(AccessType::SHOW_TABLES, database_name, table_name))
                    continue;

                StoragePtr table = tables_it.table();
                /// A null table means the storage object could not be resolved: either the table
                /// was concurrently dropped between the iterator snapshot and this table() call, or
                /// (for DataLakeCatalog databases) its metadata is unresolvable. We still emit a row
                /// for it -- with defaults/NULL for every column that needs the opened storage object
                /// -- so a single broken table neither drops itself from the listing nor aborts the
                /// whole system.tables scan. Every metadata-dependent column below is guarded on
                /// `table` being non-null.

                const auto * alias = table ? table->as<StorageAlias>() : nullptr;
                const bool can_expose_metadata
                    = table && (!alias || alias->isTargetTableGranted(context, AccessType::SHOW_TABLES, {}));
                const bool can_expose_declared_definition
                    = table && (!alias || alias->isDeclaredTargetGranted(context, AccessType::SHOW_TABLES, {}));

                /// A table's schema -- its columns, their types, and any expression, index or view
                /// parameter defined over them -- is `SHOW COLUMNS`-grade information, which is the
                /// privilege `DESCRIBE` and `SHOW CREATE TABLE` require for the same object.
                const bool can_show_columns = !need_to_check_access_for_columns
                    || (access->isGranted(AccessType::SHOW_COLUMNS, database_name, table_name)
                        && (!alias || alias->isTargetTableGranted(context, AccessType::SHOW_COLUMNS, {})));

                /// The CREATE query is the alias's own stored definition, which may carry its declared
                /// target's columns inlined, so the declared target is checked rather than the whole chain.
                const bool can_show_declared_columns = !need_to_check_access_for_columns
                    || (access->isGranted(AccessType::SHOW_COLUMNS, database_name, table_name)
                        && (!alias || alias->isDeclaredTargetGranted(context, AccessType::SHOW_COLUMNS, {})));

                /// `SHOW CREATE DICTIONARY` is authorized by `SHOW DICTIONARIES`, which `SHOW COLUMNS` does not
                /// imply, so on a row visible through `SHOW TABLES` that privilege also makes a dictionary's CREATE
                /// query readable. A non-null configuration holds exactly for a `CREATE DICTIONARY` object.
                const auto * storage_dictionary = table ? table->as<StorageDictionary>() : nullptr;
                const bool can_show_create_query = can_show_declared_columns
                    || (storage_dictionary && storage_dictionary->getConfiguration()
                        && access->isGranted(AccessType::SHOW_DICTIONARIES, database_name, table_name));

                TableLockHolder lock;

                /// The only column that requires us to hold a shared lock is data_paths as rename might alter them (on ordinary tables)
                /// and it's not protected internally by other mutexes
                static const size_t DATA_PATHS_INDEX = 5;
                if (can_expose_metadata && columns_mask[DATA_PATHS_INDEX])
                {
                    lock = table->tryLockForShare(context->getCurrentQueryId(), context->getSettingsRef()[Setting::lock_acquire_timeout]);
                    if (!lock)
                        // Table was dropped while acquiring the lock, skipping table
                        continue;
                }

                ++rows_count;

                size_t src_index = 0;
                size_t res_index = 0;

                if (columns_mask[src_index])
                {
                    res_columns[res_index]->insert(database_name);
                    ++res_index;
                }
                ++src_index;

                if (columns_mask[src_index])
                {
                    res_columns[res_index]->insert(table_name);
                    ++res_index;
                }
                ++src_index;

                if (columns_mask[src_index])
                {
                    res_columns[res_index]->insert(tables_it.uuid());
                    ++res_index;
                }
                ++src_index;

                if (columns_mask[src_index])
                {
                    if (table)
                    {
                        res_columns[res_index]->insert(table->getName());
                        ++res_index;
                    }
                    else
                    {
                        res_columns[res_index]->insertDefault();
                        ++res_index;
                    }
                }
                ++src_index;

                if (columns_mask[src_index])
                {
                    res_columns[res_index]->insert(0u);  // is_temporary
                    ++res_index;
                }
                ++src_index;

                if (columns_mask[src_index])
                {
                    Array table_paths_array;
                    /// `lock` is only acquired above when `table` is non-null.
                    if (can_expose_metadata)
                    {
                        chassert(lock != nullptr);
                        if (auto paths = table->tryGetDataPaths())
                        {
                            table_paths_array.reserve(paths->size());
                            for (const String & path : *paths)
                                table_paths_array.push_back(path);
                        }
                    }
                    res_columns[res_index]->insert(table_paths_array);
                    ++res_index;
                    /// We don't need the lock anymore
                    lock = nullptr;
                }
                ++src_index;

                if (columns_mask[src_index])
                {
                    res_columns[res_index]->insert(database->getObjectMetadataPath(table_name));
                    ++res_index;
                }
                ++src_index;

                if (columns_mask[src_index])
                {
                    res_columns[res_index]->insert(static_cast<UInt64>(database->getObjectMetadataModificationTime(table_name)));
                    ++res_index;
                }
                ++src_index;

                StorageMetadataHandle metadata_snapshot;
                if (can_expose_metadata)
                    metadata_snapshot = table->getInMemoryMetadataPtr(context, false);

                if (columns_mask[src_index])
                {
                    if (metadata_snapshot && table->supportsReplication())
                    {
                        res_columns[res_index]->insert(metadata_snapshot->metadata_version);
                        ++res_index;
                    }
                    else
                    {
                        res_columns[res_index]->insertDefault();
                        ++res_index;
                    }
                }
                ++src_index;

                {
                    Array views_table_name_array;
                    Array views_database_name_array;
                    if (columns_mask[src_index] || columns_mask[src_index + 1])
                    {
                        const auto view_ids = DatabaseCatalog::instance().getDependentViews(StorageID(database_name, table_name));

                        views_table_name_array.reserve(view_ids.size());
                        views_database_name_array.reserve(view_ids.size());
                        for (const auto & view_id : view_ids)
                        {
                            if (!is_dependency_visible(view_id))
                                continue;
                            views_table_name_array.push_back(view_id.table_name);
                            views_database_name_array.push_back(view_id.database_name);
                        }
                    }

                    if (columns_mask[src_index])
                    {
                        res_columns[res_index]->insert(views_database_name_array);
                        ++res_index;
                    }
                    ++src_index;

                    if (columns_mask[src_index])
                    {
                        res_columns[res_index]->insert(views_table_name_array);
                        ++res_index;
                    }
                    ++src_index;
                }

                if (columns_mask[src_index] || columns_mask[src_index + 1] || columns_mask[src_index + 2])
                {
                    /// Skip the catalog query for a null-storage row (unresolvable DataLakeCatalog
                    /// table, or one dropped concurrently with the scan): it re-enters
                    /// `DatabaseDataLake::getCreateTableQueryImpl`, which can throw again and abort
                    /// the whole scan. An inaccessible or null storage renders as empty strings.
                    const RenderedCreateQueryFields fields{
                        .create_table_query = columns_mask[src_index] != 0,
                        .engine_full = columns_mask[src_index + 1] != 0,
                        .as_select = columns_mask[src_index + 2] != 0};

                    auto rendered = can_expose_declared_definition && can_show_create_query
                        ? database->getRenderedCreateTableQuery(table_name, context, fields)
                        : renderCreateQuery(nullptr, RenderOptions{}, fields);

                    /// The dictionary disjunct is decided on the object the iterator captured, while
                    /// the rendering resolves the name again. Emit it only when that one rendering is
                    /// itself a dictionary, as `SHOW CREATE DICTIONARY` requires.
                    if (!can_show_declared_columns && !rendered->is_dictionary)
                        rendered = renderCreateQuery(nullptr, RenderOptions{}, fields);

                    if (columns_mask[src_index])
                    {
                        res_columns[res_index]->insert(rendered->create_table_query);
                        ++res_index;
                    }
                    ++src_index;

                    if (columns_mask[src_index])
                    {
                        res_columns[res_index]->insert(rendered->engine_full);
                        ++res_index;
                    }
                    ++src_index;

                    if (columns_mask[src_index])
                    {
                        res_columns[res_index]->insert(rendered->as_select);
                        ++res_index;
                    }
                    ++src_index;
                }
                else
                    src_index += 3;

                // parameterized view parameters
                if (columns_mask[src_index])
                    fillParametralizedViewData(res_columns, can_expose_metadata && can_show_columns ? table : nullptr, res_index);
                ++src_index;

                auto insert_expression_or_default = [&](const ASTPtr & expression_ptr)
                {
                    if (can_show_columns && expression_ptr)
                    {
                        res_columns[res_index]->insert(format({context, *expression_ptr}));
                        ++res_index;
                    }
                    else
                    {
                        res_columns[res_index]->insertDefault();
                        ++res_index;
                    }
                };

                if (columns_mask[src_index])
                    insert_expression_or_default(metadata_snapshot ? metadata_snapshot->getPartitionKeyAST() : nullptr);
                ++src_index;

                if (columns_mask[src_index])
                    insert_expression_or_default(metadata_snapshot ? metadata_snapshot->getSortingKey().expression_list_ast : nullptr);
                ++src_index;

                if (columns_mask[src_index])
                    insert_expression_or_default(metadata_snapshot ? metadata_snapshot->getPrimaryKey().expression_list_ast : nullptr);
                ++src_index;

                if (columns_mask[src_index])
                    insert_expression_or_default(metadata_snapshot ? metadata_snapshot->getSamplingKeyAST() : nullptr);
                ++src_index;

                if (columns_mask[src_index])
                    insert_expression_or_default(metadata_snapshot ? metadata_snapshot->getUniqueKeyAST() : nullptr);
                ++src_index;

                if (columns_mask[src_index])
                    fillSkippingIndicesTypes(
                        res_columns, can_show_columns ? StorageMetadataPtr(metadata_snapshot) : nullptr, res_index);
                ++src_index;

                if (columns_mask[src_index])
                {
                    auto policy = can_expose_metadata ? table->tryGetStoragePolicy().value_or(nullptr) : nullptr;
                    if (policy)
                    {
                        res_columns[res_index]->insert(policy->getName());
                        ++res_index;
                    }
                    else
                    {
                        res_columns[res_index]->insertDefault();
                        ++res_index;
                    }
                }
                ++src_index;

                if (columns_mask[src_index])
                {
                    try
                    {
                        auto total_rows = table ? table->totalRows(totals_context) : std::nullopt;
                        if (total_rows)
                            res_columns[res_index]->insert(*total_rows);
                        else
                            res_columns[res_index]->insertDefault();
                    }
                    catch (const Exception &)
                    {
                        /// Even if the method throws, it should not prevent querying system.tables.
                        tryLogCurrentException("StorageSystemTables");
                        res_columns[res_index]->insertDefault();
                    }
                    ++res_index;
                }
                ++src_index;

                if (columns_mask[src_index])
                {
                    try
                    {
                        auto total_bytes = table ? table->totalBytes(totals_context) : std::nullopt;
                        if (total_bytes)
                            res_columns[res_index]->insert(*total_bytes);
                        else
                            res_columns[res_index]->insertDefault();
                    }
                    catch (const Exception &)
                    {
                        /// Even if the method throws, it should not prevent querying system.tables.
                        tryLogCurrentException("StorageSystemTables");
                        res_columns[res_index]->insertDefault();
                    }
                    ++res_index;
                }
                ++src_index;

                if (columns_mask[src_index])
                {
                    try
                    {
                        auto total_bytes_uncompressed = can_expose_metadata
                            ? table->totalBytesUncompressed(totals_context->getSettingsRef())
                            : std::nullopt;
                        if (total_bytes_uncompressed)
                            res_columns[res_index]->insert(*total_bytes_uncompressed);
                        else
                            res_columns[res_index]->insertDefault();
                    }
                    catch (const Exception &)
                    {
                        /// Even if the method throws, it should not prevent querying system.tables.
                        tryLogCurrentException("StorageSystemTables");
                        res_columns[res_index]->insertDefault();
                    }
                    ++res_index;
                }
                ++src_index;

                auto table_merge_tree = castStorage<MergeTreeData>(table, DeferredTable::Skip);
                if (columns_mask[src_index])
                {
                    if (table_merge_tree)
                    {
                        res_columns[res_index]->insert(table_merge_tree->getAllPartsCount());
                        ++res_index;
                    }
                    else
                    {
                        res_columns[res_index]->insertDefault();
                        ++res_index;
                    }
                }
                ++src_index;

                if (columns_mask[src_index])
                {
                    if (table_merge_tree)
                    {
                        res_columns[res_index]->insert(table_merge_tree->getActivePartsCount());
                        ++res_index;
                    }
                    else
                    {
                        res_columns[res_index]->insertDefault();
                        ++res_index;
                    }
                }
                ++src_index;

                if (columns_mask[src_index])
                {
                    if (table_merge_tree)
                    {
                        res_columns[res_index]->insert(table_merge_tree->getTotalMarksCount());
                        ++res_index;
                    }
                    else
                    {
                        res_columns[res_index]->insertDefault();
                        ++res_index;
                    }
                }
                ++src_index;

                if (table_merge_tree)
                {
                    MutationCounters mutation_counters;
                    if (columns_mask[src_index] || columns_mask[src_index + 1] || columns_mask[src_index + 2])
                        mutation_counters = table_merge_tree->getMutationCounters();

                    if (columns_mask[src_index])
                    {
                        res_columns[res_index]->insert(mutation_counters.num_data);
                        ++res_index;
                    }
                    ++src_index;
                    if (columns_mask[src_index])
                    {
                        res_columns[res_index]->insert(mutation_counters.num_alter);
                        ++res_index;
                    }
                    ++src_index;
                    if (columns_mask[src_index])
                    {
                        res_columns[res_index]->insert(mutation_counters.num_metadata);
                        ++res_index;
                    }
                    ++src_index;
                }
                else
                {
                    for (size_t i = 0; i < 3; ++i)
                    {
                        if (columns_mask[src_index])
                        {
                            res_columns[res_index]->insertDefault();
                            ++res_index;
                        }
                        ++src_index;
                    }
                }

                // columns_descriptions_cache_size
                if (columns_mask[src_index])
                {
                    if (table_merge_tree)
                    {
                        res_columns[res_index]->insert(table_merge_tree->getColumnsDescriptionsCacheSize());
                        ++res_index;
                    }
                    else
                    {
                        res_columns[res_index]->insertDefault();
                        ++res_index;
                    }
                }
                ++src_index;

                if (columns_mask[src_index])
                {
                    auto lifetime_rows = can_expose_metadata ? table->tryLifetimeRows().value_or(std::nullopt) : std::nullopt;
                    if (lifetime_rows)
                    {
                        res_columns[res_index]->insert(*lifetime_rows);
                        ++res_index;
                    }
                    else
                    {
                        res_columns[res_index]->insertDefault();
                        ++res_index;
                    }
                }
                ++src_index;

                if (columns_mask[src_index])
                {
                    auto lifetime_bytes = can_expose_metadata ? table->tryLifetimeBytes().value_or(std::nullopt) : std::nullopt;
                    if (lifetime_bytes)
                    {
                        res_columns[res_index]->insert(*lifetime_bytes);
                        ++res_index;
                    }
                    else
                    {
                        res_columns[res_index]->insertDefault();
                        ++res_index;
                    }
                }
                ++src_index;

                if (columns_mask[src_index])
                {
                    if (metadata_snapshot)
                    {
                        res_columns[res_index]->insert(metadata_snapshot->comment);
                        ++res_index;
                    }
                    else
                    {
                        res_columns[res_index]->insertDefault();
                        ++res_index;
                    }
                }
                ++src_index;

                if (columns_mask[src_index])
                {
                    if (table)
                    {
                        res_columns[res_index]->insert(table->storesDataOnDisk());
                        ++res_index;
                    }
                    else
                    {
                        res_columns[res_index]->insertDefault();
                        ++res_index;
                    }
                }
                ++src_index;

                if (columns_mask[src_index] || columns_mask[src_index + 1] || columns_mask[src_index + 2] || columns_mask[src_index + 3])
                {
                    auto dependencies = DatabaseCatalog::instance().getLoadingDependencies(StorageID{database_name, table_name});
                    auto dependents = DatabaseCatalog::instance().getLoadingDependents(StorageID{database_name, table_name});

                    Array dependencies_databases;
                    Array dependencies_tables;
                    dependencies_databases.reserve(dependencies.size());
                    dependencies_tables.reserve(dependencies.size());
                    for (const auto & dependency : dependencies)
                    {
                        if (!is_dependency_visible(dependency))
                            continue;
                        dependencies_databases.push_back(dependency.database_name);
                        dependencies_tables.push_back(dependency.table_name);
                    }

                    Array dependents_databases;
                    Array dependents_tables;
                    dependents_databases.reserve(dependents.size());
                    dependents_tables.reserve(dependents.size());
                    for (const auto & dependent : dependents)
                    {
                        if (!is_dependency_visible(dependent))
                            continue;
                        dependents_databases.push_back(dependent.database_name);
                        dependents_tables.push_back(dependent.table_name);
                    }

                    if (columns_mask[src_index])
                    {
                        res_columns[res_index]->insert(dependencies_databases);
                        ++res_index;
                    }
                    ++src_index;
                    if (columns_mask[src_index])
                    {
                        res_columns[res_index]->insert(dependencies_tables);
                        ++res_index;
                    }
                    ++src_index;

                    if (columns_mask[src_index])
                    {
                        res_columns[res_index]->insert(dependents_databases);
                        ++res_index;
                    }
                    ++src_index;
                    if (columns_mask[src_index])
                    {
                        res_columns[res_index]->insert(dependents_tables);
                        ++res_index;
                    }
                    ++src_index;
                }
                else
                {
                    src_index += 4;
                }

                if (columns_mask[src_index] || columns_mask[src_index + 1])
                {
                    String target_database;
                    String target_table;
                    if (auto * mv = table ? dynamic_cast<StorageMaterializedView *>(table.get()) : nullptr)
                    {
                        const auto target_id = mv->getTargetTableId();
                        if (is_dependency_visible(target_id))
                        {
                            target_database = target_id.database_name;
                            target_table = target_id.table_name;
                        }
                    }
                    if (columns_mask[src_index])
                    {
                        res_columns[res_index]->insert(target_database);
                        ++res_index;
                    }
                    ++src_index;
                    if (columns_mask[src_index])
                    {
                        res_columns[res_index]->insert(target_table);
                        ++res_index;
                    }
                    ++src_index;
                }
                else
                {
                    src_index += 2;
                }

                if (columns_mask[src_index])
                {
                    const String owner_table = tryGetOwnerTable(database, table_name, context);
                    if (!owner_table.empty() && is_dependency_visible(StorageID{database_name, owner_table}))
                    {
                        res_columns[res_index]->insert(owner_table);
                        ++res_index;
                    }
                    else
                    {
                        res_columns[res_index]->insertDefault();
                        ++res_index;
                    }
                }
                ++src_index;

                if (columns_mask[src_index])
                {
                    if (metadata_snapshot && metadata_snapshot->sql_security_type == SQLSecurityType::DEFINER)
                    {
                        res_columns[res_index]->insert(*metadata_snapshot->definer);
                        ++res_index;
                    }
                    else
                    {
                        res_columns[res_index]->insertDefault();
                        ++res_index;
                    }
                }
                ++src_index;

                if (columns_mask[src_index])
                {
                    std::optional<UInt128> modification_hash;
                    try
                    {
                        /// Fail closed for every non-`INVOKER` view this row's hash reaches, including
                        /// through a wrapper engine (`Merge`, the local shard of `Distributed`), whose
                        /// own storage is not a view, and require `SELECT` on every column of each table
                        /// it covers - see `ModificationHashIntrospectionScope` and
                        /// `canComputeModificationHash`.
                        ModificationHashIntrospectionScope introspection_scope;

                        /// `getModificationHash` can perform credentialed I/O for external engines (`URL`,
                        /// object storage, `Distributed`). A `system.tables` row only requires `SHOW TABLES`,
                        /// so a user who can see the row but has no `SELECT` on the table must not be able to
                        /// trigger those probes through this column. And the hash covers the whole table, so
                        /// `SELECT` on some columns only would let a user poll it for changes to the columns
                        /// they cannot read. Require `SELECT` on the whole table; otherwise leave the value NULL.
                        bool can_read = table && metadata_snapshot
                            && canComputeModificationHash(context, database_name, table_name, metadata_snapshot->getColumns());
                        /// A non-trivial `SELECT` row policy hides some rows of the table from the caller, but
                        /// the hash covers the whole table, so it would reveal changes to filtered-out rows
                        /// while the caller's visible result stays the same. Fail closed, matching
                        /// `computeTableModificationHashForConsistency`, which applies the same check to every
                        /// table reached through a wrapper engine or a view.
                        if (can_read)
                        {
                            if (auto row_policy_filter = context->getRowPolicyFilter(database_name, table_name, RowPolicyFilterType::SELECT_FILTER);
                                row_policy_filter && !row_policy_filter->isAlwaysTrue())
                                can_read = false;
                        }
                        if (can_read)
                        {
                            /// A `SQL SECURITY DEFINER` / `NONE` view reads its stored SELECT under an
                            /// effective context rather than the caller's. Its modification hash consequently
                            /// tracks source tables the caller may not be allowed to read, which would expose
                            /// source-table churn through `system.tables`. Do not recurse through such a view
                            /// from this introspection path. Query-cache and refresh consistency still use the
                            /// effective context because they need to describe the rows that the view actually
                            /// returns.
                            bool is_non_invoker_view = typeid_cast<const StorageView *>(table.get())
                                && metadata_snapshot->sql_security_type
                                && *metadata_snapshot->sql_security_type != SQLSecurityType::INVOKER;

                            /// Refresh lazily applied external metadata before hashing, so that the value
                            /// shown here does not change after the table's first ordinary read merely
                            /// because that read performed the update (see
                            /// `getModificationHashWithRefreshedMetadata`).
                            if (!is_non_invoker_view)
                                modification_hash = getModificationHashWithRefreshedMetadata(table, context);
                        }
                    }
                    catch (const Exception &)
                    {
                        /// Even if the method throws, it should not prevent querying system.tables.
                        tryLogCurrentException("StorageSystemTables");
                    }

                    if (modification_hash)
                        res_columns[res_index]->insert(*modification_hash);
                    else
                        res_columns[res_index]->insertDefault();
                    ++res_index;
                }
                ++src_index;
#if CLICKHOUSE_CLOUD
                if (columns_mask[src_index])
                {
                    /// Settings can name columns, so like `engine_full` the overrides need `SHOW COLUMNS`.
                    SettingsChanges overrides;
                    if (can_show_columns && table && table->supportsLocalGroupSettings() && SharedDatabaseCatalog::initialized())
                        overrides = SharedDatabaseCatalog::instance().getLocalGroupSettings(tables_it.uuid());

                    if (overrides.empty())
                    {
                        res_columns[res_index]->insertDefault();
                        ++res_index;
                    }
                    else
                    {
                        /// The stored string keeps secrets as is, so re-format it through the secret-hiding path.
                        auto set_query = make_intrusive<ASTSetQuery>();
                        set_query->is_standalone = false;
                        set_query->changes = std::move(overrides);
                        res_columns[res_index]->insert(format({context, *set_query}));
                        ++res_index;
                    }
                }
                ++src_index;
#endif
            }
        }
        UInt64 num_rows = res_columns.at(0)->size();
        return Chunk(std::move(res_columns), num_rows);
    }
private:
    std::vector<UInt8> columns_mask;
    UInt64 max_block_size;
    DatabaseTablesCursor databases_cursor;
    NameSet tables;
    ContextPtr context;
    ContextMutablePtr totals_context;
    bool done = false;
    TablesFilter tables_filter;
};

class ReadFromSystemTables : public SourceStepWithFilter
{
public:
    [[nodiscard]] std::string getName() const override { return "ReadFromSystemTables"; }
    void initializePipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings &) override;

    ReadFromSystemTables(
        const Names & column_names_,
        const SelectQueryInfo & query_info_,
        const StorageSnapshotPtr & storage_snapshot_,
        const ContextPtr & context_,
        Block sample_block,
        std::vector<UInt8> columns_mask_,
        size_t max_block_size_)
        : SourceStepWithFilter(
            std::make_shared<const Block>(std::move(sample_block)),
            column_names_,
            query_info_,
            storage_snapshot_,
            context_)
        , columns_mask(std::move(columns_mask_))
        , max_block_size(max_block_size_)
    {
    }

    void applyFilters(ActionDAGNodes added_filter_nodes) override;

private:
    std::vector<UInt8> columns_mask;
    size_t max_block_size;

    ColumnPtr filtered_databases_column;
    ColumnPtr filtered_tables_column;
    TablesFilter tables_filter;
};

void StorageSystemTables::readImpl(
    QueryPlan & query_plan,
    const Names & column_names,
    const StorageSnapshotPtr & storage_snapshot,
    SelectQueryInfo & query_info,
    ContextPtr context,
    QueryProcessingStage::Enum /*processed_stage*/,
    const size_t max_block_size,
    const size_t /*num_streams*/)
{
    storage_snapshot->check(column_names);
    Block sample_block = storage_snapshot->metadata->getSampleBlock();

    auto [columns_mask, res_block] = getQueriedColumnsMaskAndHeader(sample_block, column_names);

    auto reading = std::make_unique<ReadFromSystemTables>(
        column_names, query_info, storage_snapshot, context, std::move(res_block), std::move(columns_mask), max_block_size);

    query_plan.addStep(std::move(reading));
}

void ReadFromSystemTables::applyFilters(ActionDAGNodes added_filter_nodes)
{
    SourceStepWithFilter::applyFilters(std::move(added_filter_nodes));

    const ActionsDAG::Node * predicate = nullptr;
    if (filter_actions_dag)
        predicate = filter_actions_dag->getOutputs().at(0);

    /// Extract what the query asks of `name`, so a database enumerates only what it has to:
    /// a DataLake catalog fetches just the relevant namespaces instead of the whole catalog,
    /// and every other database skips the names the query cannot ask for.
    tables_filter = extractTablesFilter(predicate, "name", context);

    filtered_databases_column = detail::getFilteredDatabases(predicate, context);
    filtered_tables_column = detail::getFilteredTables(predicate, filtered_databases_column, context, false, tables_filter);
}

void ReadFromSystemTables::initializePipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings &)
{
    Pipe pipe(std::make_shared<TablesBlockSource>(
        std::move(columns_mask), getOutputHeader(), max_block_size, std::move(filtered_databases_column), std::move(filtered_tables_column), context, std::move(tables_filter)));
    pipeline.init(std::move(pipe));
}

}

/// Register the source file of this system table for `system.documentation`.
namespace DB { REGISTER_SYSTEM_TABLE_SOURCE(StorageSystemTables) }
