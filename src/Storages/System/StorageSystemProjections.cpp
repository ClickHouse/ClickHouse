#include <Access/ContextAccess.h>
#include <Columns/ColumnString.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeEnum.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesNumber.h>
#include <Databases/IDatabase.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/ProcessList.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIndexDeclaration.h>
#include <Parsers/ASTProjectionDeclaration.h>
#include <Parsers/ASTSetQuery.h>
#include <Processors/ISource.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <Processors/QueryPlan/SourceStepWithFilter.h>
#include <QueryPipeline/Pipe.h>
#include <QueryPipeline/QueryPipelineBuilder.h>
#include <Storages/MergeTree/MergeTreeData.h>
#include <Storages/StorageAlias.h>
#include <Storages/StorageProxy.h>
#include <Storages/System/DatabaseTablesCursor.h>
#include <Storages/System/StorageSystemPartsBase.h>
#include <Storages/System/StorageSystemProjections.h>
#include <Storages/System/SystemTableSourceRegistry.h>
#include <Storages/System/extractTablesFilter.h>
#include <Storages/System/getQueriedColumnsMaskAndHeader.h>
#include <Storages/VirtualColumnUtils.h>


namespace DB
{
StorageSystemProjections::StorageSystemProjections(const StorageID & table_id_)
    : StorageWithCommonVirtualColumns(table_id_)
{
    auto projection_type_datatype = make_intrusive<DataTypeEnum8>(
        DataTypeEnum8::Values
        {
            {"Normal",       static_cast<UInt8>(ProjectionDescription::Type::Normal)},
            {"Aggregate",    static_cast<UInt8>(ProjectionDescription::Type::Aggregate)}
        }
    );

    StorageInMemoryMetadata storage_metadata;
    storage_metadata.setColumns(ColumnsDescription({
        {"database", make_intrusive<DataTypeString>(), "Database name."},
        {"table", make_intrusive<DataTypeString>(), "Table name."},
        {"name", make_intrusive<DataTypeString>(), "Projection name."},
        {"type", std::move(projection_type_datatype), "Projection type."},
        {"total_rows", make_intrusive<DataTypeUInt64>(), "Total number of rows."},
        {"data_compressed_bytes", make_intrusive<DataTypeUInt64>(), "The size of compressed data, in bytes."},
        {"data_uncompressed_bytes", make_intrusive<DataTypeUInt64>(), "The size of decompressed data, in bytes."},
        {"sorting_key", make_intrusive<DataTypeArray>(make_intrusive<DataTypeString>()), "Projection sorting key."},
        {"query", make_intrusive<DataTypeString>(), "Projection query."},
        {"settings",
         make_intrusive<DataTypeMap>(make_intrusive<DataTypeString>(), make_intrusive<DataTypeString>()),
         "Projection settings."},
    }));
    storage_metadata.setVirtuals(createVirtuals());
    setInMemoryMetadata(storage_metadata);
}

VirtualColumnsDescription StorageSystemProjections::createVirtuals()
{
    VirtualColumnsDescription desc;
    desc.addEphemeral("_table", make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>()), "", VirtualsMaterializationPlace::Plan);
    desc.addEphemeral("_database", make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>()), "", VirtualsMaterializationPlace::Plan);
    return desc;
}

class ProjectionsSource final : public ISource
{
public:
    ProjectionsSource(
        std::vector<UInt8> columns_mask_,
        SharedHeader header,
        UInt64 max_block_size_,
        ColumnPtr databases_,
        ContextPtr context_,
        IDatabase::FilterByNameFunction table_name_filter_)
        : ISource(std::move(header))
        , column_mask(std::move(columns_mask_))
        , max_block_size(max_block_size_)
        , databases_cursor(std::move(databases_))
        , context(Context::createCopy(context_))
        , table_name_filter(std::move(table_name_filter_))
    {}

    String getName() const override { return "Projections"; }

protected:
    Chunk generate() override
    {
        if (!databases_cursor.advanceToNextDatabase())
            return {};

        MutableColumns res_columns = getPort().getHeader().cloneEmptyColumns();

        const auto access = context->getAccess();
        const bool check_access_for_databases = !access->isGranted(AccessType::SHOW_TABLES);
        const bool check_access_for_columns = !access->isGranted(AccessType::SHOW_COLUMNS);

        /// Positions of `total_rows`, `data_compressed_bytes` and `data_uncompressed_bytes` in the table structure.
        const bool need_projection_sizes = column_mask[4] || column_mask[5] || column_mask[6];

        /// Collecting the parts for the size columns can take long on a large catalog, so stop it on cancellation or the time limit,
        /// as `system.parts` does. `checkTimeLimit` throws in the 'throw' overflow mode and returns false in the 'break' mode,
        /// where the query finishes without the rows of this chunk, because they may be built from a partial snapshot.
        const QueryStatusPtr query_status = context->getProcessListElement();
        const auto time_limit_exceeded = [&query_status] { return query_status && !query_status->checkTimeLimit(); };
        std::function<bool()> need_stop;
        if (query_status)
            need_stop = time_limit_exceeded;

        size_t rows_count = 0;
        while (rows_count < max_block_size)
        {
            if (!databases_cursor.advanceToNextDatabase())
                break;

            const String & database_name = databases_cursor.getDatabaseName();

            if (!databases_cursor.hasTablesIterator())
                databases_cursor.setTablesIterator(
                    databases_cursor.getDatabase()->getTablesIterator(context, table_name_filter, /* skip_not_loaded */ false));

            const bool check_access_for_tables = check_access_for_databases && !access->isGranted(AccessType::SHOW_TABLES, database_name);

            auto & tables_it = databases_cursor.getTablesIterator();
            for (; rows_count < max_block_size && tables_it.isValid(); tables_it.next())
            {
                auto table_name = tables_it.name();
                if (check_access_for_tables && !access->isGranted(AccessType::SHOW_TABLES, database_name, table_name))
                    continue;

                const auto table = tables_it.table();
                if (!table)
                    continue;

                /// The target of an alias is not resolved, not even for the access check, when it is in a database
                /// that the query asked not to contact.
                if (const auto * alias = table->as<StorageAlias>();
                    alias
                    && (alias->isTargetHiddenFromSystemTables(context)
                        || !alias->isTargetTableGranted(context, AccessType::SHOW_TABLES, {})))
                    continue;

                const auto metadata_snapshot = table->getInMemoryMetadataPtr(context, false);
                if (!metadata_snapshot)
                    continue;
                const auto & projections = metadata_snapshot->getProjections();

                /// The sorting key and the query name the table's columns, so they need `SHOW COLUMNS`, as `DESCRIBE` does.
                const auto * table_alias = table->as<StorageAlias>();
                const bool can_show_columns = !check_access_for_columns
                    || (access->isGranted(AccessType::SHOW_COLUMNS, database_name, table_name)
                        && (!table_alias || table_alias->isTargetTableGranted(context, AccessType::SHOW_COLUMNS, {})));

                /// A part references its storage, also in its destructor, so the storage must outlive `parts`.
                /// For an `Alias` nothing else here holds the target, so keep it in `parts_storage`, declared before `parts`.
                std::shared_ptr<const MergeTreeData> parts_storage;
                /// Collecting the parts is only needed for the size columns, and only when there is a projection to report.
                MergeTreeData::DataPartsVector parts;
                if (need_projection_sizes && !projections.empty())
                {
                    /// An `Alias` reports the projections of the table at the end of its chain, so read the parts from there.
                    StoragePtr data_table = table;
                    if (const auto * alias = table->as<StorageAlias>())
                    {
                        const auto chain = alias->getTargetChain();
                        data_table = DatabaseCatalog::instance().tryGetTable(StorageID(chain.back().first, chain.back().second), context);
                    }

                    /// `StorageAlias::isMergeTree` forwards to its target, so check the actual type.
                    /// The end of a cyclic chain is an `Alias` and is skipped here, as is a table not loaded yet.
                    parts_storage = castStorage<const MergeTreeData>(data_table, DeferredTable::Skip);
                    if (parts_storage)
                        parts = parts_storage->getDataPartsVectorForInternalUsage(
                            {MergeTreeData::DataPartState::Active}, {MergeTreeData::DataPartKind::Regular}, nullptr, need_stop);

                    /// The snapshot may have stopped early on the time limit, so do not report sums over a partial snapshot.
                    if (time_limit_exceeded())
                        return {};
                }

                for (const auto & projection : projections)
                {
                    ++rows_count;

                    size_t src_index = 0;
                    size_t res_index = 0;

                    // 'database' column
                    if (column_mask[src_index])
                    {
                        res_columns[res_index]->insert(database_name);
                        ++res_index;
                    }
                    ++src_index;
                    // 'table' column
                    if (column_mask[src_index])
                    {
                        res_columns[res_index]->insert(table_name);
                        ++res_index;
                    }
                    ++src_index;
                    // 'name' column
                    if (column_mask[src_index])
                    {
                        res_columns[res_index]->insert(projection.name);
                        ++res_index;
                    }
                    ++src_index;
                    // 'type' column
                    if (column_mask[src_index])
                    {
                        res_columns[res_index]->insert(projection.type);
                        ++res_index;
                    }
                    ++src_index;

                    size_t total_rows = 0;
                    size_t data_compressed = 0;
                    size_t data_uncompressed = 0;
                    for (const auto & part : parts)
                    {
                        if (time_limit_exceeded())
                            return {};

                        slowDownSystemPartsEnumeration(table_name);

                        const auto & projection_parts = part->getProjectionParts();
                        auto projection_part_it = projection_parts.find(projection.name);
                        if (projection_part_it == projection_parts.end() || !projection_part_it->second)
                            continue;

                        const auto & projection_part = projection_part_it->second;
                        auto column_size = projection_part->getTotalColumnsSize();

                        total_rows += projection_part->rows_count;
                        data_compressed += column_size.data_compressed;
                        data_uncompressed += column_size.data_uncompressed;
                    }

                    // 'total_rows' column
                    if (column_mask[src_index])
                    {
                        res_columns[res_index]->insert(total_rows);
                        ++res_index;
                    }
                    ++src_index;
                    // 'data_compressed_bytes' column
                    if (column_mask[src_index])
                    {
                        res_columns[res_index]->insert(data_compressed);
                        ++res_index;
                    }
                    ++src_index;
                    // 'data_uncompressed_bytes' column
                    if (column_mask[src_index])
                    {
                        res_columns[res_index]->insert(data_uncompressed);
                        ++res_index;
                    }
                    ++src_index;

                    // 'sorting_key' column
                    if (column_mask[src_index])
                    {
                        if (can_show_columns)
                        {
                            auto columns = projection.metadata->getSortingKeyColumns();

                            Array sorting_key;
                            sorting_key.reserve(columns.size());
                            for (const auto & column : columns)
                            {
                                sorting_key.push_back(column);
                            }
                            res_columns[res_index]->insert(sorting_key);
                            ++res_index;
                        }
                        else
                        {
                            res_columns[res_index]->insertDefault();
                            ++res_index;
                        }
                    }
                    ++src_index;
                    // 'query' column
                    if (column_mask[src_index])
                    {
                        if (can_show_columns)
                        {
                            res_columns[res_index]->insert(projection.definition_ast->children.at(0)->formatForLogging());
                            ++res_index;
                        }
                        else
                        {
                            res_columns[res_index]->insertDefault();
                            ++res_index;
                        }
                    }
                    ++src_index;
                    // 'settings' column
                    if (column_mask[src_index])
                    {
                        Map settings_map;
                        const auto & projection_definition = projection.definition_ast->as<ASTProjectionDeclaration &>();
                        if (projection_definition.with_settings)
                        {
                            for (const auto & change : projection_definition.with_settings->changes)
                            {
                                Tuple pair;
                                pair.push_back(change.name);
                                pair.push_back(fieldToString(change.value));
                                settings_map.push_back(std::move(pair));
                            }
                        }
                        res_columns[res_index]->insert(settings_map);
                        ++res_index;
                    }
                    ++src_index;
                }
            }
        }
        return Chunk(std::move(res_columns), rows_count);
    }

private:
    std::vector<UInt8> column_mask;
    UInt64 max_block_size;
    DatabaseTablesCursor databases_cursor;
    ContextPtr context;
    IDatabase::FilterByNameFunction table_name_filter;
};

class ReadFromSystemProjections : public SourceStepWithFilter
{
public:
    std::string getName() const override { return "ReadFromSystemProjections"; }
    void initializePipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings &) override;

    ReadFromSystemProjections(
        const Names & column_names_,
        const SelectQueryInfo & query_info_,
        const StorageSnapshotPtr & storage_snapshot_,
        const ContextPtr & context_,
        Block sample_block,
        std::shared_ptr<StorageSystemProjections> storage_,
        std::vector<UInt8> columns_mask_,
        size_t max_block_size_)
        : SourceStepWithFilter(
            std::make_shared<const Block>(std::move(sample_block)),
            column_names_,
            query_info_,
            storage_snapshot_,
            context_)
        , storage(std::move(storage_))
        , columns_mask(std::move(columns_mask_))
        , max_block_size(max_block_size_)
    {
    }

    void applyFilters(ActionDAGNodes added_filter_nodes) override;

private:
    std::shared_ptr<StorageSystemProjections> storage;
    std::vector<UInt8> columns_mask;
    const size_t max_block_size;
    ExpressionActionsPtr virtual_columns_filter;
    IDatabase::FilterByNameFunction database_name_filter;
    IDatabase::FilterByNameFunction table_name_filter;
};

void ReadFromSystemProjections::applyFilters(ActionDAGNodes added_filter_nodes)
{
    SourceStepWithFilter::applyFilters(std::move(added_filter_nodes));

    if (filter_actions_dag)
    {
        Block block_to_filter
        {
            { ColumnString::create(), make_intrusive<DataTypeString>(), "database" },
        };

        /// A condition on `table` prunes the enumeration the same way the one on `database` does.
        /// It is read before the filter below is built: that build drops the elements of an `IN`
        /// over a subquery, and the extraction needs them (it builds such a set itself, keeping them).
        table_name_filter = extractNameFilter(filter_actions_dag->getOutputs().at(0), "table", context);
        /// The filter below only sees `database`, so it cannot use a condition that names the
        /// database together with the table, such as `(database, table) IN ((db, t))`; the
        /// extraction reads that shape too, and shortlists the databases first.
        database_name_filter = extractNameFilter(filter_actions_dag->getOutputs().at(0), "database", context);

        auto dag = VirtualColumnUtils::splitFilterDagForAllowedInputs(filter_actions_dag->getOutputs().at(0), &block_to_filter, context);
        if (dag)
            virtual_columns_filter = VirtualColumnUtils::buildFilterExpression(std::move(*dag), context);
    }
}

void StorageSystemProjections::readImpl(
    QueryPlan & query_plan,
    const Names & column_names,
    const StorageSnapshotPtr & storage_snapshot,
    SelectQueryInfo & query_info,
    ContextPtr context,
    QueryProcessingStage::Enum /* processed_stage */,
    size_t max_block_size,
    size_t /* num_streams */)
{
    storage_snapshot->check(column_names);
    Block sample_block = storage_snapshot->metadata->getSampleBlock();

    auto [columns_mask, header] = getQueriedColumnsMaskAndHeader(sample_block, column_names);

    auto this_ptr = std::static_pointer_cast<StorageSystemProjections>(shared_from_this());

    auto reading = std::make_unique<ReadFromSystemProjections>(
        column_names, query_info, storage_snapshot,
        std::move(context), std::move(header), std::move(this_ptr), std::move(columns_mask), max_block_size);

    query_plan.addStep(std::move(reading));
}

void ReadFromSystemProjections::initializePipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings &)
{
    MutableColumnPtr column = ColumnString::create();

    const auto access = context->getAccess();
    const bool need_to_check_access_for_databases = !access->isGranted(AccessType::SHOW_DATABASES);
    const auto databases = DatabaseCatalog::instance().getDatabases(GetDatabasesOptions{.with_datalake_catalogs = false});
    for (const auto & [database_name, database] : databases)
    {
        if (database_name == DatabaseCatalog::TEMPORARY_DATABASE)
            continue;
        if (database->isExternal())
            continue;
        if (database_name_filter && !database_name_filter(database_name))
            continue;
        /// Names the user may not SHOW never reach the query's condition.
        if (need_to_check_access_for_databases && !access->isGranted(AccessType::SHOW_DATABASES, database_name))
            continue;
        column->insert(database_name);
    }

    /// Condition on "database" in a query acts like an index.
    Block block { ColumnWithTypeAndName(std::move(column), make_intrusive<DataTypeString>(), "database") };
    if (virtual_columns_filter)
        VirtualColumnUtils::filterBlockWithExpression(virtual_columns_filter, block);

    ColumnPtr & filtered_databases = block.getByPosition(0).column;
    pipeline.init(Pipe(std::make_shared<ProjectionsSource>(
        std::move(columns_mask), getOutputHeader(), max_block_size, std::move(filtered_databases), context, std::move(table_name_filter))));
}

}

/// Register the source file of this system table for `system.documentation`.
namespace DB { REGISTER_SYSTEM_TABLE_SOURCE(StorageSystemProjections) }
