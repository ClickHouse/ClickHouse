#include <Storages/System/StorageSystemDataSkippingIndices.h>
#include <Storages/System/DatabaseTablesCursor.h>
#include <Storages/System/SystemTableSourceRegistry.h>
#include <Access/ContextAccess.h>
#include <Columns/ColumnString.h>
#include <DataTypes/DataTypeEnum.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesNumber.h>
#include <Databases/IDatabase.h>
#include <Storages/VirtualColumnUtils.h>
#include <Storages/StorageAlias.h>
#include <Storages/System/extractTablesFilter.h>
#include <Storages/System/getQueriedColumnsMaskAndHeader.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Parsers/ASTIndexDeclaration.h>
#include <Parsers/ASTFunction.h>
#include <Processors/ISource.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <Processors/QueryPlan/SourceStepWithFilter.h>
#include <QueryPipeline/Pipe.h>
#include <QueryPipeline/QueryPipelineBuilder.h>


namespace DB
{
StorageSystemDataSkippingIndices::StorageSystemDataSkippingIndices(const StorageID & table_id_)
    : StorageWithCommonVirtualColumns(table_id_)
{
    auto creation_datatype = make_intrusive<DataTypeEnum8>(
        DataTypeEnum8::Values
        {
            {"Explicit", static_cast<Int8>(0)},
            {"Implicit", static_cast<Int8>(1)},
        });

    StorageInMemoryMetadata storage_metadata;
    storage_metadata.setColumns(ColumnsDescription(
        {
            { "database", make_intrusive<DataTypeString>(), "Database name."},
            { "table", make_intrusive<DataTypeString>(), "Table name."},
            { "name", make_intrusive<DataTypeString>(), "Index name."},
            { "type", make_intrusive<DataTypeString>(), "Index type."},
            { "type_full", make_intrusive<DataTypeString>(), "Index type expression from create statement."},
            { "expr", make_intrusive<DataTypeString>(), "Expression for the index calculation."},
            { "creation", creation_datatype, "Whether the index was created implicitly (via add_minmax_index_for_numeric_columns or similar)"},
            { "granularity", make_intrusive<DataTypeUInt64>(), "The number of granules in the block."},
            { "data_compressed_bytes", make_intrusive<DataTypeUInt64>(), "The size of compressed data, in bytes."},
            { "data_uncompressed_bytes", make_intrusive<DataTypeUInt64>(), "The size of decompressed data, in bytes."},
            { "marks_bytes", make_intrusive<DataTypeUInt64>(), "The size of marks, in bytes."},
        }));
    storage_metadata.setVirtuals(createVirtuals());
    setInMemoryMetadata(storage_metadata);
}

VirtualColumnsDescription StorageSystemDataSkippingIndices::createVirtuals()
{
    VirtualColumnsDescription desc;
    desc.addEphemeral("_table", make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>()), "", VirtualsMaterializationPlace::Plan);
    desc.addEphemeral("_database", make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>()), "", VirtualsMaterializationPlace::Plan);
    return desc;
}

class DataSkippingIndicesSource final : public ISource
{
public:
    DataSkippingIndicesSource(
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

    String getName() const override { return "DataSkippingIndices"; }

protected:
    Chunk generate() override
    {
        if (!databases_cursor.advanceToNextDatabase())
            return {};

        MutableColumns res_columns = getPort().getHeader().cloneEmptyColumns();

        const auto access = context->getAccess();
        const bool check_access_for_databases = !access->isGranted(AccessType::SHOW_TABLES);
        const bool check_access_for_columns = !access->isGranted(AccessType::SHOW_COLUMNS);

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
                const auto indices = metadata_snapshot->getSecondaryIndices();

                /// An index's expression and full type name the table's columns, so they need `SHOW COLUMNS`, as `DESCRIBE` does.
                const auto * table_alias = table->as<StorageAlias>();
                const bool can_show_columns = !check_access_for_columns
                    || (access->isGranted(AccessType::SHOW_COLUMNS, database_name, table_name)
                        && (!table_alias || table_alias->isTargetTableGranted(context, AccessType::SHOW_COLUMNS, {})));

                const auto secondary_index_sizes = table->getSecondaryIndexSizes();
                for (const auto & index : indices)
                {
                    /// The name of an implicitly created index is derived from its column's name.
                    if (!can_show_columns && index.isImplicitlyCreated())
                        continue;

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
                        res_columns[res_index]->insert(index.name);
                        ++res_index;
                    }
                    ++src_index;
                    // 'type' column
                    if (column_mask[src_index])
                    {
                        res_columns[res_index]->insert(index.type);
                        ++res_index;
                    }
                    ++src_index;
                    // 'type_full' column
                    if (column_mask[src_index])
                    {
                        auto * expression = index.definition_ast->as<ASTIndexDeclaration>();
                        auto index_type = expression ? expression->getType() : nullptr;
                        if (can_show_columns && index_type)
                        {
                            res_columns[res_index]->insert(index_type->formatForLogging());
                            ++res_index;
                        }
                        else
                        {
                            res_columns[res_index]->insertDefault();
                            ++res_index;
                        }
                    }
                    ++src_index;
                    // 'expr' column
                    if (column_mask[src_index])
                    {
                        if (auto expression = index.expression_list_ast; can_show_columns && expression)
                        {
                            res_columns[res_index]->insert(expression->formatForLogging());
                            ++res_index;
                        }
                        else
                        {
                            res_columns[res_index]->insertDefault();
                            ++res_index;
                        }
                    }
                    ++src_index;

                    /// 'creation' column
                    if (column_mask[src_index])
                    {
                        res_columns[res_index]->insert(index.is_implicitly_created);
                        ++res_index;
                    }
                    ++src_index;

                    // 'granularity' column
                    if (column_mask[src_index])
                    {
                        res_columns[res_index]->insert(index.granularity);
                        ++res_index;
                    }
                    ++src_index;

                    auto secondary_index_size = secondary_index_sizes.find(index.name);

                    // 'compressed bytes' column
                    if (column_mask[src_index])
                    {
                        if (secondary_index_size != secondary_index_sizes.end())
                        {
                            res_columns[res_index]->insert(secondary_index_size->second.data_compressed);
                            ++res_index;
                        }
                        else
                        {
                            res_columns[res_index]->insertDefault();
                            ++res_index;
                        }
                    }
                    ++src_index;

                    // 'uncompressed bytes' column
                    if (column_mask[src_index])
                    {
                        if (secondary_index_size != secondary_index_sizes.end())
                        {
                            res_columns[res_index]->insert(secondary_index_size->second.data_uncompressed);
                            ++res_index;
                        }
                        else
                        {
                            res_columns[res_index]->insertDefault();
                            ++res_index;
                        }
                    }
                    ++src_index;

                    /// 'marks_bytes' column
                    if (column_mask[src_index])
                    {
                        if (secondary_index_size != secondary_index_sizes.end())
                        {
                            res_columns[res_index]->insert(secondary_index_size->second.marks);
                            ++res_index;
                        }
                        else
                        {
                            res_columns[res_index]->insertDefault();
                            ++res_index;
                        }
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

class ReadFromSystemDataSkippingIndices : public SourceStepWithFilter
{
public:
    std::string getName() const override { return "ReadFromSystemDataSkippingIndices"; }
    void initializePipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings &) override;

    ReadFromSystemDataSkippingIndices(
        const Names & column_names_,
        const SelectQueryInfo & query_info_,
        const StorageSnapshotPtr & storage_snapshot_,
        const ContextPtr & context_,
        Block sample_block,
        std::shared_ptr<StorageSystemDataSkippingIndices> storage_,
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
    std::shared_ptr<StorageSystemDataSkippingIndices> storage;
    std::vector<UInt8> columns_mask;
    const size_t max_block_size;
    ExpressionActionsPtr virtual_columns_filter;
    IDatabase::FilterByNameFunction database_name_filter;
    IDatabase::FilterByNameFunction table_name_filter;
};

void ReadFromSystemDataSkippingIndices::applyFilters(ActionDAGNodes added_filter_nodes)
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

void StorageSystemDataSkippingIndices::readImpl(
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

    auto this_ptr = std::static_pointer_cast<StorageSystemDataSkippingIndices>(shared_from_this());

    auto reading = std::make_unique<ReadFromSystemDataSkippingIndices>(
        column_names, query_info, storage_snapshot,
        std::move(context), std::move(header), std::move(this_ptr), std::move(columns_mask), max_block_size);

    query_plan.addStep(std::move(reading));
}

void ReadFromSystemDataSkippingIndices::initializePipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings &)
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
    pipeline.init(Pipe(std::make_shared<DataSkippingIndicesSource>(
        std::move(columns_mask), getOutputHeader(), max_block_size, std::move(filtered_databases), context, std::move(table_name_filter))));
}

}

/// Register the source file of this system table for `system.documentation`.
namespace DB { REGISTER_SYSTEM_TABLE_SOURCE(StorageSystemDataSkippingIndices) }
