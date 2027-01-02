#include <Storages/System/StorageSystemConstraints.h>
#include <Storages/System/DatabaseTablesCursor.h>
#include <Storages/System/SystemTableSourceRegistry.h>
#include <Access/ContextAccess.h>
#include <Columns/ColumnString.h>
#include <DataTypes/DataTypeEnum.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeString.h>
#include <Databases/IDatabase.h>
#include <Storages/VirtualColumnUtils.h>
#include <Storages/StorageAlias.h>
#include <Storages/System/extractTablesFilter.h>
#include <Storages/System/getQueriedColumnsMaskAndHeader.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Parsers/ASTConstraintDeclaration.h>
#include <Processors/ISource.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <Processors/QueryPlan/SourceStepWithFilter.h>
#include <QueryPipeline/Pipe.h>
#include <QueryPipeline/QueryPipelineBuilder.h>


namespace DB
{

StorageSystemConstraints::StorageSystemConstraints(const StorageID & table_id_)
    : StorageWithCommonVirtualColumns(table_id_)
{
    auto constraint_type_datatype = make_intrusive<DataTypeEnum8>(
        DataTypeEnum8::Values
        {
            {"CHECK",  static_cast<Int8>(ASTConstraintDeclaration::Type::CHECK)},
            {"ASSUME", static_cast<Int8>(ASTConstraintDeclaration::Type::ASSUME)},
        }
    );

    StorageInMemoryMetadata storage_metadata;
    storage_metadata.setColumns(ColumnsDescription({
        {"database", make_intrusive<DataTypeString>(), "Database name."},
        {"table", make_intrusive<DataTypeString>(), "Table name."},
        {"name", make_intrusive<DataTypeString>(), "Constraint name."},
        {"type", std::move(constraint_type_datatype), "Constraint type."},
        {"expression", make_intrusive<DataTypeString>(), "Constraint expression."},
    }));
    storage_metadata.setVirtuals(createVirtuals());
    setInMemoryMetadata(storage_metadata);
}

VirtualColumnsDescription StorageSystemConstraints::createVirtuals()
{
    VirtualColumnsDescription desc;
    desc.addEphemeral("_table", make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>()), "", VirtualsMaterializationPlace::Plan);
    desc.addEphemeral("_database", make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>()), "", VirtualsMaterializationPlace::Plan);
    return desc;
}

class ConstraintsSource : public ISource
{
public:
    ConstraintsSource(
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
    {
    }

    String getName() const override { return "Constraints"; }

protected:
    Chunk generate() override
    {
        MutableColumns res_columns = getPort().getHeader().cloneEmptyColumns();

        const auto access = context->getAccess();
        const bool check_access_for_databases = !access->isGranted(AccessType::SHOW_TABLES);
        const bool check_access_for_columns = !access->isGranted(AccessType::SHOW_COLUMNS);

        size_t rows_count = 0;

        auto add_constraints = [&](const String & db_name, const String & tbl_name, const StoragePtr & table, bool is_temporary)
        {
            /// The target of an alias is not resolved, not even for the access check, when it is in a database
            /// that the query asked not to contact.
            if (const auto * alias = table->as<StorageAlias>();
                alias
                && (alias->isTargetHiddenFromSystemTables(context)
                    || !alias->isTargetTableGranted(context, AccessType::SHOW_TABLES, {})))
                return;

            const auto metadata_snapshot = table->getInMemoryMetadataPtr(context, false);
            if (!metadata_snapshot)
                return;
            const auto & constraints = metadata_snapshot->getConstraints();
            if (constraints.empty())
                return;

            /// A constraint's expression names the table's columns, so it needs `SHOW COLUMNS`, as `DESCRIBE` does.
            /// The session owns its temporary tables, so only an `Alias` target is checked for them.
            const auto * table_alias = table->as<StorageAlias>();
            const bool can_show_columns = !check_access_for_columns
                || ((is_temporary || access->isGranted(AccessType::SHOW_COLUMNS, db_name, tbl_name))
                    && (!table_alias || table_alias->isTargetTableGranted(context, AccessType::SHOW_COLUMNS, {})));

            for (const auto & constraint_ast : constraints.getConstraints())
            {
                const auto * decl = constraint_ast->as<ASTConstraintDeclaration>();
                if (!decl)
                    continue;

                ++rows_count;

                size_t src_index = 0;
                size_t res_index = 0;

                if (column_mask[src_index])
                {
                    res_columns[res_index]->insert(db_name);
                    ++res_index;
                }
                ++src_index;
                if (column_mask[src_index])
                {
                    res_columns[res_index]->insert(tbl_name);
                    ++res_index;
                }
                ++src_index;
                if (column_mask[src_index])
                {
                    res_columns[res_index]->insert(decl->name);
                    ++res_index;
                }
                ++src_index;
                if (column_mask[src_index])
                {
                    res_columns[res_index]->insert(decl->type);
                    ++res_index;
                }
                ++src_index;
                if (column_mask[src_index])
                {
                    if (can_show_columns)
                    {
                        res_columns[res_index]->insert(decl->expr->formatForLogging());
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
        };

        /// Phase 1: catalog databases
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

                add_constraints(database_name, table_name, table, /* is_temporary */ false);
            }
        }

        /// Phase 2: session temporary tables, once all catalog databases are consumed. Phase 1 only
        /// leaves room here when the cursor is exhausted, so this never runs while databases remain.
        if (rows_count < max_block_size)
        {
            if (!external_tables_initialized)
            {
                external_tables_initialized = true;
                if (context->hasSessionContext())
                    external_tables = context->getSessionContext()->getExternalTables();
                external_tables_it = external_tables.begin();
            }

            for (; rows_count < max_block_size && external_tables_it != external_tables.end(); ++external_tables_it)
            {
                if (table_name_filter && !table_name_filter(external_tables_it->first))
                    continue;
                add_constraints("", external_tables_it->first, external_tables_it->second, /* is_temporary */ true);
            }
        }

        if (rows_count == 0)
            return {};

        return Chunk(std::move(res_columns), rows_count);
    }

private:
    std::vector<UInt8> column_mask;
    UInt64 max_block_size;
    DatabaseTablesCursor databases_cursor;
    ContextPtr context;
    IDatabase::FilterByNameFunction table_name_filter;
    Tables external_tables;
    Tables::const_iterator external_tables_it;
    bool external_tables_initialized = false;
};

class ReadFromSystemConstraints : public SourceStepWithFilter
{
public:
    std::string getName() const override { return "ReadFromSystemConstraints"; }
    void initializePipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings &) override;

    ReadFromSystemConstraints(
        const Names & column_names_,
        const SelectQueryInfo & query_info_,
        const StorageSnapshotPtr & storage_snapshot_,
        const ContextPtr & context_,
        Block sample_block,
        std::shared_ptr<StorageSystemConstraints> storage_,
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
    std::shared_ptr<StorageSystemConstraints> storage;
    std::vector<UInt8> columns_mask;
    const size_t max_block_size;
    ExpressionActionsPtr virtual_columns_filter;
    IDatabase::FilterByNameFunction database_name_filter;
    IDatabase::FilterByNameFunction table_name_filter;
};

void ReadFromSystemConstraints::applyFilters(ActionDAGNodes added_filter_nodes)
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

void StorageSystemConstraints::readImpl(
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

    auto this_ptr = std::static_pointer_cast<StorageSystemConstraints>(shared_from_this());

    auto reading = std::make_unique<ReadFromSystemConstraints>(
        column_names, query_info, storage_snapshot,
        std::move(context), std::move(header), std::move(this_ptr), std::move(columns_mask), max_block_size);

    query_plan.addStep(std::move(reading));
}

void ReadFromSystemConstraints::initializePipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings &)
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

    Block block { ColumnWithTypeAndName(std::move(column), make_intrusive<DataTypeString>(), "database") };
    if (virtual_columns_filter)
        VirtualColumnUtils::filterBlockWithExpression(virtual_columns_filter, block);

    ColumnPtr & filtered_databases = block.getByPosition(0).column;
    pipeline.init(Pipe(std::make_shared<ConstraintsSource>(
        std::move(columns_mask), getOutputHeader(), max_block_size, std::move(filtered_databases), context, std::move(table_name_filter))));
}

}

/// Register the source file of this system table for `system.documentation`.
namespace DB { REGISTER_SYSTEM_TABLE_SOURCE(StorageSystemConstraints) }
