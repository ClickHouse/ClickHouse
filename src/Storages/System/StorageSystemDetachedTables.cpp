#include <Storages/System/StorageSystemDetachedTables.h>
#include <Storages/System/SystemTableSourceRegistry.h>

#include <Access/ContextAccess.h>
#include <Common/Exception.h>
#include <Core/NamesAndTypes.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeUUID.h>
#include <DataTypes/DataTypesNumber.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <Processors/QueryPlan/SourceStepWithFilter.h>
#include <Processors/ISource.h>
#include <QueryPipeline/QueryPipelineBuilder.h>
#include <Storages/ColumnsDescription.h>
#include <Storages/ProjectionsDescription.h>
#include <Storages/StorageInMemoryMetadata.h>
#include <Storages/System/StorageSystemTables.h>
#include <Storages/System/extractTablesFilter.h>
#include <Storages/System/getQueriedColumnsMaskAndHeader.h>
#include <Storages/VirtualColumnUtils.h>

#include <boost/range/adaptor/map.hpp>


namespace DB
{

namespace ErrorCodes
{
    extern const int NOT_IMPLEMENTED;
}

namespace
{

class DetachedTablesBlockSource final : public ISource
{
public:
    DetachedTablesBlockSource(
        std::vector<UInt8> columns_mask_,
        SharedHeader header_,
        UInt64 max_block_size_,
        ColumnPtr databases_,
        ColumnPtr detached_tables_,
        ContextPtr context_)
        : ISource(std::move(header_))
        , columns_mask(std::move(columns_mask_))
        , max_block_size(max_block_size_)
        , databases(std::move(databases_))
        , context(Context::createCopy(context_))
    {
        size_t size = detached_tables_->size();
        detached_tables.reserve(size);
        for (size_t idx = 0; idx < size; ++idx)
        {
            detached_tables.insert(std::string{detached_tables_->getDataAt(idx)});
        }
    }

    String getName() const override { return "DetachedTables"; }

protected:
    Chunk generate() override
    {
        if (done)
            return {};

        MutableColumns result_columns = getPort().getHeader().cloneEmptyColumns();

        const auto access = context->getAccess();
        const bool need_to_check_access_for_databases = !access->isGranted(AccessType::SHOW_TABLES);

        size_t rows_count = 0;
        for (; database_idx < databases->size(); ++database_idx)
        {
            database_name = databases->getDataAt(database_idx);
            database = DatabaseCatalog::instance().tryGetDatabase(database_name);

            if (!database)
                continue;

            const bool need_to_check_access_for_tables
                = need_to_check_access_for_databases && !access->isGranted(AccessType::SHOW_TABLES, database_name);

            if (!detached_tables_it || !detached_tables_it->isValid())
            {
                try
                {
                    /// The names that survived `getFilteredTables` are exactly the ones this
                    /// source can emit, so hand them to the database as the enumeration filter.
                    detached_tables_it = database->getDetachedTablesIterator(
                        context, [this](const String & name) { return detached_tables.contains(name); }, false);
                }
                catch (const Exception & e)
                {
                    if (e.code() == ErrorCodes::NOT_IMPLEMENTED)
                        continue;
                    throw;
                }
            }

            for (; rows_count < max_block_size && detached_tables_it->isValid(); detached_tables_it->next())
            {
                const auto detached_table_name = detached_tables_it->table();

                if (!detached_tables.contains(detached_table_name))
                    continue;

                if (need_to_check_access_for_tables && !access->isGranted(AccessType::SHOW_TABLES, database_name, detached_table_name))
                    continue;

                fillResultColumnsByDetachedTableIterator(result_columns);
                ++rows_count;
            }

             if (rows_count == max_block_size)
             {
                if (!detached_tables_it->isValid())
                    ++database_idx;
                break;
             }
        }

        if (databases->size() == database_idx)
            done = true;

        const UInt64 num_rows = result_columns.at(0)->size();
        return Chunk(std::move(result_columns), num_rows);
    }

private:
    const std::vector<UInt8> columns_mask;
    const UInt64 max_block_size;
    const ColumnPtr databases;
    NameSet detached_tables;
    DatabaseDetachedTablesSnapshotIteratorPtr detached_tables_it;
    ContextPtr context;
    bool done = false;
    DatabasePtr database;
    std::string database_name;
    size_t database_idx{};

    void fillResultColumnsByDetachedTableIterator(MutableColumns & result_columns) const
    {
        size_t src_index = 0;
        size_t res_index = 0;

        if (columns_mask[src_index])
        {
            result_columns[res_index]->insert(detached_tables_it->database());
            ++res_index;
        }
        ++src_index;

        if (columns_mask[src_index])
        {
            result_columns[res_index]->insert(detached_tables_it->table());
            ++res_index;
        }
        ++src_index;


        if (columns_mask[src_index])
        {
            result_columns[res_index]->insert(detached_tables_it->uuid());
            ++res_index;
        }
        ++src_index;

        if (columns_mask[src_index])
        {
            result_columns[res_index]->insert(detached_tables_it->metadataPath());
            ++res_index;
        }
        ++src_index;

        if (columns_mask[src_index])
        {
            result_columns[res_index]->insert(detached_tables_it->isPermanently());
            ++res_index;
        }
        ++src_index;
    }
};

}

class ReadFromSystemDetachedTables : public SourceStepWithFilter
{
public:
    [[nodiscard]] std::string getName() const override { return "ReadFromSystemDetachedTables"; }
    void initializePipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings &) override;

    ReadFromSystemDetachedTables(
        const Names & column_names_,
        const SelectQueryInfo & query_info_,
        const StorageSnapshotPtr & storage_snapshot_,
        const ContextPtr & context_,
        Block sample_block,
        std::vector<UInt8> columns_mask_,
        size_t max_block_size_);

    void applyFilters(ActionDAGNodes added_filter_nodes) override;

private:
    std::vector<UInt8> columns_mask;
    size_t max_block_size;

    ColumnPtr filtered_databases_column;
    ColumnPtr filtered_tables_column;
};

StorageSystemDetachedTables::StorageSystemDetachedTables(const StorageID & table_id_) : StorageWithCommonVirtualColumns(table_id_)
{
    StorageInMemoryMetadata storage_metadata;

    auto description = ColumnsDescription{
        ColumnDescription{"database", make_intrusive<DataTypeString>(), "The name of the database the table is in."},
        ColumnDescription{"table", make_intrusive<DataTypeString>(), "Table name."},
        ColumnDescription{"uuid", make_intrusive<DataTypeUUID>(), "Table uuid (Atomic database)."},
        ColumnDescription{"metadata_path", make_intrusive<DataTypeString>(), "Path to the table metadata in the file system."},
        ColumnDescription{"is_permanently", make_intrusive<DataTypeUInt8>(), "Table was detached permanently."},
    };

    storage_metadata.setColumns(std::move(description));

    storage_metadata.setVirtuals(createVirtuals());
    setInMemoryMetadata(storage_metadata);
}

VirtualColumnsDescription StorageSystemDetachedTables::createVirtuals()
{
    VirtualColumnsDescription desc;
    desc.addEphemeral("_table", make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>()), "", VirtualsMaterializationPlace::Plan);
    desc.addEphemeral("_database", make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>()), "", VirtualsMaterializationPlace::Plan);
    return desc;
}

void StorageSystemDetachedTables::readImpl(
    QueryPlan & query_plan,
    const Names & column_names,
    const StorageSnapshotPtr & storage_snapshot,
    SelectQueryInfo & query_info,
    ContextPtr context,
    QueryProcessingStage::Enum /*processed_stage*/,
    const size_t max_block_size,
    size_t /*num_streams*/)
{
    storage_snapshot->check(column_names);
    auto sample_block = storage_snapshot->metadata->getSampleBlock();

    auto [columns_mask, res_block] = getQueriedColumnsMaskAndHeader(sample_block, column_names);

    auto reading = std::make_unique<ReadFromSystemDetachedTables>(
        column_names, query_info, storage_snapshot, context, std::move(res_block), std::move(columns_mask), max_block_size);

    query_plan.addStep(std::move(reading));
}

ReadFromSystemDetachedTables::ReadFromSystemDetachedTables(
    const Names & column_names_,
    const SelectQueryInfo & query_info_,
    const StorageSnapshotPtr & storage_snapshot_,
    const ContextPtr & context_,
    Block sample_block,
    std::vector<UInt8> columns_mask_,
    size_t max_block_size_)
    : SourceStepWithFilter(std::make_shared<const Block>(std::move(sample_block)), column_names_, query_info_, storage_snapshot_, context_)
    , columns_mask(std::move(columns_mask_))
    , max_block_size(max_block_size_)
{
}

void ReadFromSystemDetachedTables::applyFilters(ActionDAGNodes added_filter_nodes)
{
    SourceStepWithFilter::applyFilters(std::move(added_filter_nodes));

    const ActionsDAG::Node * predicate = nullptr;
    if (filter_actions_dag)
        predicate = filter_actions_dag->getOutputs().at(0);

    filtered_databases_column = detail::getFilteredDatabases(predicate, context);
    filtered_tables_column = detail::getFilteredTables(
        predicate, filtered_databases_column, context, true, extractTablesFilter(predicate, "table", context));
}

void ReadFromSystemDetachedTables::initializePipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings &)
{
    auto pipe = Pipe(std::make_shared<DetachedTablesBlockSource>(
        std::move(columns_mask),
        getOutputHeader(),
        max_block_size,
        std::move(filtered_databases_column),
        std::move(filtered_tables_column),
        context));
    pipeline.init(std::move(pipe));
}
}

/// Register the source file of this system table for `system.documentation`.
namespace DB { REGISTER_SYSTEM_TABLE_SOURCE(StorageSystemDetachedTables) }
