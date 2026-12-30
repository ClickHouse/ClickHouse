#include <optional>
#include <Storages/System/SystemTableSourceRegistry.h>
#include <Storages/System/StorageSystemColumns.h>
#include <Storages/MergeTree/MergeTreeData.h>
#include <Storages/StorageAlias.h>
#include <Columns/ColumnsNumber.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnNullable.h>
#include <Core/Settings.h>
#include <Core/ServerSettings.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/DataTypesDecimal.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeUUID.h>
#include <Storages/VirtualColumnUtils.h>
#include <Storages/System/extractTablesFilter.h>
#include <Storages/System/getQueriedColumnsMaskAndHeader.h>
#include <Access/ContextAccess.h>
#include <Databases/IDatabase.h>
#include <Processors/Sources/NullSource.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <Processors/QueryPlan/SourceStepWithFilter.h>
#include <QueryPipeline/QueryPipelineBuilder.h>

namespace DB
{
namespace Setting
{
    extern const SettingsSeconds lock_acquire_timeout;
    extern const SettingsBool show_data_lake_catalogs_in_system_tables;
    extern const SettingsBool show_remote_databases_in_system_tables;
}

namespace ServerSetting
{
    extern const ServerSettingsBool enable_uuids_for_columns;
}

StorageSystemColumns::StorageSystemColumns(const StorageID & table_id_, ContextPtr context)
    : StorageWithCommonVirtualColumns(table_id_)
{
    StorageInMemoryMetadata storage_metadata;

    /// NOTE: when changing the list of columns, take care of the ColumnsSource::generate method,
    /// when they are referenced by their numeric positions.
    std::vector<ColumnDescription> columns = {
        { "database",           make_intrusive<DataTypeString>(), "Database name."},
        { "table",              make_intrusive<DataTypeString>(), "Table name."},
        { "name",               make_intrusive<DataTypeString>(), "Column name."},
        { "type",               make_intrusive<DataTypeString>(), "Column type."},
        { "position",           make_intrusive<DataTypeUInt64>(), "Ordinal position of a column in a table starting with 1."},
        { "default_kind",       make_intrusive<DataTypeString>(), "Expression type (DEFAULT, MATERIALIZED, ALIAS) for the default value, or an empty string if it is not defined."},
        { "default_expression", make_intrusive<DataTypeString>(), "Expression for the default value, or an empty string if it is not defined."},
        { "data_compressed_bytes",      make_intrusive<DataTypeUInt64>(), "The size of compressed data, in bytes."},
        { "data_uncompressed_bytes",    make_intrusive<DataTypeUInt64>(), "The size of decompressed data, in bytes."},
        { "marks_bytes",                make_intrusive<DataTypeUInt64>(), "The size of marks, in bytes."},
        { "comment",                    make_intrusive<DataTypeString>(), "Comment on the column, or an empty string if it is not defined."},
        { "is_in_partition_key", make_intrusive<DataTypeUInt8>(), "Flag that indicates whether the column is in the partition expression."},
        { "is_in_sorting_key",   make_intrusive<DataTypeUInt8>(), "Flag that indicates whether the column is in the sorting key expression."},
        { "is_in_primary_key",   make_intrusive<DataTypeUInt8>(), "Flag that indicates whether the column is in the primary key expression."},
        { "is_in_sampling_key",  make_intrusive<DataTypeUInt8>(), "Flag that indicates whether the column is in the sampling key expression."},
        { "compression_codec",   make_intrusive<DataTypeString>(), "Compression codec name."},
        { "subcolumn_codecs",    make_intrusive<DataTypeMap>(make_intrusive<DataTypeString>(), make_intrusive<DataTypeString>()),
            "Compression codecs declared for subcolumns of the column, by the subcolumn name relative to the column."},
        { "character_octet_length",     make_intrusive<DataTypeNullable>(make_intrusive<DataTypeUInt64>()),
            "Maximum length in bytes for binary data, character data, or text data and images. In ClickHouse makes sense only for FixedString data type. Otherwise, the NULL value is returned."},
        { "numeric_precision",          make_intrusive<DataTypeNullable>(make_intrusive<DataTypeUInt64>()),
            "Accuracy of approximate numeric data, exact numeric data, integer data, or monetary data. In ClickHouse it is bit width for integer types and decimal precision for Decimal types. Otherwise, the NULL value is returned."},
        { "numeric_precision_radix",    make_intrusive<DataTypeNullable>(make_intrusive<DataTypeUInt64>()),
            "The base of the number system is the accuracy of approximate numeric data, exact numeric data, integer data or monetary data. In ClickHouse it's 2 for integer types and 10 for Decimal types. Otherwise, the NULL value is returned."},
        { "numeric_scale",              make_intrusive<DataTypeNullable>(make_intrusive<DataTypeUInt64>()),
            "The scale of approximate numeric data, exact numeric data, integer data, or monetary data. In ClickHouse makes sense only for Decimal types. Otherwise, the NULL value is returned."},
        { "datetime_precision",         make_intrusive<DataTypeNullable>(make_intrusive<DataTypeUInt64>()),
            "Decimal precision of DateTime64 data type. For other data types, the NULL value is returned."},
        { "serialization_hint",         make_intrusive<DataTypeNullable>(make_intrusive<DataTypeString>()), "A hint for column to choose serialization on inserts according to statistics."},
        { "statistics",                 make_intrusive<DataTypeString>(), "The types of statistics created in this columns."},
        { "is_nullable",                make_intrusive<DataTypeUInt8>(),
            "Flag that indicates whether the column can contain NULL, i.e. whether its type is Nullable(...) or LowCardinality(Nullable(...))."}
    };

    /// Appended at the end, so that the numeric positions that `ColumnsSource::generate` relies on do not shift.
    if (context->getServerSettings()[ServerSetting::enable_uuids_for_columns])
        columns.emplace_back(
            "uuid",
            make_intrusive<DataTypeUUID>(),
            "The UUID of the column, preserved when the column is renamed or altered. Zero if the column has no UUID: the database engine does not support them, or the table predates the feature.");

    auto description = ColumnsDescription(columns);

    description.setAliases({
        {"column", make_intrusive<DataTypeString>(), "name"}
    });

    storage_metadata.setColumns(description);
    storage_metadata.setVirtuals(createVirtuals());
    setInMemoryMetadata(storage_metadata);
}

VirtualColumnsDescription StorageSystemColumns::createVirtuals()
{
    VirtualColumnsDescription desc;
    desc.addEphemeral("_table", make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>()), "", VirtualsMaterializationPlace::Plan);
    desc.addEphemeral("_database", make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>()), "", VirtualsMaterializationPlace::Plan);
    return desc;
}


namespace
{
    using Storages = std::map<std::pair<std::string, std::string>, StoragePtr>;
}


class ColumnsSource final : public ISource
{
public:
    ColumnsSource(
        std::vector<UInt8> columns_mask_,
        SharedHeader header_,
        UInt64 max_block_size_,
        ColumnPtr databases_,
        ColumnPtr tables_,
        Storages storages_,
        ContextPtr context_)
        : ISource(std::move(header_))
        , columns_mask(std::move(columns_mask_))
        , max_block_size(max_block_size_)
        , databases(std::move(databases_))
        , tables(std::move(tables_))
        , storages(std::move(storages_))
        , context(std::move(context_))
        , client_info_interface(context->getClientInfo().interface)
        , total_tables(tables->size())
        , access(context->getAccess())
        , query_id(context->getCurrentQueryId())
        , lock_acquire_timeout(std::chrono::milliseconds(context->getSettingsRef()[Setting::lock_acquire_timeout].totalMilliseconds()))
    {
        need_to_check_access_for_tables = !access->isGranted(AccessType::SHOW_COLUMNS);
    }

    String getName() const override { return "Columns"; }

protected:
    Chunk generate() override
    {
        if (db_table_num >= total_tables)
            return {};

        MutableColumns res_columns = getPort().getHeader().cloneEmptyColumns();
        size_t rows_count = 0;

        while (rows_count < max_block_size && db_table_num < total_tables)
        {
            const std::string database_name = (*databases)[db_table_num].safeGet<std::string>();
            const std::string table_name = (*tables)[db_table_num].safeGet<std::string>();
            ++db_table_num;

            /// A shortcut: if we don't allow to list this table in SHOW TABLES, also exclude it from system.columns.
            /// Checked before the storage is touched: resolving an `Alias` may contact the remote server of its target.
            if (need_to_check_access_for_tables && !access->isGranted(AccessType::SHOW_TABLES, database_name, table_name))
                continue;

            ColumnsDescription columns;
            Names cols_required_for_partition_key;
            Names cols_required_for_sorting_key;
            Names cols_required_for_primary_key;
            Names cols_required_for_sampling;
            IStorage::ColumnSizeByName column_sizes;
            SerializationInfoByName serialization_hints{{}};
            StoragePtr storage = storages.at(std::make_pair(database_name, table_name));
            const auto * alias = storage->as<StorageAlias>();
            NameSet chain_granted;

            {
                TableLockHolder table_lock = storage->tryLockForShare(query_id, Poco::Timespan(lock_acquire_timeout.count() * 1000));

                if (table_lock == nullptr)
                {
                    // Table was dropped while acquiring the lock, skipping table
                    continue;
                }

                const auto metadata_snapshot = storage->getInMemoryMetadataPtr(context, false);
                columns = metadata_snapshot->getColumns();

                if (alias)
                {
                    Names all_columns;
                    all_columns.reserve(columns.size());
                    for (const auto & column : columns)
                        all_columns.push_back(column.name);
                    chain_granted = alias->filterColumnsGrantedThroughChain(context, AccessType::SHOW_COLUMNS, all_columns);
                }

                const bool needs_column_metadata = columns_mask[7] || columns_mask[8] || columns_mask[9] || columns_mask[22];
                bool can_expose_any_column_metadata = !needs_column_metadata;
                if (needs_column_metadata)
                {
                    for (const auto & column : columns)
                    {
                        if (!alias || chain_granted.contains(column.name))
                        {
                            can_expose_any_column_metadata = true;
                            break;
                        }
                    }
                }

                /// Certain information about a table - should be calculated only when the corresponding columns are queried.
                if (can_expose_any_column_metadata && (columns_mask[7] || columns_mask[8] || columns_mask[9]))
                {
                    if (auto sizes = storage->tryGetColumnSizes(context))
                        column_sizes = std::move(*sizes);
                }

                if (columns_mask[11])
                    cols_required_for_partition_key = metadata_snapshot->getColumnsRequiredForPartitionKey();
                if (columns_mask[12])
                    cols_required_for_sorting_key = metadata_snapshot->getColumnsRequiredForSortingKey();
                if (columns_mask[13])
                    cols_required_for_primary_key = metadata_snapshot->getColumnsRequiredForPrimaryKey();
                if (columns_mask[14])
                    cols_required_for_sampling = metadata_snapshot->getColumnsRequiredForSampling();

                if (can_expose_any_column_metadata && columns_mask[22])
                {
                    if (auto hints = storage->tryGetSerializationHints(*metadata_snapshot))
                        serialization_hints = std::move(*hints);
                }
            }

            bool need_to_check_access_for_columns = need_to_check_access_for_tables && !access->isGranted(AccessType::SHOW_COLUMNS, database_name, table_name);

            size_t position = 0;
            for (const auto & column : columns)
            {
                ++position;
                if (need_to_check_access_for_columns && !access->isGranted(AccessType::SHOW_COLUMNS, database_name, table_name, column.name))
                    continue;

                if (alias && !chain_granted.contains(column.name))
                    continue;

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
                    res_columns[res_index]->insert(column.name);
                    ++res_index;
                }
                ++src_index;
                if (columns_mask[src_index])
                {
                    res_columns[res_index]->insert(column.type->getName());
                    ++res_index;
                }
                ++src_index;
                if (columns_mask[src_index])
                {
                    res_columns[res_index]->insert(position);
                    ++res_index;
                }
                ++src_index;

                if (column.default_desc.expression)
                {
                    if (columns_mask[src_index])
                    {
                        res_columns[res_index]->insert(toString(column.default_desc.kind));
                        ++res_index;
                    }
                    ++src_index;
                    if (columns_mask[src_index])
                    {
                        res_columns[res_index]->insert(column.default_desc.expression->formatForLogging());
                        ++res_index;
                    }
                    ++src_index;
                }
                else
                {
                    if (columns_mask[src_index])
                    {
                        res_columns[res_index]->insertDefault();
                        ++res_index;
                    }
                    ++src_index;
                    if (columns_mask[src_index])
                    {
                        res_columns[res_index]->insertDefault();
                        ++res_index;
                    }
                    ++src_index;
                }

                {
                    const auto it = column_sizes.find(column.name);
                    if (it == std::end(column_sizes))
                    {
                        if (columns_mask[src_index])
                        {
                            res_columns[res_index]->insertDefault();
                            ++res_index;
                        }
                        ++src_index;
                        if (columns_mask[src_index])
                        {
                            res_columns[res_index]->insertDefault();
                            ++res_index;
                        }
                        ++src_index;
                        if (columns_mask[src_index])
                        {
                            res_columns[res_index]->insertDefault();
                            ++res_index;
                        }
                        ++src_index;
                    }
                    else
                    {
                        if (columns_mask[src_index])
                        {
                            res_columns[res_index]->insert(it->second.data_compressed);
                            ++res_index;
                        }
                        ++src_index;
                        if (columns_mask[src_index])
                        {
                            res_columns[res_index]->insert(it->second.data_uncompressed);
                            ++res_index;
                        }
                        ++src_index;
                        if (columns_mask[src_index])
                        {
                            res_columns[res_index]->insert(it->second.marks);
                            ++res_index;
                        }
                        ++src_index;
                    }
                }

                if (columns_mask[src_index])
                {
                    res_columns[res_index]->insert(column.comment);
                    ++res_index;
                }
                ++src_index;

                {
                    auto find_in_vector = [&key = column.name](const Names& names)
                    {
                        return std::find(names.cbegin(), names.cend(), key) != names.end();
                    };

                    if (columns_mask[src_index])
                    {
                        res_columns[res_index]->insert(find_in_vector(cols_required_for_partition_key));
                        ++res_index;
                    }
                    ++src_index;
                    if (columns_mask[src_index])
                    {
                        res_columns[res_index]->insert(find_in_vector(cols_required_for_sorting_key));
                        ++res_index;
                    }
                    ++src_index;
                    if (columns_mask[src_index])
                    {
                        res_columns[res_index]->insert(find_in_vector(cols_required_for_primary_key));
                        ++res_index;
                    }
                    ++src_index;
                    if (columns_mask[src_index])
                    {
                        res_columns[res_index]->insert(find_in_vector(cols_required_for_sampling));
                        ++res_index;
                    }
                    ++src_index;
                }

                if (columns_mask[src_index])
                {
                    if (column.codec)
                    {
                        res_columns[res_index]->insert(column.codec->formatForLogging());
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
                    Map subcolumn_codecs;
                    for (const auto & [subcolumn_name, codec] : column.subcolumn_codecs)
                        subcolumn_codecs.push_back(Tuple{subcolumn_name, codec->formatForLogging()});
                    res_columns[res_index]->insert(subcolumn_codecs);
                    ++res_index;
                }
                ++src_index;

                /// character_octet_length makes sense for FixedString only
                DataTypePtr not_nullable_type = removeNullable(column.type);
                if (columns_mask[src_index])
                {
                    if (isFixedString(not_nullable_type))
                    {
                        res_columns[res_index]->insert(not_nullable_type->getSizeOfValueInMemory());
                        ++res_index;
                    }
                    else
                    {
                        res_columns[res_index]->insertDefault();
                        ++res_index;
                    }
                }
                ++src_index;

                /// numeric_precision
                if (columns_mask[src_index])
                {
                    if (isInteger(not_nullable_type))
                    {
                        res_columns[res_index]->insert(not_nullable_type->getSizeOfValueInMemory() * 8);  /// radix is 2
                        ++res_index;
                    }
                    else if (isDecimal(not_nullable_type))
                    {
                        res_columns[res_index]->insert(getDecimalPrecision(*not_nullable_type));  /// radix is 10
                        ++res_index;
                    }
                    else
                    {
                        res_columns[res_index]->insertDefault();
                        ++res_index;
                    }
                }
                ++src_index;

                /// numeric_precision_radix
                if (columns_mask[src_index])
                {
                    if (isInteger(not_nullable_type))
                    {
                        res_columns[res_index]->insert(2);
                        ++res_index;
                    }
                    else if (isDecimal(not_nullable_type))
                    {
                        res_columns[res_index]->insert(10);
                        ++res_index;
                    }
                    else
                    {
                        res_columns[res_index]->insertDefault();
                        ++res_index;
                    }
                }
                ++src_index;

                /// numeric_scale
                if (columns_mask[src_index])
                {
                    if (isInteger(not_nullable_type))
                    {
                        res_columns[res_index]->insert(0);
                        ++res_index;
                    }
                    else if (isDecimal(not_nullable_type))
                    {
                        res_columns[res_index]->insert(getDecimalScale(*not_nullable_type));
                        ++res_index;
                    }
                    else
                    {
                        res_columns[res_index]->insertDefault();
                        ++res_index;
                    }
                }
                ++src_index;

                /// datetime_precision
                if (columns_mask[src_index])
                {
                    if (isDateTime64(not_nullable_type))
                    {
                        res_columns[res_index]->insert(assert_cast<const DataTypeDateTime64 &>(*not_nullable_type).getScale());
                        ++res_index;
                    }
                    else if (isDateOrDate32(not_nullable_type) || isDateTime(not_nullable_type) || isDateTime64(not_nullable_type))
                    {
                        res_columns[res_index]->insert(0);
                        ++res_index;
                    }
                    else
                    {
                        res_columns[res_index]->insertDefault();
                        ++res_index;
                    }
                }
                ++src_index;

                /// serialization_hint
                if (columns_mask[src_index])
                {
                    if (auto it = serialization_hints.find(column.name); it != serialization_hints.end())
                    {
                        res_columns[res_index]->insert(ISerialization::kindStackToString(it->second->getKindStack()));
                        ++res_index;
                    }
                    else
                    {
                        res_columns[res_index]->insertDefault();
                        ++res_index;
                    }
                }
                ++src_index;

                /// statistics
                if (columns_mask[src_index])
                {
                    const ColumnStatisticsDescription & stats = column.statistics;
                    res_columns[res_index]->insert(stats.getNameForLogs());
                    ++res_index;
                }
                ++src_index;

                /// is_nullable
                if (columns_mask[src_index])
                {
                    res_columns[res_index]->insert(isNullableOrLowCardinalityNullable(column.type));
                    ++res_index;
                }
                ++src_index;

                /// uuid (the column exists only when `enable_uuids_for_columns` is enabled)
                if (src_index < columns_mask.size())
                {
                    if (columns_mask[src_index])
                    {
                        res_columns[res_index]->insert(columns.getUUID(column.name));
                        ++res_index;
                    }
                    ++src_index;
                }

                ++rows_count;
            }
        }

        return Chunk(std::move(res_columns), rows_count);
    }

private:
    std::vector<UInt8> columns_mask;
    UInt64 max_block_size;
    ColumnPtr databases;
    ColumnPtr tables;
    Storages storages;
    ContextPtr context;
    ClientInfo::Interface client_info_interface;
    size_t db_table_num = 0;
    size_t total_tables;
    std::shared_ptr<const ContextAccessWrapper> access;
    bool need_to_check_access_for_tables;
    String query_id;
    std::chrono::milliseconds lock_acquire_timeout;
};

class ReadFromSystemColumns : public SourceStepWithFilter
{
public:
    std::string getName() const override { return "ReadFromSystemColumns"; }
    void initializePipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings &) override;

    ReadFromSystemColumns(
        const Names & column_names_,
        const SelectQueryInfo & query_info_,
        const StorageSnapshotPtr & storage_snapshot_,
        const ContextPtr & context_,
        Block sample_block,
        std::shared_ptr<StorageSystemColumns> storage_,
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
    std::shared_ptr<StorageSystemColumns> storage;
    std::vector<UInt8> columns_mask;
    const size_t max_block_size;
    std::optional<ActionsDAG> virtual_columns_filter;
    IDatabase::FilterByNameFunction database_name_filter;
    IDatabase::FilterByNameFunction table_name_filter;
};

void ReadFromSystemColumns::applyFilters(ActionDAGNodes added_filter_nodes)
{
    SourceStepWithFilter::applyFilters(std::move(added_filter_nodes));

    if (filter_actions_dag)
    {
        Block block_to_filter;
        block_to_filter.insert(ColumnWithTypeAndName(ColumnString::create(), make_intrusive<DataTypeString>(), "database"));
        block_to_filter.insert(ColumnWithTypeAndName(ColumnString::create(), make_intrusive<DataTypeString>(), "table"));

        /// Read the conditions on `database` and `table` before the sets below are built: that build
        /// drops the elements of an `IN` over a subquery, and the extraction needs them (it builds such
        /// a set itself, keeping them). The block filter of the databases below only sees `database`,
        /// so it cannot use a condition that names the database together with the table, such as
        /// `(database, table) IN ((db, t))`; the extraction reads that shape too.
        database_name_filter = extractNameFilter(filter_actions_dag->getOutputs().at(0), "database", context);
        table_name_filter = extractNameFilter(filter_actions_dag->getOutputs().at(0), "table", context);

        virtual_columns_filter = VirtualColumnUtils::splitFilterDagForAllowedInputs(filter_actions_dag->getOutputs().at(0), &block_to_filter, context);

        /// Must prepare sets here, initializePipeline() would be too late, see comment on FutureSetFromSubquery.
        if (virtual_columns_filter)
            VirtualColumnUtils::buildSetsForDAG(*virtual_columns_filter, context);
    }
}

void StorageSystemColumns::readImpl(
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

    auto [columns_mask, header] = getQueriedColumnsMaskAndHeader(sample_block, column_names);

    auto this_ptr = std::static_pointer_cast<StorageSystemColumns>(shared_from_this());

    auto reading = std::make_unique<ReadFromSystemColumns>(
        column_names, query_info, storage_snapshot,
        std::move(context), std::move(header), std::move(this_ptr), std::move(columns_mask), max_block_size);

    query_plan.addStep(std::move(reading));
}

void ReadFromSystemColumns::initializePipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings &)
{
    Block block_to_filter;
    Storages storages;
    Pipes pipes;
    auto header = getOutputHeader();

    {
        /// Add `database` column.
        MutableColumnPtr database_column_mut = ColumnString::create();

        const auto & context = getContext();
        const auto & settings = context->getSettingsRef();
        const auto databases = DatabaseCatalog::instance().getDatabases(GetDatabasesOptions{
            .with_datalake_catalogs = settings[Setting::show_data_lake_catalogs_in_system_tables],
            .with_remote_databases = settings[Setting::show_remote_databases_in_system_tables]});
        for (const auto & [database_name, database] : databases)
        {
            if (database_name == DatabaseCatalog::TEMPORARY_DATABASE)
                continue; /// We don't want to show the internal database for temporary tables in system.columns
            if (database_name_filter && !database_name_filter(database_name))
                continue;
            database_column_mut->insert(database_name);
        }

        Tables external_tables;
        if (context->hasSessionContext())
        {
            external_tables = context->getSessionContext()->getExternalTables();
            if (!external_tables.empty() && (!database_name_filter || database_name_filter("")))
                database_column_mut->insertDefault(); /// Empty database for external tables.
        }

        block_to_filter.insert(ColumnWithTypeAndName(std::move(database_column_mut), make_intrusive<DataTypeString>(), "database"));

        /// Filter block with `database` column.
        if (virtual_columns_filter)
            VirtualColumnUtils::filterBlockWithPredicate(virtual_columns_filter->getOutputs().at(0), block_to_filter, context);

        if (!block_to_filter.rows())
        {
            pipes.emplace_back(std::make_shared<NullSource>(std::move(header)));
            pipeline.init(Pipe::unitePipes(std::move(pipes)));
            return;
        }

        ColumnPtr & database_column = block_to_filter.getByName("database").column;

        /// Add `table` column.
        MutableColumnPtr table_column_mut = ColumnString::create();
        const auto num_databases = database_column->size();
        IColumn::Offsets offsets(num_databases);

        for (size_t i = 0; i < num_databases; ++i)
        {
            const std::string database_name = (*database_column)[i].safeGet<std::string>();
            if (database_name.empty())
            {
                for (auto & [table_name, table] : external_tables)
                {
                    if (table_name_filter && !table_name_filter(table_name))
                        continue;
                    storages[{"", table_name}] = table;
                    table_column_mut->insert(table_name);
                }
            }
            else
            {
                const DatabasePtr & database = databases.at(database_name);
                /// Enumerating a table means resolving its storage, so let the database skip the
                /// names the query cannot ask for instead of walking everything it holds.
                auto iterator = database->getTablesIterator(context, table_name_filter, /* skip_not_loaded */ false);
                for (; iterator->isValid(); iterator->next())
                {
                    if (const auto & table = iterator->table())
                    {
                        const String & table_name = iterator->name();
                        storages[{database_name, table_name}] = table;
                        table_column_mut->insert(table_name);
                    }
                }
            }
            offsets[i] = table_column_mut->size();
        }

        database_column = database_column->replicate(offsets);
        block_to_filter.insert(ColumnWithTypeAndName(std::move(table_column_mut), make_intrusive<DataTypeString>(), "table"));
    }

    /// Filter block with `database` and `table` columns.
    if (virtual_columns_filter)
        VirtualColumnUtils::filterBlockWithPredicate(virtual_columns_filter->getOutputs().at(0), block_to_filter, context);

    if (!block_to_filter.rows())
    {
        pipes.emplace_back(std::make_shared<NullSource>(std::move(header)));
        pipeline.init(Pipe::unitePipes(std::move(pipes)));
        return;
    }

    ColumnPtr filtered_database_column = block_to_filter.getByName("database").column;
    ColumnPtr filtered_table_column = block_to_filter.getByName("table").column;

    pipes.emplace_back(std::make_shared<ColumnsSource>(
            std::move(columns_mask), std::move(header), max_block_size,
            std::move(filtered_database_column), std::move(filtered_table_column),
            std::move(storages), context));

    pipeline.init(Pipe::unitePipes(std::move(pipes)));
}

}

/// Register the source file of this system table for `system.documentation`.
namespace DB { REGISTER_SYSTEM_TABLE_SOURCE(StorageSystemColumns) }
