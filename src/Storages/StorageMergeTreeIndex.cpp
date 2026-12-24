#include <Storages/StorageProxy.h>
#include <Storages/StorageMergeTreeIndex.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnsNumber.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnString.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/NestedUtils.h>
#include <Parsers/ASTSelectQuery.h>
#include <Storages/ColumnsDescription.h>
#include <Storages/MergeTree/LoadedMergeTreeDataPartInfoForReader.h>
#include <Storages/MergeTree/MergeTreeDataPartCompact.h>
#include <Storages/MergeTree/MergeTreeMarksLoader.h>
#include <Storages/VirtualColumnUtils.h>
#include <Access/Common/AccessFlags.h>
#include <Storages/getEffectiveRowPolicyFilter.h>
#include <Common/HashTable/HashSet.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/escapeForFileName.h>
#include <Common/iota.h>
#include <Interpreters/ExpressionActions.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <Processors/QueryPlan/SourceStepWithFilter.h>
#include <Processors/ISource.h>
#include <QueryPipeline/QueryPipelineBuilder.h>
#include <Interpreters/Context.h>
#include <Core/Settings.h>

namespace DB
{

namespace Setting
{
    extern const SettingsBool use_streaming_marks_compression;
}

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int NO_SUCH_COLUMN_IN_TABLE;
    extern const int NOT_IMPLEMENTED;
    extern const int ACCESS_DENIED;
}

class MergeTreeIndexSource final : public ISource, WithContext
{
public:
    MergeTreeIndexSource(
        SharedHeader header_,
        SharedHeader index_header_,
        SharedHeader minmax_header_,
        MergeTreeData::DataPartsVector data_parts_,
        StorageMetadataPtr source_metadata_snapshot_,
        ContextPtr context_,
        bool with_marks_)
        : ISource(header_)
        , WithContext(context_)
        , header(std::move(header_))
        , index_header(std::move(index_header_))
        , minmax_header(std::move(minmax_header_))
        , data_parts(std::move(data_parts_))
        , source_metadata_snapshot(std::move(source_metadata_snapshot_))
        , with_marks(with_marks_)
    {
    }

    String getName() const override { return "MergeTreeIndex"; }

protected:
    Chunk generate() override
    {
        if (part_index >= data_parts.size())
            return {};

        auto component_guard = Coordination::setCurrentComponent("MergeTreeIndexSource::generate");

        const auto & part = data_parts[part_index];
        const auto & index_granularity = part->index_granularity;

        std::shared_ptr<MergeTreeMarksLoader> marks_loader;
        if (with_marks && isCompactPart(part))
        {
            marks_loader = createMarksLoader(
                part,
                MergeTreeDataPartCompact::DATA_FILE_NAME,
                part->index_granularity_info.mark_type.with_substreams ? part->getColumnsSubstreams().getTotalSubstreams()
                                                                       : part->getColumns().size());
        }

        size_t num_columns = header->columns();
        size_t num_rows = index_granularity->getMarksCount();

        const auto & part_name_column = StorageMergeTreeIndex::part_name_column;
        const auto & mark_number_column = StorageMergeTreeIndex::mark_number_column;
        const auto & rows_in_granule_column = StorageMergeTreeIndex::rows_in_granule_column;
        IMergeTreeDataPart::IndexPtr index_ptr;
        Names part_primary_key_columns;

        Columns result_columns(num_columns);
        for (size_t pos = 0; pos < num_columns; ++pos)
        {
            const auto & column_name = header->getByPosition(pos).name;
            const auto & column_type = header->getByPosition(pos).type;

            if (index_header->has(column_name))
            {
                if (!index_ptr)
                {
                    /// The primary index of the part is built for the primary key that the part was written with.
                    /// It is not the primary key of the table if the keys of the table were changed by ALTER afterwards.
                    /// Resolve it against the metadata snapshot of the query rather than the current metadata of the table:
                    /// a later ALTER may retire the previous key of an outdated part that the query still reads.
                    /// The same applies to loading the index, which may happen only now.
                    index_ptr = part->getIndexForKeysOf(source_metadata_snapshot);
                    part_primary_key_columns = part->getMetadataSnapshotWithKeysOfPart(source_metadata_snapshot)->getPrimaryKey().column_names;
                }

                /// The column can be at another position in the primary key of the part, or not in it at all.
                size_t index_position = std::ranges::find(part_primary_key_columns, column_name) - part_primary_key_columns.begin();

                /// Some of the columns from suffix of primary index may be not loaded
                /// according to setting 'primary_key_ratio_of_unique_prefix_values_to_skip_suffix_columns'.
                /// A column which is not in the key of the part has no column in its index.
                if (index_position < part_primary_key_columns.size() && index_position < index_ptr->size())
                {
                    auto index_column = index_ptr->at(index_position);

                    /// The index holds the key column in the representation the part was written with, while
                    /// column_type is the current one. Wrapping or unwrapping LowCardinality on a key column
                    /// is allowed and does not rewrite parts that already exist.
                    DataTypePtr index_column_type = removeLowCardinality(column_type);
                    if (index_column->lowCardinality())
                        index_column_type = make_intrusive<DataTypeLowCardinality>(index_column_type);

                    if (!index_column_type->equals(*column_type))
                        index_column = recursiveLowCardinalityTypeConversion(index_column, index_column_type, column_type);

                    result_columns[pos] = std::move(index_column);
                }
                else
                {
                    auto index_column = column_type->createColumnConstWithDefaultValue(num_rows);
                    result_columns[pos] = index_column->convertToFullColumnIfConst();
                }
            }
            else if (minmax_header && minmax_header->has(column_name))
            {
                FieldRef min_value(Null{});
                FieldRef max_value(Null{});

                size_t minmax_pos = minmax_header->getPositionByName(column_name);
                const auto & hyperrectangle = part->getMinMaxIndex()->hyperrectangle;
                if (minmax_pos < hyperrectangle.size())
                {
                    min_value = hyperrectangle[minmax_pos].left;
                    max_value = hyperrectangle[minmax_pos].right;
                }

                auto column = column_type->createColumnConst(num_rows, Tuple{std::move(min_value), std::move(max_value)});
                result_columns[pos] = column->convertToFullColumnIfConst();
            }
            else if (column_name == part_name_column.name)
            {
                auto column = column_type->createColumnConst(num_rows, part->name);
                result_columns[pos] = column->convertToFullColumnIfConst();
            }
            else if (column_name == mark_number_column.name)
            {
                auto column = column_type->createColumn();
                auto & data = assert_cast<ColumnUInt64 &>(*column).getData();

                data.resize(num_rows);
                iota(data.data(), data.size(), UInt64{0});

                result_columns[pos] = std::move(column);
            }
            else if (column_name == rows_in_granule_column.name)
            {
                auto column = column_type->createColumn();
                auto & data = assert_cast<ColumnUInt64 &>(*column).getData();

                data.resize(num_rows);
                for (size_t i = 0; i < num_rows; ++i)
                    data[i] = index_granularity->getMarkRows(i);

                result_columns[pos] = std::move(column);
            }
            else if (auto [first, second] = Nested::splitName(column_name, true); with_marks && second == "mark")
            {
                result_columns[pos] = fillMarks(part, marks_loader, *column_type, first);
            }
            else
            {
                throw Exception(ErrorCodes::NO_SUCH_COLUMN_IN_TABLE, "No such column {}", column_name);
            }
        }

        ++part_index;
        return Chunk(std::move(result_columns), num_rows);
    }

private:
    std::shared_ptr<MergeTreeMarksLoader> createMarksLoader(const MergeTreeDataPartPtr & part, const String & prefix_name, size_t num_columns)
    {
        auto info_for_read = std::make_shared<LoadedMergeTreeDataPartInfoForReader>(part, std::make_shared<AlterConversions>());
        auto local_context = getContext();

        return std::make_shared<MergeTreeMarksLoader>(
            info_for_read,
            local_context->getMarkCache().get(),
            info_for_read->getIndexGranularityInfo().getMarksFilePath(prefix_name),
            info_for_read->getMarksCount(),
            info_for_read->getIndexGranularityInfo(),
            /*save_marks_in_cache=*/ false,
            local_context->getReadSettings(),
            /*load_marks_threadpool=*/ nullptr,
            num_columns,
            local_context->getSettingsRef()[Setting::use_streaming_marks_compression]);
    }

    ColumnPtr fillMarks(
        MergeTreeDataPartPtr part,
        std::shared_ptr<MergeTreeMarksLoader> marks_loader,
        const IDataType & data_type,
        const String & column_name)
    {
        size_t col_idx = 0;
        bool has_marks_in_part = false;
        size_t num_rows = part->index_granularity->getMarksCount();

        if (isWidePart(part))
        {
            if (auto stream_name = IMergeTreeDataPart::getStreamNameOrHash(column_name, ".bin", part->checksums))
            {
                col_idx = 0;
                has_marks_in_part = true;
                marks_loader = createMarksLoader(part, *stream_name, /*num_columns=*/ 1);
            }
        }
        else if (isCompactPart(part))
        {
            if (part->index_granularity_info.mark_type.with_substreams)
            {
                if (auto col_idx_opt = part->getColumnsSubstreams().tryGetSubstreamPosition(column_name))
                {
                    col_idx = *col_idx_opt;
                    has_marks_in_part = true;
                }
            }
            else
            {
                auto unescaped_name = unescapeForFileName(column_name);
                if (auto col_idx_opt = part->getColumnPosition(unescaped_name))
                {
                    col_idx = *col_idx_opt;
                    has_marks_in_part = true;
                }
            }
        }
        else
        {
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Parts with type {} are not supported", part->getTypeName());
        }

        if (!has_marks_in_part)
        {
            auto column = data_type.createColumnConstWithDefaultValue(num_rows);
            return column->convertToFullColumnIfConst();
        }

        auto compressed = ColumnUInt64::create(num_rows);
        auto uncompressed = ColumnUInt64::create(num_rows);

        auto & compressed_data = compressed->getData();
        auto & uncompressed_data = uncompressed->getData();

        auto marks_getter = marks_loader->loadMarks();

        for (size_t i = 0; i < num_rows; ++i)
        {
            auto mark = marks_getter->getMark(i, col_idx);

            compressed_data[i] = mark.offset_in_compressed_file;
            uncompressed_data[i] = mark.offset_in_decompressed_block;
        }

        auto compressed_nullable = ColumnNullable::create(std::move(compressed), ColumnUInt8::create(num_rows, static_cast<UInt8>(0)));
        auto uncompressed_nullable = ColumnNullable::create(std::move(uncompressed), ColumnUInt8::create(num_rows, static_cast<UInt8>(0)));

        return ColumnTuple::create(Columns{std::move(compressed_nullable), std::move(uncompressed_nullable)});
    }

    SharedHeader header;
    SharedHeader index_header;
    SharedHeader minmax_header;
    MergeTreeData::DataPartsVector data_parts;
    StorageMetadataPtr source_metadata_snapshot;
    bool with_marks;

    size_t part_index = 0;
};

const ColumnWithTypeAndName StorageMergeTreeIndex::part_name_column{make_intrusive<DataTypeString>(), "part_name"};
const ColumnWithTypeAndName StorageMergeTreeIndex::mark_number_column{make_intrusive<DataTypeUInt64>(), "mark_number"};
const ColumnWithTypeAndName StorageMergeTreeIndex::rows_in_granule_column{make_intrusive<DataTypeUInt64>(), "rows_in_granule"};
const Block StorageMergeTreeIndex::virtuals_sample_block{part_name_column, mark_number_column, rows_in_granule_column};

StorageMergeTreeIndex::StorageMergeTreeIndex(
    const StorageID & table_id_,
    const StoragePtr & source_table_,
    const StorageMetadataPtr & source_metadata_snapshot_,
    const ColumnsDescription & columns,
    bool with_marks_,
    bool with_minmax_)
    : StorageWithCommonVirtualColumns(table_id_)
    , source_table(source_table_)
    , with_marks(with_marks_)
    , with_minmax(with_minmax_)
    , source_metadata_snapshot(source_metadata_snapshot_)
{
    const auto * merge_tree = castStorage<MergeTreeData>(source_table, DeferredTable::Load).get();
    if (!merge_tree)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Storage MergeTreeIndex expected MergeTree table, got: {}", source_table->getName());

    data_parts = merge_tree->getDataPartsVectorForInternalUsage();
    std::erase_if(data_parts, [](const MergeTreeData::DataPartPtr & part) { return part->isEmpty(); });

    key_sample_block = std::make_shared<const Block>(source_metadata_snapshot->getPrimaryKey().sample_block);

    if (with_minmax)
    {
        Block minmax_block;
        for (const auto & column : MergeTreeData::getMinMaxColumns(*source_metadata_snapshot, merge_tree->getSettings()))
            minmax_block.insert({nullptr, make_intrusive<DataTypeTuple>(DataTypes{makeNullableSafe(column.type), makeNullableSafe(column.type)}), fmt::format("minmax_{}", column.name)});
        minmax_sample_block = std::make_shared<const Block>(std::move(minmax_block));
    }

    StorageInMemoryMetadata storage_metadata;
    storage_metadata.setColumns(columns);
    storage_metadata.setVirtuals(createVirtuals());
    setInMemoryMetadata(storage_metadata);
}

VirtualColumnsDescription StorageMergeTreeIndex::createVirtuals()
{
    VirtualColumnsDescription desc;
    desc.addEphemeral("_table", make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>()), "", VirtualsMaterializationPlace::Plan);
    desc.addEphemeral("_database", make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>()), "", VirtualsMaterializationPlace::Plan);
    return desc;
}

class ReadFromMergeTreeIndex : public SourceStepWithFilter
{
public:
    [[nodiscard]] std::string getName() const override { return "ReadFromMergeTreeIndex"; }
    void initializePipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings &) override;

    ReadFromMergeTreeIndex(
        const Names & column_names_,
        const SelectQueryInfo & query_info_,
        const StorageSnapshotPtr & storage_snapshot_,
        const ContextPtr & context_,
        SharedHeader sample_block,
        std::shared_ptr<StorageMergeTreeIndex> storage_)
        : SourceStepWithFilter(
            std::move(sample_block),
            column_names_,
            query_info_,
            storage_snapshot_,
            context_)
        , storage(std::move(storage_))
        , log(&Poco::Logger::get("StorageMergeTreeIndex"))
    {
    }

    void applyFilters(ActionDAGNodes added_filter_nodes) override;

private:
    std::shared_ptr<StorageMergeTreeIndex> storage;
    Poco::Logger * log;
    ExpressionActionsPtr virtual_columns_filter;
};

void ReadFromMergeTreeIndex::applyFilters(ActionDAGNodes added_filter_nodes)
{
    SourceStepWithFilter::applyFilters(std::move(added_filter_nodes));

    if (filter_actions_dag)
    {
        Block block_to_filter
        {
            { {}, make_intrusive<DataTypeString>(), StorageMergeTreeIndex::part_name_column.name },
        };

        auto dag = VirtualColumnUtils::splitFilterDagForAllowedInputs(filter_actions_dag->getOutputs().at(0), &block_to_filter, context);
        if (dag)
            virtual_columns_filter = VirtualColumnUtils::buildFilterExpression(std::move(*dag), context);
    }
}

void StorageMergeTreeIndex::readImpl(
    QueryPlan & query_plan,
    const Names & column_names,
    const StorageSnapshotPtr & storage_snapshot,
    SelectQueryInfo & query_info,
    ContextPtr context,
    QueryProcessingStage::Enum,
    size_t /*max_block_size*/,
    size_t /*num_streams*/)
{
    /// Resolve the requested names against the schema the index data was taken from in the constructor, not the current
    /// one: a concurrent `ALTER` could otherwise change which column a dotted name refers to between the two.
    const auto & storage_columns = source_metadata_snapshot->getColumns();
    Names columns_from_storage;

    /// Classify each requested name in the same order as `MergeTreeIndexSource::generate` and authorize the columns the
    /// output is computed from, never a source column that merely has the same name.
    static constexpr std::string_view minmax_prefix = "minmax_";
    bool all_physical_columns_added = false;
    for (const auto & column_name : column_names)
    {
        if (key_sample_block->has(column_name))
        {
            const auto & key_expression = source_metadata_snapshot->getPrimaryKey().expression;
            const auto * key_node = key_expression ? key_expression->getActionsDAG().tryFindInOutputs(column_name) : nullptr;
            if (!key_node)
            {
                columns_from_storage.push_back(column_name);
                continue;
            }

            for (const auto & input : ActionsDAG::cloneSubDAG({key_node}, /*remove_aliases=*/ false).getRequiredColumnsNames())
                if (storage_columns.hasColumnOrSubcolumn(GetColumnsOptions::All, input))
                    columns_from_storage.push_back(input);
            continue;
        }

        /// `minmax_<name>` holds the range of the partition key column (or subcolumn) `<name>`.
        if (minmax_sample_block && minmax_sample_block->has(column_name) && column_name.starts_with(minmax_prefix))
        {
            auto source_column_name = column_name.substr(minmax_prefix.size());
            if (storage_columns.hasColumnOrSubcolumn(GetColumnsOptions::All, source_column_name))
                columns_from_storage.push_back(std::move(source_column_name));
            continue;
        }

        if (virtuals_sample_block.has(column_name))
            continue;

        /// Marks are offsets in the part's files, and a compact part writes all columns into one file.
        if (with_marks && Nested::splitName(column_name, true).second == "mark")
        {
            if (!all_physical_columns_added)
            {
                std::ranges::move(storage_columns.getNamesOfPhysical(), std::back_inserter(columns_from_storage));
                all_physical_columns_added = true;
            }
            continue;
        }

        columns_from_storage.push_back(column_name);
    }

    auto source_storage_id = source_table->getStorageID();

    /// Column-level grants are tracked against top-level storage columns only, so map any requested
    /// subcolumns (e.g. `t.a`) to their parent storage column (e.g. `t`).
    context->checkAccess(
        AccessType::SELECT,
        source_storage_id,
        storage_columns.getColumnNamesForSelectAccessCheck(columns_from_storage, context, source_storage_id));

    /// We cannot apply a row policy to granules, but the index leaks keys of the rows it hides
    if (getEffectiveRowPolicyFilter(*source_table, context))
        throw Exception(ErrorCodes::ACCESS_DENIED,
            "Cannot read from `mergeTreeIndex` because a row policy is applied on table {}. "
            "Reading the index could violate the row policy",
            source_storage_id.getNameForLogs());

    auto sample_block = std::make_shared<const Block>(storage_snapshot->getSampleBlockForColumns(column_names));

    auto this_ptr = std::static_pointer_cast<StorageMergeTreeIndex>(shared_from_this());

    auto reading = std::make_unique<ReadFromMergeTreeIndex>(
        column_names, query_info, storage_snapshot,
        std::move(context), std::move(sample_block), std::move(this_ptr));

    query_plan.addStep(std::move(reading));
}

void ReadFromMergeTreeIndex::initializePipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings &)
{
    auto filtered_parts = VirtualColumnUtils::filterDataPartsWithExpression(storage->data_parts, virtual_columns_filter);

    LOG_DEBUG(log, "Reading index{}{} from {} parts of table {}",
        storage->with_marks ? " with marks" : "",
        storage->with_minmax ? " with minmax_idx" : "",
        filtered_parts.size(),
        storage->source_table->getStorageID().getNameForLogs());

    pipeline.init(Pipe(std::make_shared<MergeTreeIndexSource>(
        getOutputHeader(),
        storage->key_sample_block,
        storage->minmax_sample_block,
        std::move(filtered_parts),
        storage->source_metadata_snapshot,
        context,
        storage->with_marks)));
}

}
