#include <Storages/System/StorageSystemProjectionPartsColumns.h>
#include <Access/ContextAccess.h>
#include <Interpreters/Context.h>
#include <Interpreters/ProcessList.h>
#include <Storages/System/SystemTableSourceRegistry.h>

#include <Common/assert_cast.h>
#include <Common/escapeForFileName.h>
#include <Columns/ColumnString.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/DataTypeDateTime.h>
#include <DataTypes/DataTypeDate.h>
#include <DataTypes/DataTypeUUID.h>
#include <DataTypes/DataTypeNullable.h>
#include <Storages/VirtualColumnUtils.h>
#include <Databases/IDatabase.h>

namespace DB
{


StorageSystemProjectionPartsColumns::StorageSystemProjectionPartsColumns(const StorageID & table_id_)
    : StorageSystemPartsBase(table_id_,
    ColumnsDescription{
        {"partition",                                  make_intrusive<DataTypeString>(), "The partition name. "},
        {"name",                                       make_intrusive<DataTypeString>(), "Name of the data part."},
        {"part_type",                                  make_intrusive<DataTypeString>(), "The data part storing format."},
        {"parent_name",                                make_intrusive<DataTypeString>(), "The name of the source (parent) data part."},
        {"parent_uuid",                                make_intrusive<DataTypeUUID>(),   "The UUID of the source (parent) data part."},
        {"parent_part_type",                           make_intrusive<DataTypeString>(), "The source (parent) data part storing format."},
        {"active",                                     make_intrusive<DataTypeUInt8>(),  "Flag that indicates whether the data part is active"},
        {"marks",                                      make_intrusive<DataTypeUInt64>(), "The number of marks."},
        {"rows",                                       make_intrusive<DataTypeUInt64>(), "The number of rows."},
        {"bytes_on_disk",                              make_intrusive<DataTypeUInt64>(), "Total size of all the data part files in bytes."},
        {"data_compressed_bytes",                      make_intrusive<DataTypeUInt64>(), "Total size of compressed data in the data part. All the auxiliary files (for example, files with marks) are not included."},
        {"data_uncompressed_bytes",                    make_intrusive<DataTypeUInt64>(), "Total size of uncompressed data in the data part. All the auxiliary files (for example, files with marks) are not included."},
        {"marks_bytes",                                make_intrusive<DataTypeUInt64>(), "The size of the file with marks."},
        {"parent_marks",                               make_intrusive<DataTypeUInt64>(), "The number of marks in the source (parent) part."},
        {"parent_rows",                                make_intrusive<DataTypeUInt64>(), "The number of rows in the source (parent) part."},
        {"parent_bytes_on_disk",                       make_intrusive<DataTypeUInt64>(), "Total size of all the source (parent) data part files in bytes."},
        {"parent_data_compressed_bytes",               make_intrusive<DataTypeUInt64>(), "Total size of compressed data in the source (parent) data part."},
        {"parent_data_uncompressed_bytes",             make_intrusive<DataTypeUInt64>(), "Total size of uncompressed data in the source (parent) data part."},
        {"parent_marks_bytes",                         make_intrusive<DataTypeUInt64>(), "The size of the file with marks in the source (parent) data part."},
        {"modification_time",                          make_intrusive<DataTypeDateTime>(), "The time the directory with the data part was modified. This usually corresponds to the time of data part creation."},
        {"remove_time",                                make_intrusive<DataTypeDateTime>(), "The time when the data part became inactive."},
        {"refcount",                                   make_intrusive<DataTypeUInt32>(), "The number of places where the data part is used. A value greater than 2 indicates that the data part is used in queries or merges."},
        {"min_date",                                   make_intrusive<DataTypeDate>(), "The minimum value for the Date column if that is included in the partition key."},
        {"max_date",                                   make_intrusive<DataTypeDate>(), "The maximum value for the Date column if that is included in the partition key."},
        {"min_time",                                   make_intrusive<DataTypeDateTime>(), "The minimum value for the DateTime column if that is included in the partition key."},
        {"max_time",                                   make_intrusive<DataTypeDateTime>(), "The maximum value for the DateTime column if that is included in the partition key."},
        {"partition_id",                               make_intrusive<DataTypeString>(), "ID of the partition."},
        {"min_block_number",                           make_intrusive<DataTypeInt64>(), "The minimum number of data parts that make up the current part after merging."},
        {"max_block_number",                           make_intrusive<DataTypeInt64>(), "The maximum number of data parts that make up the current part after merging."},
        {"level",                                      make_intrusive<DataTypeUInt32>(), "Depth of the merge tree. Zero means that the current part was created by insert rather than by merging other parts."},
        {"data_version",                               make_intrusive<DataTypeUInt64>(), "Number that is used to determine which mutations should be applied to the data part (mutations with a version higher than data_version)."},
        {"primary_key_bytes_in_memory",                make_intrusive<DataTypeUInt64>(), "The amount of memory (in bytes) used by primary key values."},
        {"primary_key_bytes_in_memory_allocated",      make_intrusive<DataTypeUInt64>(), "The amount of memory (in bytes) reserved for primary key values."},

        {"database",                                   make_intrusive<DataTypeString>(), "Name of the database."},
        {"table",                                      make_intrusive<DataTypeString>(), "Name of the table."},
        {"engine",                                     make_intrusive<DataTypeString>(), "Name of the table engine without parameters."},
        {"disk_name",                                  make_intrusive<DataTypeString>(), "Name of a disk that stores the data part."},
        {"path",                                       make_intrusive<DataTypeString>(), "Absolute path to the folder with data part files."},

        {"column",                                     make_intrusive<DataTypeString>(), "Name of the column."},
        {"type",                                       make_intrusive<DataTypeString>(), "Column type."},
        {"column_position",                            make_intrusive<DataTypeUInt64>(), "Ordinal position of a column in a table starting with 1."},
        {"default_kind",                               make_intrusive<DataTypeString>(), "Expression type (DEFAULT, MATERIALIZED, ALIAS) for the default value, or an empty string if it is not defined."},
        {"default_expression",                         make_intrusive<DataTypeString>(), "Expression for the default value, or an empty string if it is not defined."},
        {"column_bytes_on_disk",                       make_intrusive<DataTypeUInt64>(), "Total size of the column in bytes."},
        {"column_data_compressed_bytes",               make_intrusive<DataTypeUInt64>(), "Total size of compressed data in the column, in bytes."},
        {"column_data_uncompressed_bytes",             make_intrusive<DataTypeUInt64>(), "Total size of the decompressed data in the column, in bytes."},
        {"column_marks_bytes",                         make_intrusive<DataTypeUInt64>(), "The size of the column with marks, in bytes."},
        {"column_modification_time",                   make_intrusive<DataTypeNullable>(make_intrusive<DataTypeDateTime>()), "The last time the column was modified."},
        /// TODO: make adaptive codec selection inside projections observable, e.g. by extending the `mergeTreeCodecBlockCounts` table function.
    }
    )
{
}

struct StorageSystemProjectionPartsColumns::ColumnsProcessingState : StorageProcessingState
{
    struct ColumnInfo
    {
        String default_kind;
        String default_expression;
    };

    std::unordered_map<String, std::unordered_map<String, ColumnInfo>> projection_columns_info;
    QueryStatusPtr query_status;
};

StorageSystemPartsBase::StorageProcessingStatePtr StorageSystemProjectionPartsColumns::prepareStorage(
    ContextPtr context, const StoragesInfo & info, const std::vector<UInt8> & /*columns_mask*/)
{
    /// Parts may come from an older definition of the projection.
    if (!context->getAccess()->isGranted(AccessType::SHOW_COLUMNS, info.database, info.table))
        return nullptr;

    auto state = std::make_unique<ColumnsProcessingState>();
    state->query_status = context->getProcessListElement();

    auto storage_metadata = info.storage->getInMemoryMetadataPtr(context, false);
    size_t metadata_column_number = 0;
    for (const auto & projection : storage_metadata->getProjections())
    {
        auto & columns_info = state->projection_columns_info[projection.name];
        for (const auto & column : projection.metadata->getColumns())
        {
            /// The prepass alone can take a long time on a table with many projections or many columns.
            /// A partially filled `projection_columns_info` would report wrong defaults, so give up the whole storage instead.
            ++metadata_column_number;
            slowDownSystemPartsMetadataEnumeration(info.table, metadata_column_number);
            if (state->query_status && metadata_column_number % COLUMNS_CANCELLATION_CHECK_PERIOD == 0 && !state->query_status->checkTimeLimit())
                return nullptr;

            ColumnsProcessingState::ColumnInfo column_info;
            if (column.default_desc.expression)
            {
                column_info.default_kind = toString(column.default_desc.kind);
                column_info.default_expression = column.default_desc.expression->formatForLogging();
            }

            columns_info[column.name] = column_info;
        }
    }

    return state;
}

void StorageSystemProjectionPartsColumns::processPart(
    ContextPtr /*context*/,
    MutableColumns & columns,
    const std::vector<UInt8> & columns_mask,
    const StoragesInfo & info,
    const MergeTreeData::DataPartPtr & part,
    MergeTreeData::DataPartState part_state,
    bool has_state_column,
    StorageProcessingState & storage_state)
{
    auto & state = assert_cast<ColumnsProcessingState &>(storage_state);
    const auto & query_status = state.query_status;

    const auto * parent_part = part->getParentPart();
    chassert(parent_part);

    auto columns_size = part->getTotalColumnsSize();
    auto parent_columns_size = parent_part->getTotalColumnsSize();

    /// Don't count the reference held by the enumeration in the returned refcount.
    auto use_count = part.use_count() - 1;

    auto min_max_date = parent_part->getMinMaxDate();
    auto min_max_time = parent_part->getMinMaxTime();

    auto index_size_in_bytes = part->getIndexSizeInBytes();
    auto index_size_in_allocated_bytes = part->getIndexSizeInAllocatedBytes();

    using State = MergeTreeDataPartState;

    /// The rendered text is identical for every column of a part.
    String partition_str;
    if (columns_mask[0])
        partition_str = parent_part->partition.serializeToString(state.partition_key_samples.get(*parent_part));

    size_t column_position = 0;
    auto & columns_info = state.projection_columns_info[part->name];
    for (const auto & column : part->getColumns())
    {
        ++column_position;
        slowDownSystemPartsColumnsEnumeration(info.table, column_position);
        /// The limit stays exceeded, so the source stops before the next part as well.
        if (query_status && column_position % COLUMNS_CANCELLATION_CHECK_PERIOD == 0 && !query_status->checkTimeLimit())
            return;

        size_t src_index = 0;
        size_t res_index = 0;
        if (columns_mask[src_index])
        {
            columns[res_index]->insert(partition_str);
            ++res_index;
        }
        ++src_index;
        if (columns_mask[src_index])
        {
            columns[res_index]->insert(part->name);
            ++res_index;
        }
        ++src_index;
        if (columns_mask[src_index])
        {
            columns[res_index]->insert(part->getTypeName());
            ++res_index;
        }
        ++src_index;
        if (columns_mask[src_index])
        {
            columns[res_index]->insert(parent_part->name);
            ++res_index;
        }
        ++src_index;
        if (columns_mask[src_index])
        {
            columns[res_index]->insert(parent_part->uuid);
            ++res_index;
        }
        ++src_index;
        if (columns_mask[src_index])
        {
            columns[res_index]->insert(parent_part->getTypeName());
            ++res_index;
        }
        ++src_index;
        if (columns_mask[src_index])
        {
            columns[res_index]->insert(part_state == State::Active);
            ++res_index;
        }
        ++src_index;
        if (columns_mask[src_index])
        {
            columns[res_index]->insert(part->getMarksCount());
            ++res_index;
        }
        ++src_index;
        if (columns_mask[src_index])
        {
            columns[res_index]->insert(part->rows_count);
            ++res_index;
        }
        ++src_index;
        if (columns_mask[src_index])
        {
            columns[res_index]->insert(part->getBytesOnDisk());
            ++res_index;
        }
        ++src_index;
        if (columns_mask[src_index])
        {
            columns[res_index]->insert(columns_size.data_compressed);
            ++res_index;
        }
        ++src_index;
        if (columns_mask[src_index])
        {
            columns[res_index]->insert(columns_size.data_uncompressed);
            ++res_index;
        }
        ++src_index;
        if (columns_mask[src_index])
        {
            columns[res_index]->insert(columns_size.marks);
            ++res_index;
        }
        ++src_index;
        if (columns_mask[src_index])
        {
            columns[res_index]->insert(parent_part->getMarksCount());
            ++res_index;
        }
        ++src_index;
        if (columns_mask[src_index])
        {
            columns[res_index]->insert(parent_part->rows_count);
            ++res_index;
        }
        ++src_index;
        if (columns_mask[src_index])
        {
            columns[res_index]->insert(parent_part->getBytesOnDisk());
            ++res_index;
        }
        ++src_index;
        if (columns_mask[src_index])
        {
            columns[res_index]->insert(parent_columns_size.data_compressed);
            ++res_index;
        }
        ++src_index;
        if (columns_mask[src_index])
        {
            columns[res_index]->insert(parent_columns_size.data_uncompressed);
            ++res_index;
        }
        ++src_index;
        if (columns_mask[src_index])
        {
            columns[res_index]->insert(parent_columns_size.marks);
            ++res_index;
        }
        ++src_index;
        if (columns_mask[src_index])
        {
            columns[res_index]->insert(UInt64(part->modification_time));
            ++res_index;
        }
        ++src_index;
        if (columns_mask[src_index])
        {
            time_t remove_time = parent_part->remove_time.load(std::memory_order_relaxed);
            columns[res_index]->insert(static_cast<UInt64>(remove_time == std::numeric_limits<time_t>::max() ? 0 : remove_time));
            ++res_index;
        }
        ++src_index;

        if (columns_mask[src_index])
        {
            columns[res_index]->insert(UInt64(use_count));
            ++res_index;
        }
        ++src_index;

        if (columns_mask[src_index])
        {
            columns[res_index]->insert(min_max_date.first);
            ++res_index;
        }
        ++src_index;
        if (columns_mask[src_index])
        {
            columns[res_index]->insert(min_max_date.second);
            ++res_index;
        }
        ++src_index;
        if (columns_mask[src_index])
        {
            columns[res_index]->insert(static_cast<UInt32>(min_max_time.first));
            ++res_index;
        }
        ++src_index;
        if (columns_mask[src_index])
        {
            columns[res_index]->insert(static_cast<UInt32>(min_max_time.second));
            ++res_index;
        }
        ++src_index;

        if (columns_mask[src_index])
        {
            columns[res_index]->insert(parent_part->info.getPartitionId());
            ++res_index;
        }
        ++src_index;
        if (columns_mask[src_index])
        {
            columns[res_index]->insert(parent_part->info.min_block);
            ++res_index;
        }
        ++src_index;
        if (columns_mask[src_index])
        {
            columns[res_index]->insert(parent_part->info.max_block);
            ++res_index;
        }
        ++src_index;
        if (columns_mask[src_index])
        {
            columns[res_index]->insert(parent_part->info.level);
            ++res_index;
        }
        ++src_index;
        if (columns_mask[src_index])
        {
            columns[res_index]->insert(UInt64(parent_part->info.getDataVersion()));
            ++res_index;
        }
        ++src_index;
        if (columns_mask[src_index])
        {
            columns[res_index]->insert(index_size_in_bytes);
            ++res_index;
        }
        ++src_index;
        if (columns_mask[src_index])
        {
            columns[res_index]->insert(index_size_in_allocated_bytes);
            ++res_index;
        }
        ++src_index;

        if (columns_mask[src_index])
        {
            columns[res_index]->insert(info.database);
            ++res_index;
        }
        ++src_index;
        if (columns_mask[src_index])
        {
            columns[res_index]->insert(info.table);
            ++res_index;
        }
        ++src_index;
        if (columns_mask[src_index])
        {
            columns[res_index]->insert(info.engine);
            ++res_index;
        }
        ++src_index;
        if (columns_mask[src_index])
        {
            columns[res_index]->insert(part->getDataPartStorage().getDiskName());
            ++res_index;
        }
        ++src_index;
        if (columns_mask[src_index])
        {
            columns[res_index]->insert(part->getDataPartStorage().getFullPath());
            ++res_index;
        }
        ++src_index;

        if (columns_mask[src_index])
        {
            columns[res_index]->insert(column.name);
            ++res_index;
        }
        ++src_index;
        if (columns_mask[src_index])
        {
            columns[res_index]->insert(column.type->getName());
            ++res_index;
        }
        ++src_index;
        if (columns_mask[src_index])
        {
            columns[res_index]->insert(column_position);
            ++res_index;
        }
        ++src_index;

        auto column_info_it = columns_info.find(column.name);
        if (column_info_it != columns_info.end())
        {
            if (columns_mask[src_index])
            {
                columns[res_index]->insert(column_info_it->second.default_kind);
                ++res_index;
            }
            ++src_index;
            if (columns_mask[src_index])
            {
                columns[res_index]->insert(column_info_it->second.default_expression);
                ++res_index;
            }
            ++src_index;
        }
        else
        {
            if (columns_mask[src_index])
            {
                columns[res_index]->insertDefault();
                ++res_index;
            }
            ++src_index;
            if (columns_mask[src_index])
            {
                columns[res_index]->insertDefault();
                ++res_index;
            }
            ++src_index;
        }

        ColumnSize column_size;
        if (columns_mask[src_index] || columns_mask[src_index + 1] || columns_mask[src_index + 2] || columns_mask[src_index + 3])
            column_size = part->getColumnSize(column.name);

        if (columns_mask[src_index])
        {
            columns[res_index]->insert(column_size.data_compressed + column_size.marks);
            ++res_index;
        }
        ++src_index;
        if (columns_mask[src_index])
        {
            columns[res_index]->insert(column_size.data_compressed);
            ++res_index;
        }
        ++src_index;
        if (columns_mask[src_index])
        {
            columns[res_index]->insert(column_size.data_uncompressed);
            ++res_index;
        }
        ++src_index;
        if (columns_mask[src_index])
        {
            columns[res_index]->insert(column_size.marks);
            ++res_index;
        }
        ++src_index;
        if (columns_mask[src_index])
        {
            if (auto column_modification_time = part->getColumnModificationTime(column.name))
            {
                columns[res_index]->insert(UInt64(column_modification_time.value()));
                ++res_index;
            }
            else
            {
                columns[res_index]->insertDefault();
                ++res_index;
            }
        }
        ++src_index;

        if (has_state_column)
        {
            columns[res_index]->insert(IMergeTreeDataPart::stateString(part_state));
            ++res_index;
        }
    }
}

}

/// Register the source file of this system table for `system.documentation`.
namespace DB { REGISTER_SYSTEM_TABLE_SOURCE(StorageSystemProjectionPartsColumns) }
