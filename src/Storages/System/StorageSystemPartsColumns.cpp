#include <Storages/System/StorageSystemPartsColumns.h>
#include <Interpreters/Context.h>
#include <Interpreters/ProcessList.h>
#include <Storages/System/SystemTableSourceRegistry.h>

#include <Common/assert_cast.h>
#include <Common/escapeForFileName.h>
#include <Columns/ColumnArray.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnsNumber.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/DataTypeDateTime.h>
#include <DataTypes/DataTypeDate.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeNested.h>
#include <Common/FieldVisitorToString.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/NestedUtils.h>
#include <DataTypes/DataTypeUUID.h>
#include <DataTypes/DataTypeTuple.h>
#include <Common/FieldVisitorConvertToNumber.h>
#include <Storages/VirtualColumnUtils.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Databases/IDatabase.h>

namespace DB
{

namespace
{

/// Appends rows to an `Array` output column directly into its nested column, without building a `Field`.
/// A writer over nullptr stands for a column that is not selected.
template <typename NestedColumn>
class ArrayColumnWriter
{
public:
    explicit ArrayColumnWriter(IColumn * column)
        : array(column ? &assert_cast<ColumnArray &>(*column) : nullptr)
        , data(array ? &assert_cast<NestedColumn &>(array->getData()) : nullptr)
    {
    }

    explicit operator bool() const { return array != nullptr; }

    NestedColumn & getData() { return *data; }

    void insertString(std::string_view value) { data->insertData(value.data(), value.size()); }

    void finishRow()
    {
        if (array)
            array->getOffsets().push_back(data->size());
    }

private:
    ColumnArray * array;
    NestedColumn * data;
};

}

StorageSystemPartsColumns::StorageSystemPartsColumns(const StorageID & table_id_)
    : StorageSystemPartsBase(table_id_,
    ColumnsDescription{
        {"partition",                                  make_intrusive<DataTypeString>(), "The partition name."},
        {"name",                                       make_intrusive<DataTypeString>(), "Name of the data part."},
        {"uuid",                                       make_intrusive<DataTypeUUID>(), "The parts UUID."},
        {"part_type",                                  make_intrusive<DataTypeString>(), "The data part storing format. "
            "Possible values: Wide — Each column is stored in a separate file in a filesystem, Compact — All columns are stored in one file in a filesystem."},
        {"active",                                     make_intrusive<DataTypeUInt8>(), "Flag that indicates whether the data part is active. If a data part is active, it's used in a table. Otherwise, it's deleted. Inactive data parts remain after merging."},
        {"marks",                                      make_intrusive<DataTypeUInt64>(), "The number of marks. To get the approximate number of rows in a data part, multiply marks by the index granularity (usually 8192) (this hint does not work for adaptive granularity)."},
        {"rows",                                       make_intrusive<DataTypeUInt64>(), "The number of rows."},
        {"bytes_on_disk",                              make_intrusive<DataTypeUInt64>(), "Total size of all the data part files in bytes."},
        {"data_compressed_bytes",                      make_intrusive<DataTypeUInt64>(), "Total size of compressed data in the data part. All the auxiliary files (for example, files with marks) are not included."},
        {"data_uncompressed_bytes",                    make_intrusive<DataTypeUInt64>(), "Total size of uncompressed data in the data part. All the auxiliary files (for example, files with marks) are not included."},
        {"marks_bytes",                                make_intrusive<DataTypeUInt64>(),"The size of the file with marks."},
        {"modification_time",                          make_intrusive<DataTypeDateTime>(), "The time the directory with the data part was modified. This usually corresponds to the time of data part creation."},
        {"remove_time",                                make_intrusive<DataTypeDateTime>(), "The time when the data part became inactive."},
        {"refcount",                                   make_intrusive<DataTypeUInt32>(), "The number of places where the data part is used. A value greater than 2 indicates that the data part is used in queries or merges."},
        {"min_date",                                   make_intrusive<DataTypeDate>(), "The minimum value for the Date column if that is included in the partition key."},
        {"max_date",                                   make_intrusive<DataTypeDate>(), "The maximum value for the Date column if that is included in the partition key."},
        {"min_time",                                   make_intrusive<DataTypeDateTime>(), "The minimum value for the DateTime column if that is included in the partition key."},
        {"max_time",                                   make_intrusive<DataTypeDateTime>(), "The maximum value for the DateTime column if that is included in the partition key."},
        {"partition_id",                               make_intrusive<DataTypeString>(), "ID of the partition."},
        {"min_block_number",                           make_intrusive<DataTypeInt64>(),  "The minimum number of data parts that make up the current part after merging."},
        {"max_block_number",                           make_intrusive<DataTypeInt64>(),  "The maximum number of data parts that make up the current part after merging."},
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
        {"column_data_compressed_bytes",               make_intrusive<DataTypeUInt64>(), "Total size of the compressed data in the column, in bytes."},
        {"column_data_uncompressed_bytes",             make_intrusive<DataTypeUInt64>(), "Total size of the decompressed data in the column, in bytes."},
        {"column_marks_bytes",                         make_intrusive<DataTypeUInt64>(), "The size of the marks for column, in bytes."},
        {"column_modification_time",                   make_intrusive<DataTypeNullable>(make_intrusive<DataTypeDateTime>()), "The last time the column was modified."},
        {"column_ttl_min",                             make_intrusive<DataTypeNullable>(make_intrusive<DataTypeDateTime>()), "The minimum value of the calculated TTL expression of the column."},
        {"column_ttl_max",                             make_intrusive<DataTypeNullable>(make_intrusive<DataTypeDateTime>()), "The maximum value of the calculated TTL expression of the column."},
        {"statistics",                                 make_intrusive<DataTypeArray>(make_intrusive<DataTypeString>()), "The statistics of the column."},
        {"estimates.min",                              make_intrusive<DataTypeNullable>(make_intrusive<DataTypeString>()), "Estimated minimum value of the column."},
        {"estimates.max",                              make_intrusive<DataTypeNullable>(make_intrusive<DataTypeString>()), "Estimated maximum value of the column."},
        {"estimates.cardinality",                      make_intrusive<DataTypeNullable>(make_intrusive<DataTypeUInt64>()), "Estimated cardinality of the column."},
        {"estimates.null_count",                       make_intrusive<DataTypeNullable>(make_intrusive<DataTypeUInt64>()), "Estimated number of NULL values in the column."},
        {"estimates.default_count",                    make_intrusive<DataTypeNullable>(make_intrusive<DataTypeUInt64>()), "Estimated number of rows equal to the column's storage default value (NULL for Nullable columns, 0 / '' / [] / ... for non-Nullable). NULL when no basic statistic is available."},
        {"serialization_kind",                         make_intrusive<DataTypeString>(), "Kind of serialization of a column"},
        {"substreams",                                 make_intrusive<DataTypeArray>(make_intrusive<DataTypeString>()), "Names of substreams to which column is serialized"},
        {"filenames",                                  make_intrusive<DataTypeArray>(make_intrusive<DataTypeString>()), "Names of files for each substream of a column respectively"},
        {"subcolumns.names",                           make_intrusive<DataTypeArray>(make_intrusive<DataTypeString>()), "Names of subcolumns of a column"},
        {"subcolumns.types",                           make_intrusive<DataTypeArray>(make_intrusive<DataTypeString>()), "Types of subcolumns of a column"},
        {"subcolumns.serializations",                  make_intrusive<DataTypeArray>(make_intrusive<DataTypeString>()), "Kinds of serialization of subcolumns of a column"},
        {"subcolumns.bytes_on_disk",                   make_intrusive<DataTypeArray>(make_intrusive<DataTypeUInt64>()), "Sizes in bytes for each subcolumn"},
        {"subcolumns.data_compressed_bytes",           make_intrusive<DataTypeArray>(make_intrusive<DataTypeUInt64>()), "Sizes of the compressed data for each subcolumn, in bytes"},
        {"subcolumns.data_uncompressed_bytes",         make_intrusive<DataTypeArray>(make_intrusive<DataTypeUInt64>()), "Sizes of the decompressed data for each subcolumn, in bytes"},
        {"subcolumns.marks_bytes",                     make_intrusive<DataTypeArray>(make_intrusive<DataTypeUInt64>()), "Sizes of the marks for each subcolumn of a column, in bytes"},
    }
    )
{
}

struct StorageSystemPartsColumns::ColumnsProcessingState : StorageProcessingState
{
    struct ColumnInfo
    {
        String default_kind;
        String default_expression;
    };

    std::unordered_map<String, ColumnInfo> columns_info;
    QueryStatusPtr query_status;
};

StorageSystemPartsBase::StorageProcessingStatePtr StorageSystemPartsColumns::prepareStorage(
    ContextPtr context, const StoragesInfo & info, const std::vector<UInt8> & /*columns_mask*/)
{
    auto state = std::make_unique<ColumnsProcessingState>();
    state->query_status = context->getProcessListElement();

    auto metadata_snapshot = info.storage->getInMemoryMetadataPtr(context, false);
    size_t metadata_column_number = 0;
    for (const auto & column : metadata_snapshot->getColumns())
    {
        /// The prepass alone can take a long time on a table with many columns.
        /// A partially filled `columns_info` would report wrong defaults, so give up the whole storage instead.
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

        state->columns_info[column.name] = column_info;
    }

    return state;
}

void StorageSystemPartsColumns::processPart(
    ContextPtr context,
    MutableColumns & columns,
    const std::vector<UInt8> & columns_mask,
    const StoragesInfo & info,
    const MergeTreeData::DataPartPtr & part,
    MergeTreeData::DataPartState part_state,
    bool has_state_column,
    StorageProcessingState & storage_state)
{
    auto component_guard = Coordination::setCurrentComponent("StorageSystemPartsColumns::processPart");

    auto & state = assert_cast<ColumnsProcessingState &>(storage_state);
    const auto & query_status = state.query_status;
    const auto & columns_info = state.columns_info;

    auto columns_size = part->getTotalColumnsSize();

    /// Don't count the reference held by the enumeration in the returned refcount.
    auto use_count = part.use_count() - 1;

    auto min_max_date = part->getMinMaxDate();
    auto min_max_time = part->getMinMaxTime();

    auto index_size_in_bytes = part->getIndexSizeInBytes();
    auto index_size_in_allocated_bytes = part->getIndexSizeInAllocatedBytes();
    EstimatesPtr estimates;

    /// Lazy initialize statistics estimates if they are queried.
    auto find_estimate = [&](const auto & column_name)
    {
        if (!estimates)
            estimates = part->getEstimates();

        return estimates->find(column_name);
    };

    /// The estimates of a part loaded from disk do not have the cardinality, because computing it for every
    /// column of a part is relatively expensive, so it is computed from the statistics if it is queried.
    /// The estimates of a new part have it, see `ColumnsStatistics::getEstimates`.
    std::optional<ColumnsStatistics> loaded_statistics;
    auto find_statistics = [&](const auto & column_name)
    {
        if (!loaded_statistics.has_value())
            loaded_statistics = part->loadStatistics({}, context->getStatisticsCache().get());

        return loaded_statistics->find(column_name);
    };

    using State = MergeTreeDataPartState;

    /// The rendered text is identical for every column of a part; resolving the key per column
    /// re-enters the uncached patch branch of PartitionKeySamples::get once per column.
    String partition_str;
    if (columns_mask[0])
        partition_str = part->partition.serializeToString(state.partition_key_samples.get(*part));

    const auto data_settings = info.data->getSettings();

    size_t column_position = 0;
    for (const auto & column : part->getColumns())
    {
        ++column_position;
        slowDownSystemPartsColumnsEnumeration(info.table, column_position);
        /// The limit stays exceeded, so the source stops before the next part as well.
        if (query_status && column_position % COLUMNS_CANCELLATION_CHECK_PERIOD == 0 && !query_status->checkTimeLimit())
            return;

        size_t src_index = 0;
        size_t res_index = 0;

        /// Returns the next output column, or nullptr if it is not selected.
        auto next_column = [&]() -> IColumn *
        {
            IColumn * res = nullptr;
            if (columns_mask[src_index])
            {
                res = columns[res_index].get();
                ++res_index;
            }
            ++src_index;
            return res;
        };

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
            columns[res_index]->insert(part->uuid);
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
            columns[res_index]->insert(UInt64(part->modification_time));
            ++res_index;
        }
        ++src_index;
        if (columns_mask[src_index])
        {
            time_t remove_time = part->remove_time.load(std::memory_order_relaxed);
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
            columns[res_index]->insert(part->info.getPartitionId());
            ++res_index;
        }
        ++src_index;
        if (columns_mask[src_index])
        {
            columns[res_index]->insert(part->info.min_block);
            ++res_index;
        }
        ++src_index;
        if (columns_mask[src_index])
        {
            columns[res_index]->insert(part->info.max_block);
            ++res_index;
        }
        ++src_index;
        if (columns_mask[src_index])
        {
            columns[res_index]->insert(part->info.level);
            ++res_index;
        }
        ++src_index;
        if (columns_mask[src_index])
        {
            columns[res_index]->insert(UInt64(part->info.getDataVersion()));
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
            /// The full path changes at clean up thread, so do not read it if parts can be deleted or renamed, avoid the race.
            if (part_state != State::Deleting && part_state != State::DeleteOnDestroy && part_state != State::Temporary && part_state != State::PreActive)
            {
                columns[res_index]->insert(part->getDataPartStorage().getFullPath());
                ++res_index;
            }
            else
            {
                columns[res_index]->insertDefault();
                ++res_index;
            }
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
        bool column_has_ttl = part->ttl_infos.columns_ttl.contains(column.name);
        if (columns_mask[src_index])
        {
            if (column_has_ttl)
            {
                columns[res_index]->insert(static_cast<UInt32>(part->ttl_infos.columns_ttl[column.name].min));
                ++res_index;
            }
            else
            {
                columns[res_index]->insertDefault();
                ++res_index;
            }
        }
        ++src_index;
        if (columns_mask[src_index])
        {
            if (column_has_ttl)
            {
                columns[res_index]->insert(static_cast<UInt32>(part->ttl_infos.columns_ttl[column.name].max));
                ++res_index;
            }
            else
            {
                columns[res_index]->insertDefault();
                ++res_index;
            }
        }
        ++src_index;

        if (ArrayColumnWriter<ColumnString> statistics(next_column()); statistics)
        {
            auto estimate_it = find_estimate(column.name);
            if (estimate_it != estimates->end())
            {
                for (const auto & type : estimate_it->second.types)
                    statistics.insertString(toString(type));
            }

            statistics.finishRow();
        }

        if (columns_mask[src_index])
        {
            auto estimate_it = find_estimate(column.name);
            if (estimate_it != estimates->end() && estimate_it->second.estimated_min.has_value())
            {
                columns[res_index]->insert(applyVisitor(FieldVisitorToString(), estimate_it->second.estimated_min.value()));
                ++res_index;
            }
            else
            {
                columns[res_index]->insertDefault();
                ++res_index;
            }
        }
        ++src_index;

        if (columns_mask[src_index])
        {
            auto estimate_it = find_estimate(column.name);
            if (estimate_it != estimates->end() && estimate_it->second.estimated_max.has_value())
            {
                columns[res_index]->insert(applyVisitor(FieldVisitorToString(), estimate_it->second.estimated_max.value()));
                ++res_index;
            }
            else
            {
                columns[res_index]->insertDefault();
                ++res_index;
            }
        }
        ++src_index;

        if (columns_mask[src_index])
        {
            /// The statistics are read only if the column has statistics with the cardinality.
            auto estimate_it = find_estimate(column.name);
            std::optional<UInt64> cardinality;
            if (estimate_it != estimates->end())
            {
                const auto & estimate = estimate_it->second;
                if (estimate.estimated_cardinality)
                {
                    cardinality = estimate.estimated_cardinality;
                }
                else if (estimate.types.contains(StatisticsType::Uniq) || estimate.types.contains(StatisticsType::UniqV2))
                {
                    auto statistics_it = find_statistics(column.name);
                    if (statistics_it != loaded_statistics->end() && statistics_it->second->hasCardinality())
                        cardinality = statistics_it->second->estimateCardinality();
                }
            }

            if (cardinality)
            {
                columns[res_index]->insert(*cardinality);
                ++res_index;
            }
            else
            {
                columns[res_index]->insertDefault();
                ++res_index;
            }
        }
        ++src_index;

        if (columns_mask[src_index])
        {
            auto estimate_it = find_estimate(column.name);
            if (estimate_it != estimates->end() && estimate_it->second.estimated_null_count.has_value())
            {
                columns[res_index]->insert(estimate_it->second.estimated_null_count.value());
                ++res_index;
            }
            else
            {
                columns[res_index]->insertDefault();
                ++res_index;
            }
        }
        ++src_index;

        if (columns_mask[src_index])
        {
            auto estimate_it = find_estimate(column.name);
            if (estimate_it != estimates->end() && estimate_it->second.estimated_default_count.has_value())
            {
                columns[res_index]->insert(estimate_it->second.estimated_default_count.value());
                ++res_index;
            }
            else
            {
                columns[res_index]->insertDefault();
                ++res_index;
            }
        }
        ++src_index;

        auto serialization = part->getSerialization(column.name);
        if (columns_mask[src_index])
        {
            columns[res_index]->insert(ISerialization::kindStackToString(serialization->getKindStack()));
            ++res_index;
        }
        ++src_index;

        ArrayColumnWriter<ColumnString> substreams(next_column());
        ArrayColumnWriter<ColumnString> filenames(next_column());

        if (substreams || filenames)
        {
            if (column.type->hasDynamicSubcolumns() && !part->getColumnsSubstreams().empty())
            {
                for (const auto & substream : part->getColumnsSubstreams().getColumnSubstreams(column_position - 1))
                {
                    if (substreams)
                        substreams.insertString(substream);
                    if (filenames)
                        filenames.insertString(IMergeTreeDataPart::getStreamNameOrHash(substream, ".bin", part->checksums).value_or(""));
                }
            }
            else
            {
                ISerialization::StreamFileNameSettings stream_file_name_settings(*data_settings);
                serialization->enumerateStreams([&](const auto & subpath)
                {
                    if (substreams)
                        substreams.insertString(ISerialization::getFileNameForStream(column.name, subpath, stream_file_name_settings));
                    if (filenames)
                        filenames.insertString(IMergeTreeDataPart::getStreamNameForColumn(column.name, subpath, ".bin", part->checksums, data_settings).value_or(""));
                });
            }

            substreams.finishRow();
            filenames.finishRow();
        }

        ArrayColumnWriter<ColumnString> subcolumn_names(next_column());
        ArrayColumnWriter<ColumnString> subcolumn_types(next_column());
        ArrayColumnWriter<ColumnString> subcolumn_serializations(next_column());
        ArrayColumnWriter<ColumnUInt64> subcolumn_bytes_on_disk(next_column());
        ArrayColumnWriter<ColumnUInt64> subcolumn_data_compressed_bytes(next_column());
        ArrayColumnWriter<ColumnUInt64> subcolumn_data_uncompressed_bytes(next_column());
        ArrayColumnWriter<ColumnUInt64> subcolumn_marks_bytes(next_column());
        NamesAndTypesList subcolumns;

        const bool need_subcolumn_sizes = subcolumn_bytes_on_disk || subcolumn_data_compressed_bytes || subcolumn_data_uncompressed_bytes || subcolumn_marks_bytes;

        if (subcolumn_names || subcolumn_types || subcolumn_serializations || need_subcolumn_sizes)
        {
            IDataType::forEachSubcolumn([&](const auto & subpath, const auto & name, const auto & data)
            {
                /// We count only final subcolumns, which are represented by files on disk
                /// and skip intermediate subcolumns of types Tuple and Nested.
                if (isTuple(data.type) || isNested(data.type))
                    return;

                /// Skip ephemeral subcolumns that don't store any real data.
                if (ISerialization::isEphemeralSubcolumn(subpath, subpath.size()))
                    return;

                if (subcolumn_names)
                    subcolumn_names.insertString(name);
                if (subcolumn_types)
                    subcolumn_types.insertString(data.type->getName());
                if (subcolumn_serializations)
                    subcolumn_serializations.insertString(ISerialization::kindStackToString(data.serialization->getKindStack()));

                if (!need_subcolumn_sizes)
                    return;

                subcolumns.emplace_back(column.name, name, column.type, data.type);
            }, ISerialization::SubstreamData(serialization).withType(column.type));

            /// Through the part, as the readers take it, and for all sub-columns of the column at once: a sub-column stored
            /// in a shared file has no file of its own to measure, and one reader lists the streams of all of them.
            if (need_subcolumn_sizes)
            {
                for (const auto & size : part->getSubcolumnSizes(subcolumns))
                {
                    if (subcolumn_bytes_on_disk)
                        subcolumn_bytes_on_disk.getData().insertValue(size.data_compressed + size.marks);
                    if (subcolumn_data_compressed_bytes)
                        subcolumn_data_compressed_bytes.getData().insertValue(size.data_compressed);
                    if (subcolumn_data_uncompressed_bytes)
                        subcolumn_data_uncompressed_bytes.getData().insertValue(size.data_uncompressed);
                    if (subcolumn_marks_bytes)
                        subcolumn_marks_bytes.getData().insertValue(size.marks);
                }
            }

            subcolumn_names.finishRow();
            subcolumn_types.finishRow();
            subcolumn_serializations.finishRow();
            subcolumn_bytes_on_disk.finishRow();
            subcolumn_data_compressed_bytes.finishRow();
            subcolumn_data_uncompressed_bytes.finishRow();
            subcolumn_marks_bytes.finishRow();
        }

        if (has_state_column)
        {
            columns[res_index]->insert(IMergeTreeDataPart::stateString(part_state));
            ++res_index;
        }
    }
}

}

/// Register the source file of this system table for `system.documentation`.
namespace DB { REGISTER_SYSTEM_TABLE_SOURCE(StorageSystemPartsColumns) }
