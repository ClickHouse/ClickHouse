#include <Storages/System/StorageSystemProjectionParts.h>
#include <Interpreters/Context.h>
#include <Interpreters/ProcessList.h>
#include <Storages/System/SystemTableSourceRegistry.h>

#include <Common/escapeForFileName.h>
#include <Columns/ColumnString.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/DataTypeDateTime.h>
#include <DataTypes/DataTypeDate.h>
#include <DataTypes/DataTypeUUID.h>
#include <Storages/VirtualColumnUtils.h>
#include <Databases/IDatabase.h>
#include <Common/Hex.h>

namespace DB
{

StorageSystemProjectionParts::StorageSystemProjectionParts(const StorageID & table_id_)
    : StorageSystemPartsBase(table_id_,
    ColumnsDescription{
        {"partition",                                   make_intrusive<DataTypeString>(), "The partition name."},
        {"name",                                        make_intrusive<DataTypeString>(), "Name of the data part."},
        {"part_type",                                   make_intrusive<DataTypeString>(), "The data part storing format. Possible Values: Wide (a file per column) and Compact (a single file for all columns)."},
        {"parent_name",                                 make_intrusive<DataTypeString>(), "The name of the source (parent) data part."},
        {"parent_uuid",                                 make_intrusive<DataTypeUUID>(),   "The UUID of the source (parent) data part."},
        {"parent_part_type",                            make_intrusive<DataTypeString>(), "The source (parent) data part storing format."},
        {"active",                                      make_intrusive<DataTypeUInt8>(),  "Flag that indicates whether the data part is active. If a data part is active, it's used in a table. Otherwise, it's about to be deleted. Inactive data parts appear after merging and mutating operations."},
        {"marks",                                       make_intrusive<DataTypeUInt64>(), "The number of marks. To get the approximate number of rows in a data part, multiply marks by the index granularity (usually 8192) (this hint does not work for adaptive granularity)."},
        {"rows",                                        make_intrusive<DataTypeUInt64>(), "The number of rows."},
        {"files",                                       make_intrusive<DataTypeUInt64>(), "The number of files in the data part."},
        {"bytes_on_disk",                               make_intrusive<DataTypeUInt64>(), "Total size of all the data part files in bytes."},
        {"data_compressed_bytes",                       make_intrusive<DataTypeUInt64>(), "Total size of compressed data in the data part. All the auxiliary files (for example, files with marks) are not included."},
        {"data_uncompressed_bytes",                     make_intrusive<DataTypeUInt64>(), "Total size of uncompressed data in the data part. All the auxiliary files (for example, files with marks) are not included."},
        {"marks_bytes",                                 make_intrusive<DataTypeUInt64>(), "The size of the file with marks."},
        {"parent_marks",                                make_intrusive<DataTypeUInt64>(), "The number of marks in the source (parent) part."},
        {"parent_rows",                                 make_intrusive<DataTypeUInt64>(), "The number of rows in the source (parent) part."},
        {"parent_bytes_on_disk",                        make_intrusive<DataTypeUInt64>(), "Total size of all the source (parent) data part files in bytes."},
        {"parent_data_compressed_bytes",                make_intrusive<DataTypeUInt64>(), "Total size of compressed data in the source (parent) data part."},
        {"parent_data_uncompressed_bytes",              make_intrusive<DataTypeUInt64>(), "Total size of uncompressed data in the source (parent) data part."},
        {"parent_marks_bytes",                          make_intrusive<DataTypeUInt64>(), "The size of the file with marks in the source (parent) data part."},
        {"modification_time",                           make_intrusive<DataTypeDateTime>(), "The time the directory with the data part was modified. This usually corresponds to the time of data part creation."},
        {"remove_time",                                 make_intrusive<DataTypeDateTime>(), "The time when the data part became inactive."},
        {"refcount",                                    make_intrusive<DataTypeUInt32>(), "The number of places where the data part is used. A value greater than 2 indicates that the data part is used in queries or merges."},
        {"min_date",                                    make_intrusive<DataTypeDate>(), "The minimum value of the date key in the data part."},
        {"max_date",                                    make_intrusive<DataTypeDate>(), "The maximum value of the date key in the data part."},
        {"min_time",                                    make_intrusive<DataTypeDateTime>(), "The minimum value of the date and time key in the data part."},
        {"max_time",                                    make_intrusive<DataTypeDateTime>(), "The maximum value of the date and time key in the data part."},
        {"partition_id",                                make_intrusive<DataTypeString>(), "ID of the partition."},
        {"min_block_number",                            make_intrusive<DataTypeInt64>(),  "The minimum number of data parts that make up the current part after merging."},
        {"max_block_number",                            make_intrusive<DataTypeInt64>(),  "The maximum number of data parts that make up the current part after merging."},
        {"level",                                       make_intrusive<DataTypeUInt32>(), "Depth of the merge tree. Zero means that the current part was created by insert rather than by merging other parts."},
        {"data_version",                                make_intrusive<DataTypeUInt64>(), "Number that is used to determine which mutations should be applied to the data part (mutations with a version higher than data_version)."},
        {"primary_key_bytes_in_memory",                 make_intrusive<DataTypeUInt64>(), "The amount of memory (in bytes) used by primary key values."},
        {"primary_key_bytes_in_memory_allocated",       make_intrusive<DataTypeUInt64>(), "The amount of memory (in bytes) reserved for primary key values."},
        {"is_frozen",                                   make_intrusive<DataTypeUInt8>(),  "Flag that shows that a partition data backup exists. 1, the backup exists. 0, the backup does not exist. "},

        {"database",                                    make_intrusive<DataTypeString>(), "Name of the database."},
        {"table",                                       make_intrusive<DataTypeString>(), "Name of the table."},
        {"engine",                                      make_intrusive<DataTypeString>(), "Name of the table engine without parameters."},
        {"disk_name",                                   make_intrusive<DataTypeString>(), "Name of a disk that stores the data part."},
        {"path",                                        make_intrusive<DataTypeString>(), "Absolute path to the folder with data part files."},

        {"hash_of_all_files",                           make_intrusive<DataTypeString>(), "sipHash128 of compressed files."},
        {"hash_of_uncompressed_files",                  make_intrusive<DataTypeString>(), "sipHash128 of uncompressed files (files with marks, index file etc.)."},
        {"uncompressed_hash_of_compressed_files",       make_intrusive<DataTypeString>(), "sipHash128 of data in the compressed files as if they were uncompressed."},

        {"delete_ttl_info_min",                         make_intrusive<DataTypeDateTime>(), "The minimum value of the date and time key for TTL DELETE rule."},
        {"delete_ttl_info_max",                         make_intrusive<DataTypeDateTime>(), "The maximum value of the date and time key for TTL DELETE rule."},

        {"move_ttl_info.expression",                    make_intrusive<DataTypeArray>(make_intrusive<DataTypeString>()), "Array of expressions. Each expression defines a TTL MOVE rule."},
        {"move_ttl_info.min",                           make_intrusive<DataTypeArray>(make_intrusive<DataTypeDateTime>()), "Array of date and time values. Each element describes the minimum key value for a TTL MOVE rule."},
        {"move_ttl_info.max",                           make_intrusive<DataTypeArray>(make_intrusive<DataTypeDateTime>()), "Array of date and time values. Each element describes the maximum key value for a TTL MOVE rule."},

        {"default_compression_codec",                   make_intrusive<DataTypeString>(), "The name of the codec used to compress this data part (in case when there is no explicit codec for columns). `UNKNOWN` means this codec could not be recovered exactly from the part metadata."},

        {"recompression_ttl_info.expression",           make_intrusive<DataTypeArray>(make_intrusive<DataTypeString>()),   "The TTL expression."},
        {"recompression_ttl_info.min",                  make_intrusive<DataTypeArray>(make_intrusive<DataTypeDateTime>()), "The minimum value of the calculated TTL expression within this part. Used to understand whether we have at least one row with expired TTL."},
        {"recompression_ttl_info.max",                  make_intrusive<DataTypeArray>(make_intrusive<DataTypeDateTime>()), "The maximum value of the calculated TTL expression within this part. Used to understand whether we have all rows with expired TTL."},

        {"group_by_ttl_info.expression",                make_intrusive<DataTypeArray>(make_intrusive<DataTypeString>()),   "The TTL expression."},
        {"group_by_ttl_info.min",                       make_intrusive<DataTypeArray>(make_intrusive<DataTypeDateTime>()), "The minimum value of the calculated TTL expression within this part. Used to understand whether we have at least one row with expired TTL."},
        {"group_by_ttl_info.max",                       make_intrusive<DataTypeArray>(make_intrusive<DataTypeDateTime>()), "The maximum value of the calculated TTL expression within this part. Used to understand whether we have all rows with expired TTL."},

        {"rows_where_ttl_info.expression",              make_intrusive<DataTypeArray>(make_intrusive<DataTypeString>()),   "The TTL expression."},
        {"rows_where_ttl_info.min",                     make_intrusive<DataTypeArray>(make_intrusive<DataTypeDateTime>()), "The minimum value of the calculated TTL expression within this part. Used to understand whether we have at least one row with expired TTL."},
        {"rows_where_ttl_info.max",                     make_intrusive<DataTypeArray>(make_intrusive<DataTypeDateTime>()), "The maximum value of the calculated TTL expression within this part. Used to understand whether we have all rows with expired TTL."},

        {"export_ttl_info.expression",                  make_intrusive<DataTypeArray>(make_intrusive<DataTypeString>()), "Array of expressions. Each expression defines a TTL EXPORT TO TABLE rule."},
        {"export_ttl_info.min",                         make_intrusive<DataTypeArray>(make_intrusive<DataTypeDateTime>()), "Array of date and time values. Each element describes the minimum key value for a TTL EXPORT TO TABLE rule."},
        {"export_ttl_info.max",                         make_intrusive<DataTypeArray>(make_intrusive<DataTypeDateTime>()), "Array of date and time values. Each element describes the maximum key value for a TTL EXPORT TO TABLE rule. When it is in the past, all rows of the part have expired and the part is exported."},

        {"is_broken",                                   make_intrusive<DataTypeUInt8>(), "Whether projection part is broken"},
        {"exception_code",                              make_intrusive<DataTypeInt32>(), "Exception message explaining broken state of the projection part"},
        {"exception",                                   make_intrusive<DataTypeString>(), "Exception code explaining broken state of the projection part"},
    })
{
}

void StorageSystemProjectionParts::processPart(
    ContextPtr /*context*/,
    MutableColumns & columns,
    const std::vector<UInt8> & columns_mask,
    const StoragesInfo & info,
    const MergeTreeData::DataPartPtr & part,
    MergeTreeData::DataPartState part_state,
    bool has_state_column,
    StorageProcessingState & storage_state)
{
    using State = MergeTreeDataPartState;

    const auto * parent_part = part->getParentPart();
    chassert(parent_part);

    ColumnSize columns_size = part->getTotalColumnsSize();
    ColumnSize parent_columns_size = parent_part->getTotalColumnsSize();

    size_t src_index = 0;
    size_t res_index = 0;
    if (columns_mask[src_index])
    {
        columns[res_index]->insert(parent_part->partition.serializeToString(storage_state.partition_key_samples.get(*parent_part)));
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
        columns[res_index]->insert(part->checksums.files.size());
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
        columns[res_index]->insert(static_cast<UInt64>(part->modification_time));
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

    /// Don't count the reference held by the enumeration in the returned refcount.
    if (columns_mask[src_index])
    {
        columns[res_index]->insert(static_cast<UInt64>(part.use_count() - 1));
        ++res_index;
    }
    ++src_index;

    auto min_max_date = parent_part->getMinMaxDate();
    auto min_max_time = parent_part->getMinMaxTime();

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
        columns[res_index]->insert(static_cast<UInt64>(parent_part->info.getDataVersion()));
        ++res_index;
    }
    ++src_index;
    if (columns_mask[src_index])
    {
        columns[res_index]->insert(part->getIndexSizeInBytes());
        ++res_index;
    }
    ++src_index;
    if (columns_mask[src_index])
    {
        columns[res_index]->insert(part->getIndexSizeInAllocatedBytes());
        ++res_index;
    }
    ++src_index;
    if (columns_mask[src_index])
    {
        columns[res_index]->insert(parent_part->is_frozen.load(std::memory_order_relaxed));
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

    {
        MinimalisticDataPartChecksums helper;
        if (columns_mask[src_index] || columns_mask[src_index + 1] || columns_mask[src_index + 2])
            helper.computeTotalChecksums(part->checksums);

        if (columns_mask[src_index])
        {
            auto checksum = helper.hash_of_all_files;
            columns[res_index]->insert(getHexUIntLowercase(checksum));
            ++res_index;
        }
        ++src_index;
        if (columns_mask[src_index])
        {
            auto checksum = helper.hash_of_uncompressed_files;
            columns[res_index]->insert(getHexUIntLowercase(checksum));
            ++res_index;
        }
        ++src_index;
        if (columns_mask[src_index])
        {
            auto checksum = helper.uncompressed_hash_of_compressed_files;
            columns[res_index]->insert(getHexUIntLowercase(checksum));
            ++res_index;
        }
        ++src_index;
    }

    /// delete_ttl_info
    if (columns_mask[src_index])
    {
        columns[res_index]->insert(static_cast<UInt32>(part->ttl_infos.table_ttl.min));
        ++res_index;
    }
    ++src_index;
    if (columns_mask[src_index])
    {
        columns[res_index]->insert(static_cast<UInt32>(part->ttl_infos.table_ttl.max));
        ++res_index;
    }
    ++src_index;

    auto add_ttl_info_map = [&](const TTLInfoMap & ttl_info_map)
    {
        Array expression_array;
        Array min_array;
        Array max_array;
        if (columns_mask[src_index])
            expression_array.reserve(ttl_info_map.size());
        if (columns_mask[src_index + 1])
            min_array.reserve(ttl_info_map.size());
        if (columns_mask[src_index + 2])
            max_array.reserve(ttl_info_map.size());
        for (const auto & [expression, ttl_info] : ttl_info_map)
        {
            if (columns_mask[src_index])
                expression_array.emplace_back(expression);
            if (columns_mask[src_index + 1])
                min_array.push_back(static_cast<UInt32>(ttl_info.min));
            if (columns_mask[src_index + 2])
                max_array.push_back(static_cast<UInt32>(ttl_info.max));
        }
        if (columns_mask[src_index])
        {
            columns[res_index]->insert(expression_array);
            ++res_index;
        }
        ++src_index;
        if (columns_mask[src_index])
        {
            columns[res_index]->insert(min_array);
            ++res_index;
        }
        ++src_index;
        if (columns_mask[src_index])
        {
            columns[res_index]->insert(max_array);
            ++res_index;
        }
        ++src_index;
    };

    add_ttl_info_map(part->ttl_infos.moves_ttl);

    if (columns_mask[src_index])
    {
        if (part->default_codec_is_approximate)
        {
            columns[res_index]->insert("UNKNOWN");
            ++res_index;
        }
        else if (part->default_codec)
        {
            columns[res_index]->insert(part->default_codec->getCodecDescription()->formatForLogging());
            ++res_index;
        }
        else
        {
            columns[res_index]->insertDefault();
            ++res_index;
        }
    }
    ++src_index;

    add_ttl_info_map(part->ttl_infos.recompression_ttl);
    add_ttl_info_map(part->ttl_infos.group_by_ttl);
    add_ttl_info_map(part->ttl_infos.rows_where_ttl);
    add_ttl_info_map(part->ttl_infos.exports_ttl);

    {
        if (columns_mask[src_index])
        {
            columns[res_index]->insert(part->is_broken.load(std::memory_order_relaxed));
            ++res_index;
        }
        ++src_index;

        if (part->is_broken)
        {
            std::lock_guard lock(part->broken_reason_mutex);
            if (columns_mask[src_index])
            {
                columns[res_index]->insert(part->exception_code);
                ++res_index;
            }
            ++src_index;
            if (columns_mask[src_index])
            {
                columns[res_index]->insert(part->exception);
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
    }

    /// _state column should be the latest.
    /// Do not use part->getState*, it can be changed from different thread
    if (has_state_column)
    {
        columns[res_index]->insert(IMergeTreeDataPart::stateString(part_state));
        ++res_index;
    }
}

}

/// Register the source file of this system table for `system.documentation`.
namespace DB { REGISTER_SYSTEM_TABLE_SOURCE(StorageSystemProjectionParts) }
