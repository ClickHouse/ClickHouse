#include <vector>
#include <base/getFQDNOrHostName.h>
#include <Common/config_version.h>
#include <Common/DateLUTImpl.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/DataTypeDateTime.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <DataTypes/DataTypeDate.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypeEnum.h>
#include <DataTypes/DataTypeUUID.h>
#include <Interpreters/Context.h>
#include <Storages/MergeTree/IMergeTreeDataPart.h>
#include <Storages/MergeTree/MergeTreeData.h>
#include <Interpreters/PartLog.h>
#include <Interpreters/ProfileEventsExt.h>

#include <Common/CurrentThread.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int NOT_IMPLEMENTED;
}

PartLogElement::MergeReasonType PartLogElement::getMergeReasonType(MergeType merge_type)
{
    switch (merge_type)
    {
        case MergeType::Regular:
            return REGULAR_MERGE;
        case MergeType::TTLDelete:
            return TTL_DELETE_MERGE;
        case MergeType::TTLRecompress:
            return TTL_RECOMPRESS_MERGE;
        case MergeType::TTLDrop:
            return TTL_DROP_MERGE;
        case MergeType::TTLGroupBy:
            return TTL_GROUP_BY_MERGE;
        case MergeType::TTLClearIndex:
            return TTL_CLEAR_INDEX_MERGE;
    }

    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Unknown MergeType {}", static_cast<UInt64>(merge_type));
}

PartLogElement::PartMergeAlgorithm PartLogElement::getMergeAlgorithm(MergeAlgorithm merge_algorithm_)
{
    switch (merge_algorithm_)
    {
        case MergeAlgorithm::Undecided:
            return UNDECIDED;
        case MergeAlgorithm::Horizontal:
            return HORIZONTAL;
        case MergeAlgorithm::Vertical:
            return VERTICAL;
    }

    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Unknown MergeAlgorithm {}", static_cast<UInt64>(merge_algorithm_));
}

ColumnsDescription PartLogElement::getColumnsDescription()
{
    auto event_type_datatype = make_intrusive<DataTypeEnum8>(
        DataTypeEnum8::Values
        {
            {"NewPart",       static_cast<Int8>(NEW_PART)},
            {"MergeParts",    static_cast<Int8>(MERGE_PARTS)},
            {"DownloadPart",  static_cast<Int8>(DOWNLOAD_PART)},
            {"RemovePart",    static_cast<Int8>(REMOVE_PART)},
            {"MutatePart",    static_cast<Int8>(MUTATE_PART)},
            {"MovePart",      static_cast<Int8>(MOVE_PART)},
            {"MergePartsStart", static_cast<Int8>(MERGE_PARTS_START)},
            {"MutatePartStart", static_cast<Int8>(MUTATE_PART_START)},
        }
    );

    auto merge_reason_datatype = make_intrusive<DataTypeEnum8>(
        DataTypeEnum8::Values
        {
            {"NotAMerge",           static_cast<Int8>(NOT_A_MERGE)},
            {"RegularMerge",        static_cast<Int8>(REGULAR_MERGE)},
            {"TTLDeleteMerge",      static_cast<Int8>(TTL_DELETE_MERGE)},
            {"TTLRecompressMerge",  static_cast<Int8>(TTL_RECOMPRESS_MERGE)},
            {"TTLDropMerge",        static_cast<Int8>(TTL_DROP_MERGE)},
            {"TTLGroupByMerge",     static_cast<Int8>(TTL_GROUP_BY_MERGE)},
            {"TTLClearIndexMerge",  static_cast<Int8>(TTL_CLEAR_INDEX_MERGE)},
        }
    );

    auto merge_algorithm_datatype = make_intrusive<DataTypeEnum8>(
        DataTypeEnum8::Values
        {
            {"Undecided",  static_cast<Int8>(UNDECIDED)},
            {"Horizontal", static_cast<Int8>(HORIZONTAL)},
            {"Vertical",   static_cast<Int8>(VERTICAL)},
        }
    );

    auto low_cardinality_string = make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>());

    ColumnsWithTypeAndName columns_with_type_and_name;

    return ColumnsDescription
    {
        {"hostname", make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>()), "Hostname of the server executing the query."},
        {"clickhouse_version", make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>()), "Version of the ClickHouse server that produced the row."},
        {"system_processor", make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>()), "CPU architecture of the ClickHouse server that produced the row."},
        {"query_id", make_intrusive<DataTypeString>(), "Identifier of the INSERT query that created this data part."},
        {"event_type", std::move(event_type_datatype),
            "Type of the event that occurred with the data part. "
            "Can have one of the following values: "
            "NewPart — Inserting of a new data part, "
            "MergePartsStart — Merging of data parts has started, "
            "MergeParts — Merging of data parts has finished, "
            "DownloadPart — Downloading a data part, "
            "RemovePart — Removing or detaching a data part: after a merge or mutation, by [DETACH PARTITION](/reference/statements/alter/partition#detach-partitionpart), DROP PARTITION or TRUNCATE, or when the table is dropped. "
            "MutatePartStart — Mutating of a data part has started, "
            "MutatePart — Mutating of a data part has finished, "
            "MovePart — Moving the data part from the one disk to another one."},
        {"merge_reason", std::move(merge_reason_datatype),
            "The reason for the event with type MERGE_PARTS. Can have one of the following values: "
            "NotAMerge — The current event has the type other than MERGE_PARTS, "
            "RegularMerge — Some regular merge, "
            "TTLDeleteMerge, TTLDropMerge — Cleaning up expired data. "
            "TTLGroupByMerge — Aggregating expired rows by a `GROUP BY` rule of the table TTL. "
            "TTLRecompressMerge — Recompressing data part with the. "
            "TTLClearIndexMerge — Clearing expired skip index files. "},
        {"merge_algorithm", std::move(merge_algorithm_datatype), "Merge algorithm for the event with type MERGE_PARTS. Can have one of the following values: Undecided, Horizontal, Vertical"},
        {"event_date", make_intrusive<DataTypeDate>(), "Event date."},
        {"event_time", make_intrusive<DataTypeDateTime>(), "Event time."},
        {"event_time_microseconds", make_intrusive<DataTypeDateTime64>(6), "Event time with microseconds precision."},

        {"duration_ms", make_intrusive<DataTypeUInt64>(), "Duration of this operation."},

        {"database", make_intrusive<DataTypeString>(), "Name of the database the data part is in."},
        {"table", make_intrusive<DataTypeString>(), "Name of the table the data part is in."},
        {"table_uuid", make_intrusive<DataTypeUUID>(), "UUID of the table the data part belongs to."},
        {"part_name", make_intrusive<DataTypeString>(), "Name of the data part."},
        {"partition_id", make_intrusive<DataTypeString>(), "ID of the partition that the data part was inserted to. The column takes the `all` value if the partitioning is by `tuple()`."},
        {"partition", make_intrusive<DataTypeString>(), "The partition name."},
        {"part_type", make_intrusive<DataTypeString>(), "The type of the part. Possible values: Wide and Compact."},
        {"part_storage_type", make_intrusive<DataTypeString>(), "The type of `DataPartStorage`. Possible values: `Packed` - most part files are stored in a single archive (projections and a few service files such as `txn_version.txt` are written separately), `Full` - each file is stored separately."},
        {"disk_name", make_intrusive<DataTypeString>(), "The disk name data part lies on."},
        {"path_on_disk", make_intrusive<DataTypeString>(), "Absolute path to the folder with data part files."},

        {"rows", make_intrusive<DataTypeUInt64>(), "The number of rows in the data part."},
        {"size_in_bytes", make_intrusive<DataTypeUInt64>(), "Size of the data part on disk in bytes."},

        /// Merge-specific info
        {"merged_from", make_intrusive<DataTypeArray>(make_intrusive<DataTypeString>()), "An array of the source parts names which the current part was made up from."},
        {"bytes_uncompressed", make_intrusive<DataTypeUInt64>(), "Uncompressed size of the resulting part in bytes."},
        {"read_rows", make_intrusive<DataTypeUInt64>(), "The number of rows was read during the merge."},
        {"read_bytes", make_intrusive<DataTypeUInt64>(), "The number of bytes was read during the merge."},
        {"peak_memory_usage", make_intrusive<DataTypeUInt64>(), "The maximum amount of used during merge RAM"},
        {"deduplication_block_ids", make_intrusive<DataTypeArray>(make_intrusive<DataTypeString>()), "An array of block IDs used for deduplication when inserting this part."},

        /// Is there an error during the execution or commit
        {"error", make_intrusive<DataTypeUInt16>(), "The error code of the occurred exception."},
        {"exception", make_intrusive<DataTypeString>(), "Text message of the occurred error."},

        /// Mutation IDs
        {"mutation_ids", make_intrusive<DataTypeArray>(make_intrusive<DataTypeString>()), "An array of mutation IDs applied to the source part (merged_from) for the event with type MUTATE_PART_START and MUTATE_PART."},

        {"ProfileEvents", make_intrusive<DataTypeMap>(low_cardinality_string, make_intrusive<DataTypeUInt64>()), "All the profile events captured during this operation."},

        {"projections_duration_ms", make_intrusive<DataTypeMap>(low_cardinality_string, make_intrusive<DataTypeUInt64>()), "Per-projection merge/rebuild duration in milliseconds."},

        {"data_skipping_indices_stats", make_intrusive<DataTypeMap>(low_cardinality_string, make_intrusive<DataTypeTuple>(
            DataTypes{
                make_intrusive<DataTypeEnum8>(DataTypeEnum8::Values{
                    {"Calculated", static_cast<Int8>(DataSkippingIndexWriteStats::Mode::Calculated)},
                    {"Merged", static_cast<Int8>(DataSkippingIndexWriteStats::Mode::Merged)},
                    {"Copied", static_cast<Int8>(DataSkippingIndexWriteStats::Mode::Copied)}}),
                make_intrusive<DataTypeUInt64>(),
                make_intrusive<DataTypeUInt64>(),
                make_intrusive<DataTypeUInt64>(),
                make_intrusive<DataTypeUInt64>(),
                make_intrusive<DataTypeUInt64>()},
            Names{"mode", "rows", "bytes", "temporary_bytes", "build_us", "merge_us"})),
            "The cost of writing each data skipping index into the new part, by the name of the index. "
            "`mode` is `Calculated` if the index was calculated from the rows of the part, `Merged` if it was merged from the indexes "
            "of the source parts and `Copied` if a mutation copied it without a change into a new packed archive (`skp_idx.packed`) "
            "because it calculated another index of the archive. `rows` is the number of rows the index was calculated from, `bytes` is the size of the index files in the part, "
            "`temporary_bytes` is the size of the temporary files written and removed by the operation, such as the temporary segments of "
            "a text index, `build_us` and `merge_us` are the times to calculate the index and to merge its data in microseconds."},
    };
}

NamesAndAliases PartLogElement::getNamesAndAliases()
{
    return
    {
        {"ProfileEvents.Names", {make_intrusive<DataTypeArray>(make_intrusive<DataTypeString>())}, "mapKeys(ProfileEvents)"},
        {"ProfileEvents.Values", {make_intrusive<DataTypeArray>(make_intrusive<DataTypeUInt64>())}, "mapValues(ProfileEvents)"},
        {"name", {make_intrusive<DataTypeString>()}, "part_name"},
    };
}

void PartLogElement::appendToBlock(MutableColumns & columns) const
{
    size_t i = 0;

    columns[i++]->insert(getFQDNOrHostName());
    columns[i++]->insert(VERSION_STRING);
    columns[i++]->insert(SYSTEM_PROCESSOR);
    columns[i++]->insert(query_id);
    columns[i++]->insert(event_type);
    columns[i++]->insert(merge_reason);
    columns[i++]->insert(merge_algorithm);
    columns[i++]->insert(DateLUT::instance().toDayNum(event_time).toUnderType());
    columns[i++]->insert(event_time);
    columns[i++]->insert(event_time_microseconds);
    columns[i++]->insert(duration_ms);

    columns[i++]->insert(database_name);
    columns[i++]->insert(table_name);
    columns[i++]->insert(table_uuid);
    columns[i++]->insert(part_name);
    columns[i++]->insert(partition_id);
    columns[i++]->insert(partition);
    columns[i++]->insert(part_format.part_type.toString());
    columns[i++]->insert(part_format.storage_type.toString());
    columns[i++]->insert(disk_name);
    columns[i++]->insert(path_on_disk);

    columns[i++]->insert(rows);
    columns[i++]->insert(bytes_compressed_on_disk);

    Array source_part_names_array;
    source_part_names_array.reserve(source_part_names.size());
    for (const auto & name : source_part_names)
        source_part_names_array.push_back(name);

    columns[i++]->insert(source_part_names_array);

    columns[i++]->insert(bytes_uncompressed);
    columns[i++]->insert(rows_read);
    columns[i++]->insert(bytes_read_uncompressed);
    columns[i++]->insert(peak_memory_usage);

    Array deduplication_block_ids_array;
    deduplication_block_ids_array.reserve(deduplication_block_ids.size());
    for (const auto & id : deduplication_block_ids)
        deduplication_block_ids_array.push_back(id);
    columns[i++]->insert(deduplication_block_ids_array);

    columns[i++]->insert(error);
    columns[i++]->insert(exception);

    Array mutation_ids_array;
    mutation_ids_array.reserve(mutation_ids.size());
    for (const auto & id : mutation_ids)
        mutation_ids_array.push_back(id);
    columns[i++]->insert(mutation_ids_array);

    if (profile_counters)
    {
        auto * column = columns[i++].get();
        ProfileEvents::dumpToMapColumn(*profile_counters, column, true);
    }
    else
    {
        columns[i++]->insertDefault();
    }

    {
        Map map;
        for (const auto & [name, duration] : projections_duration_ms)
            map.push_back(Tuple{name, duration});
        columns[i++]->insert(map);
    }

    {
        Map map;
        map.reserve(data_skipping_indices_stats.size());
        for (const auto & [name, stats] : data_skipping_indices_stats)
            map.push_back(Tuple{name, Tuple{static_cast<Int64>(stats.mode), stats.rows, stats.bytes, stats.temporary_bytes, stats.build_us, stats.merge_us}});
        columns[i++]->insert(map);
    }
}

void PartLogElement::fillDataSkippingIndicesStats(const IMergeTreeDataPart & part, const DataSkippingIndexWriteStatsByName & stats_of_part)
{
    data_skipping_indices_stats = stats_of_part;
    for (auto & [index_name, stats] : data_skipping_indices_stats)
    {
        auto size = part.getSecondaryIndexSize(index_name);
        stats.bytes = size.data_compressed + size.marks;
    }
}

bool PartLog::addNewPartsImpl(
    ContextPtr current_context, const PartLog::PartLogEntries & parts, std::vector<Strings> deduplication_block_ids, const ExecutionStatus & execution_status)
{
    if (parts.empty())
        return true;

    std::shared_ptr<PartLog> part_log;

    try
    {
        auto table_id = parts.front().part->storage.getStorageID();
        part_log = current_context->getPartLog(); // assume parts belong to the same table
        if (!part_log)
            return false;

        auto query_id = CurrentThread::getQueryId();
        PartitionKeySamples partition_key_samples;

        for (size_t i = 0; i < parts.size(); ++i)
        {
            const auto & part_log_entry = parts[i];
            const auto & part = part_log_entry.part;
            const auto data_skipping_indices_stats = part->extractSkipIndexWriteStats();

            part_log->add([&](PartLogElement & element)
            {
                if (!query_id.empty())
                    element.query_id.insert(0, query_id.data(), query_id.size());

                element.event_type = PartLogElement::NEW_PART;

                // construct event_time and event_time_microseconds using the same time point
                // so that the two times will always be equal up to a precision of a second.
                const auto time_now = std::chrono::system_clock::now();
                element.event_time = timeInSeconds(time_now);
                element.event_time_microseconds = timeInMicroseconds(time_now);
                element.duration_ms = part_log_entry.elapsed_ns / 1000000;

                element.database_name = table_id.database_name;
                element.table_name = table_id.table_name;
                element.table_uuid = table_id.uuid;
                element.partition_id = part->info.getPartitionId();
                element.partition = part->partition.serializeToString(partition_key_samples.get(*part));
                element.part_name = part->name;
                element.disk_name = part->getDataPartStorage().getDiskName();
                element.path_on_disk = part->getDataPartStorage().getFullPath();
                element.deduplication_block_ids = deduplication_block_ids.empty() ? Strings() : deduplication_block_ids[i];
                element.part_format = part->getFormat();

                element.bytes_compressed_on_disk = part->getBytesOnDisk();
                element.bytes_uncompressed = part->getBytesUncompressedOnDisk();
                element.rows = part->rows_count;

                element.error = static_cast<UInt16>(execution_status.code);
                element.exception = execution_status.message;

                if (part_log_entry.profile_counters)
                    element.profile_counters = *part_log_entry.profile_counters;

                element.fillDataSkippingIndicesStats(*part, data_skipping_indices_stats);
            });
        }
    }
    catch (...)
    {
        tryLogCurrentException(part_log ? part_log->log : getLogger("PartLog"), __PRETTY_FUNCTION__);
        return false;
    }

    return true;
}

bool PartLog::addNewParts(
    ContextPtr current_context, const PartLog::PartLogEntries & parts, const ExecutionStatus & execution_status)
{
    return addNewPartsImpl(current_context, parts, {}, execution_status);
}

bool PartLog::addNewPart(ContextPtr context_, const PartLog::PartLogEntry & part, Strings block_ids, const ExecutionStatus & execution_status)
{
    return addNewPartsImpl(context_, {part}, {std::move(block_ids)}, execution_status);
}

PartLog::PartLogEntries PartLog::createPartLogEntries(const MutableDataPartsVector & parts, UInt64 elapsed_ns, ProfileCountersSnapshotPtr profile_counters)
{
    PartLogEntries part_log_entries;
    part_log_entries.reserve(parts.size());

    for (const auto & part : parts)
        part_log_entries.emplace_back(part, elapsed_ns, profile_counters);

    return part_log_entries;
}

}
