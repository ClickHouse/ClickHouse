#if !defined(OS_WINDOWS)
#include <Access/Common/RowPolicyDefs.h>
#include <Access/ContextAccess.h>
#include <Columns/ColumnConst.h>
#include <Core/Block.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesNumber.h>
#include <IO/ReadBufferFromString.h>
#include <IO/WriteBufferFromString.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/executeQuery.h>
#include <Server/KafkaTable.h>
#include <Storages/MergeTree/MergeTreeData.h>
#include <Storages/MergeTree/MergeTreePartition.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Storages/StorageProxy.h>
#include <Storages/StorageReplicatedMergeTree.h>
#include <Storages/StorageSnapshot.h>
#include <IO/ReadHelpers.h>
#include <Common/quoteString.h>
#include <Common/QueryScope.h>
#include <Common/assert_cast.h>

#include <algorithm>

namespace DB
{
namespace ErrorCodes
{
    extern const int INCORRECT_DATA;
    extern const int TABLE_IS_BEING_RESTARTED;
}

namespace MergeTreeSetting
{
    extern const MergeTreeSettingsBool enable_block_number_column;
    extern const MergeTreeSettingsBool enable_block_offset_column;
}

UUID checkKafkaAccess(const ContextPtr & context, const KafkaEndpoint & endpoint, AccessType access)
{
    context->checkAccess(access, endpoint.table);
    const auto id = DatabaseCatalog::instance().getTable(endpoint.table, context)->getStorageID();
    if (context->getAccess()->getRowPolicyFilter(id.database_name, id.table_name, RowPolicyFilterType::SELECT_FILTER))
        throw Exception(ErrorCodes::INCORRECT_DATA, "Kafka does not support row policies on {}", id.getNameForLogs());
    return id.uuid;
}

void checkKafkaColumns(const NamesAndTypesList & columns)
{
    for (const auto & [name, type] : std::initializer_list<std::pair<const char *, const char *>>{
             {"topic", "String"},
             {"partition_id", "Int32"},
             {"batch_id", "UUID"},
             {"ordinal", "UInt32"},
             {"timestamp_ms", "Int64"},
             {"key", "Nullable(String)"},
             {"value", "Nullable(String)"},
             {"headers", "Array(Tuple(String, Nullable(String)))"}})
    {
        const auto column = columns.tryGetByName(name);
        if (!column || column->type->getName() != type)
            throw Exception(ErrorCodes::INCORRECT_DATA, "Kafka column {} must have type {}", name, type);
    }
}

void validateKafkaTable(const ContextPtr & context, const KafkaEndpoint & endpoint)
{
    auto storage = DatabaseCatalog::instance().getTable(endpoint.table, context);
    auto tree = castStorage<MergeTreeData>(storage, DeferredTable::Load);
    /// The producers' states are in Keeper.
    if (!tree || tree->merging_params.mode != MergeTreeData::MergingParams::Ordinary || !tree->supportsReplication())
        throw Exception(ErrorCodes::INCORRECT_DATA, "Kafka requires an ordinary ReplicatedMergeTree table");

    const auto settings = tree->getSettings();
    const auto metadata = tree->getInMemoryMetadataPtr(context, false);
    if (!(*settings)[MergeTreeSetting::enable_block_number_column] || !(*settings)[MergeTreeSetting::enable_block_offset_column])
        throw Exception(ErrorCodes::INCORRECT_DATA, "Kafka requires persistent block numbers and offsets");

    /// Blocks are ordered only within a physical partition, so all records of a logical one must be in the same.
    for (const auto & column : metadata->getColumnsRequiredForPartitionKey())
        if (column != "topic" && column != "partition_id")
            throw Exception(ErrorCodes::INCORRECT_DATA, "The partition key of a Kafka table can only use topic and partition_id, not {}", column);

    checkKafkaColumns(metadata->getColumns().getAllPhysical());
}

String getKafkaBucket(const ContextPtr & context, const KafkaEndpoint & endpoint, const KafkaKey & key)
{
    auto storage = DatabaseCatalog::instance().getTable(endpoint.table, context);
    auto tree = castStorage<MergeTreeData>(storage, DeferredTable::Load);

    Block block;
    const DataTypePtr topic_type = make_intrusive<DataTypeString>();
    block.insert({topic_type->createColumnConst(1, key.first)->convertToFullColumnIfConst(), topic_type, "topic"});
    const DataTypePtr partition_type = make_intrusive<DataTypeInt32>();
    block.insert({partition_type->createColumnConst(1, key.second)->convertToFullColumnIfConst(), partition_type, "partition_id"});

    const auto metadata = tree->getInMemoryMetadataPtr(context, false);
    MergeTreePartition result;
    result.create(metadata, std::move(block), 0, context);
    return result.getID(*tree);
}

MapWithMemoryTracking<String, Int64> getHighestKafkaBlocks(const ContextPtr & context, const KafkaEndpoint & endpoint)
{
    auto storage = DatabaseCatalog::instance().getTable(endpoint.table, context);
    auto tree = castStorage<MergeTreeData>(storage, DeferredTable::Load);
    MapWithMemoryTracking<String, Int64> result;
    for (const auto & [bucket, promoter] : tree->buildPromoters())
        result.emplace(bucket, promoter.getHighestBlock());
    return result;
}

std::optional<Int64> getEndOfRemovedBlocks(const ContextPtr & context, const KafkaEndpoint & endpoint, const String & bucket, Int64 block, Int64 last)
{
    auto storage = DatabaseCatalog::instance().getTable(endpoint.table, context);
    auto tree = castStorage<MergeTreeData>(storage, DeferredTable::Load);

    /// List the parts first. Those that appear later are known to the promoter.
    std::optional<Int64> next;
    for (const auto & part : tree->getDataPartsVectorForInternalUsage())
    {
        const auto & info = part->info;
        if (info.getPartitionId() == bucket && info.max_block >= block)
            next = std::min(next.value_or(info.min_block), info.min_block);
    }
    /// If the newest part was removed, nothing follows.
    if (!next)
        next = last + 1;
    /// It is here again.
    if (*next <= block)
        return {};
    const auto promoters = tree->buildPromoters();
    const auto promoter = promoters.find(bucket);
    if (promoter == promoters.end() || !promoter->second.canPromote(block - 1, *next))
        return {};
    return *next - 1;
}

ContextMutablePtr makeKafkaReadContext(const ContextPtr & global_context)
{
    auto result = Context::createCopy(global_context);
    result->makeQueryContext();
    result->setSetting("enable_parallel_replicas", Field(UInt64{0}));
    result->setSetting("use_query_cache", Field(UInt64{0}));
    /// Missing records would look like removed ones, so nothing in a profile may shorten or filter the result, or stop the query.
    result->setSetting("limit", Field(UInt64{0}));
    result->setSetting("offset", Field(UInt64{0}));
    result->setSetting("additional_table_filters", Field(Map{}));
    result->setSetting("additional_result_filter", Field(String{}));
    /// The amount of data is limited by the callers.
    for (const auto * name : {"max_rows_to_read", "max_bytes_to_read", "max_rows_to_read_leaf", "max_bytes_to_read_leaf", "max_result_rows",
                              "max_result_bytes", "max_rows_to_sort", "max_bytes_to_sort", "max_execution_time", "max_execution_time_leaf",
                              "max_partitions_to_read", "force_primary_key", "force_index_by_date"})
        result->setSetting(name, Field(UInt64{0}));
    return result;
}

KafkaKeeper getKafkaKeeper(const ContextPtr & context, const KafkaEndpoint & endpoint)
{
    auto storage = DatabaseCatalog::instance().getTable(endpoint.table, context);
    auto table = castStorage<StorageReplicatedMergeTree>(storage, DeferredTable::Load);
    if (!table)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Kafka requires a ReplicatedMergeTree table");
    return {table->getSessionForWrite(), table->getZooKeeperPath(), table->getStorageID().uuid};
}

bool isKafkaTableWritable(const ContextPtr & context, const KafkaEndpoint & endpoint)
{
    auto storage = DatabaseCatalog::instance().tryGetTable(endpoint.table, context);
    if (!storage)
        return false;
    auto table = castStorage<StorageReplicatedMergeTree>(storage, DeferredTable::Load);
    return table && !table->isTableReadOnly();
}

String executeKafkaQuery(ContextMutablePtr query_context, const String & sql)
{
    query_context->setCurrentQueryId("");
    auto scope = QueryScope::create(query_context);
    ReadBufferFromString input(sql);
    WriteBufferFromOwnString result;
    executeQuery(input, result, query_context, {});
    return std::move(result.str());
}

KafkaPin pinCompleteBlocks(
    const ContextMutablePtr & query_context, const KafkaEndpoint & endpoint, const String & bucket, const BlockRanges & gaps, Int64 first, Int64 last, size_t max_bytes)
{
    auto storage = DatabaseCatalog::instance().getTable(endpoint.table, query_context);
    auto tree = castStorage<MergeTreeData>(storage, DeferredTable::Load);
    const auto metadata = tree->getInMemoryMetadataPtr(query_context, false);
    checkKafkaColumns(metadata->getColumns().getAllPhysical());
    auto snapshot = tree->getStorageSnapshot(metadata, query_context);
    const auto & data = assert_cast<const MergeTreeData::SnapshotData &>(*snapshot->data);

    MergeTreeData::DataPartsVector parts;
    for (const auto & range : *data.parts)
    {
        const auto & info = range.data_part->info;
        if (info.max_block >= first && info.min_block <= last && info.getPartitionId() == bucket)
            parts.push_back(range.data_part);
    }
    std::ranges::sort(parts, {}, [](const auto & part) { return part->info.min_block; });

    Int64 next = first;
    size_t used = 0;
    double bytes = 0;
    double rows = 0;
    double selected_bytes = 0;
    for (auto part = parts.begin(); next <= last && (next == first || selected_bytes < static_cast<double>(max_bytes));)
    {
        while (part != parts.end() && (*part)->info.max_block < next)
            ++part;
        if (part != parts.end() && (*part)->info.min_block <= next)
        {
            /// Assume that the blocks of a part have a similar size.
            const auto & info = (*part)->info;
            const double part_bytes = static_cast<double>((*part)->getBytesUncompressedOnDisk());
            const double block_bytes = std::max(1.0, part_bytes / static_cast<double>(info.max_block - info.min_block + 1));
            const double affordable = std::max(1.0, (static_cast<double>(max_bytes) - selected_bytes) / block_bytes);
            const Int64 end = affordable < static_cast<double>(info.max_block - next) ? next + static_cast<Int64>(affordable) : info.max_block + 1;
            selected_bytes += block_bytes * static_cast<double>(end - next);
            bytes += part_bytes;
            rows += static_cast<double>((*part)->rows_count);
            next = end;
            used = part - parts.begin() + 1;
            continue;
        }
        auto gap = gaps.upper_bound(next);
        if (gap == gaps.begin() || (--gap)->second < next)
            break;
        next = gap->second + 1;
    }
    parts.resize(used);

    auto pinned = std::make_shared<MergeTreeData::SnapshotData>();
    pinned->storage = data.storage;
    pinned->mutations_snapshot = data.mutations_snapshot;
    pinned->parts = std::make_shared<RangesInDataParts>(parts);
    query_context->setPinnedStorageSnapshot(tree->getStorageID().uuid, snapshot->clone(std::move(pinned)));
    return {std::min(next - 1, last), rows > 0 ? bytes / rows : 0};
}

KafkaLogStart findKafkaLogStart(
    const ContextPtr & global_context, const KafkaEndpoint & endpoint, const String & bucket, const BlockRanges & gaps, Int64 first, Int64 last, const String & known_part)
{
    auto storage = DatabaseCatalog::instance().getTable(endpoint.table, global_context);
    auto tree = castStorage<MergeTreeData>(storage, DeferredTable::Load);
    auto parts = tree->getDataPartsVectorForInternalUsage();
    std::erase_if(parts, [&](const auto & part) { return part->info.getPartitionId() != bucket || part->info.max_block < first; });
    std::ranges::sort(parts, {}, [](const auto & part) { return part->info.min_block; });

    auto part = parts.begin();
    for (Int64 next = first; next <= last;)
    {
        while (part != parts.end() && (*part)->info.max_block < next)
            ++part;
        if (part != parts.end() && (*part)->info.min_block <= next)
        {
            const auto & info = (*part)->info;
            if ((*part)->rows_count == 0)
            {
                next = info.max_block + 1;
                continue;
            }
            if ((*part)->name == known_part || info.min_block == info.max_block)
                return {.block = next, .part = (*part)->name};
            /// It can be the result of a merge with a part that had no records anymore.
            const auto result = executeKafkaQuery(
                makeKafkaReadContext(global_context),
                fmt::format(
                    "SELECT min(_block_number)::Int64 FROM {} WHERE _part = {} HAVING count() > 0 FORMAT RowBinary",
                    endpoint.table.getFullTableName(),
                    quoteString((*part)->name)));
            if (result.empty())
            {
                if (!tree->getPartIfExists(info, {MergeTreeDataPartState::Active}))
                    throw Exception(ErrorCodes::TABLE_IS_BEING_RESTARTED, "Part {} was replaced in the meantime", (*part)->name);
                /// A lightweight `DELETE` hides all of its rows.
                next = info.max_block + 1;
                continue;
            }
            ReadBufferFromString in(result);
            Int64 block;
            readBinaryLittleEndian(block, in);
            return {.block = std::clamp(block, next, last + 1), .part = (*part)->name};
        }
        auto gap = gaps.upper_bound(next);
        if (gap == gaps.begin() || (--gap)->second < next)
            return {.block = next, .is_missing = true, .part = {}};
        next = gap->second + 1;
    }
    return {.block = last + 1, .part = {}};
}
}
#endif
