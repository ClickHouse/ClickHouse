#include <Access/Common/RowPolicyDefs.h>
#include <Access/ContextAccess.h>
#include <Columns/ColumnConst.h>
#include <Core/Block.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesNumber.h>
#include <IO/ReadBufferFromString.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteBufferFromVector.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/executeQuery.h>
#include <Server/Kafka/KafkaTable.h>
#include <Storages/MergeTree/MergeTreeData.h>
#include <Storages/MergeTree/MergeTreePartition.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Storages/StorageProxy.h>
#include <Storages/StorageReplicatedMergeTree.h>
#include <Storages/StorageSnapshot.h>
#include <IO/ReadHelpers.h>
#include <Common/DateLUT.h>
#include <Common/DateLUTImpl.h>
#include <Common/quoteString.h>
#include <Common/QueryScope.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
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
    extern const MergeTreeSettingsBool assign_kafka_offsets;
    extern const MergeTreeSettingsBool enable_block_number_column;
    extern const MergeTreeSettingsBool enable_block_offset_column;
}

bool KafkaEndpoint::hasTopic(std::string_view topic) const
{
    return std::ranges::any_of(topics, [&](std::string_view name)
    {
        return name.ends_with('*') ? topic.starts_with(name.substr(0, name.size() - 1)) : topic == name;
    });
}

UUID checkKafkaAccess(const ContextPtr & context, const KafkaEndpoint & endpoint, AccessType access)
{
    context->checkAccess(access, endpoint.table);
    const auto id = DatabaseCatalog::instance().getTable(endpoint.table, context)->getStorageID();
    if (context->getAccess()->getRowPolicyFilter(id.database_name, id.table_name, RowPolicyFilterType::SELECT_FILTER))
        throw Exception(ErrorCodes::INCORRECT_DATA, "Kafka does not support row policies on {}", id.getNameForLogs());
    return id.uuid;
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
    /// Without it consumers could miss the rows of an SQL `INSERT`.
    if (!(*settings)[MergeTreeSetting::assign_kafka_offsets])
        throw Exception(ErrorCodes::INCORRECT_DATA, "Kafka requires a table with the setting assign_kafka_offsets = 1");

    /// See `KafkaPartitionId`. All records of a logical partition must be in the same bucket.
    const auto & partition_key = metadata->getPartitionKey();
    bool is_valid = !partition_key.column_names.empty() && partition_key.column_names[0] == "toDate(inserted_at)";
    for (size_t i = 1; is_valid && i < partition_key.column_names.size(); ++i)
        is_valid = isInteger(partition_key.data_types[i]) && partition_key.column_names[i].find("inserted_at") == String::npos;
    for (const auto & column : metadata->getColumnsRequiredForPartitionKey())
        is_valid = is_valid && (column == "topic" || column == "partition_id" || column == "inserted_at");
    if (!is_valid)
        throw Exception(
            ErrorCodes::INCORRECT_DATA,
            "The partition key of a Kafka table must be toDate(inserted_at), or a tuple of it and integer expressions of topic and partition_id");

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
    /// Any day.
    const DataTypePtr time_type = make_intrusive<DataTypeDateTime64>(3, "UTC");
    block.insert({time_type->createColumnConstWithDefaultValue(1)->convertToFullColumnIfConst(), time_type, "inserted_at"});

    const auto metadata = tree->getInMemoryMetadataPtr(context, false);
    MergeTreePartition result;
    result.create(metadata, std::move(block), 0, context);
    return KafkaPartitionId::parse(result.getID(*tree)).bucket;
}

KafkaPartitionId KafkaPartitionId::parse(const String & partition_id)
{
    constexpr size_t date_length = 8;
    UInt32 date = 0;
    if (partition_id.size() < date_length || !tryParse(date, partition_id.data(), date_length)
        || (partition_id.size() > date_length && partition_id[date_length] != '-'))
        throw Exception(ErrorCodes::INCORRECT_DATA, "Partition {} of a Kafka table does not begin with a date", partition_id);
    return {
        .bucket = partition_id.size() == date_length ? "all" : partition_id.substr(date_length + 1),
        .day = DateLUT::instance("UTC").YYYYMMDDToDayNum(date).toUnderType()};
}

String KafkaPartitionId::toString() const
{
    const auto date = DateLUT::instance("UTC").toNumYYYYMMDD(DayNum(static_cast<UInt16>(day)));
    return bucket == "all" ? fmt::format("{}", date) : fmt::format("{}-{}", date, bucket);
}

void addBlockRange(BlockRanges & ranges, Int64 first, Int64 last)
{
    auto it = ranges.upper_bound(first);
    if (it != ranges.begin() && std::prev(it)->second >= first - 1)
        --it;
    while (it != ranges.end() && it->first <= last + 1)
    {
        first = std::min(first, it->first);
        last = std::max(last, it->second);
        it = ranges.erase(it);
    }
    ranges.emplace(first, last);
}

MapWithMemoryTracking<String, Int64> getKafkaBeginnings(const ContextPtr & context, const KafkaEndpoint & endpoint)
{
    auto component_guard = Coordination::setCurrentComponent("getKafkaBeginnings");
    const auto keeper = getKafkaKeeper(context, endpoint);
    Coordination::Stat stat;
    const auto partition_ids = keeper.client->getChildren(zkutil::joinZooKeeperPath(keeper.table_path, "block_numbers"), &stat);
    /// Every creation and every removal of a child increments the version.
    const bool is_complete = stat.cversion == stat.numChildren;
    MapWithMemoryTracking<String, Int64> result;
    for (const auto & partition_id : partition_ids)
    {
        const auto id = KafkaPartitionId::parse(partition_id);
        const Int64 begin = is_complete ? id.position(0) : 0;
        const auto [it, _] = result.try_emplace(id.bucket, begin);
        it->second = std::min(it->second, begin);
    }
    return result;
}

KafkaPromoters::KafkaPromoters(const ContextPtr & context, const KafkaEndpoint & endpoint)
{
    /// The log of the table cannot be read before the table has started with a new session.
    getKafkaKeeper(context, endpoint);
    auto storage = DatabaseCatalog::instance().getTable(endpoint.table, context);
    auto tree = castStorage<MergeTreeData>(storage, DeferredTable::Load);
    for (auto & [partition_id, promoter] : tree->buildPromoters())
    {
        const auto id = KafkaPartitionId::parse(partition_id);
        buckets[id.bucket].emplace(id.day, std::move(promoter));
    }
}

bool KafkaPromoters::isEmptyBetween(const String & bucket, Int64 from, Int64 to) const
{
    const auto days = buckets.find(bucket);
    if (days == buckets.end())
        return true;
    for (const auto & [day, promoter] : days->second)
    {
        const Int64 begin = day * kafka_blocks_per_day;
        const Int64 after = std::max(from - begin, Int64{-1});
        const Int64 before = std::min(to - begin, kafka_blocks_per_day);
        if (after + 1 < before && !promoter.canPromote(after, before))
            return false;
    }
    return true;
}

MapWithMemoryTracking<String, Int64> KafkaPromoters::highestBlocks() const
{
    MapWithMemoryTracking<String, Int64> result;
    for (const auto & [bucket, days] : buckets)
        for (const auto & [day, promoter] : days)
            if (const Int64 block = promoter.getHighestBlock(); block >= 0)
                result[bucket] = day * kafka_blocks_per_day + block;
    return result;
}

namespace
{
struct BucketPart
{
    MergeTreeData::DataPartPtr part;
    Int64 first;
    Int64 last;
};

/// In the order of their blocks.
VectorWithMemoryTracking<BucketPart> getBucketParts(const MergeTreeData::DataPartsVector & parts, const String & bucket)
{
    VectorWithMemoryTracking<BucketPart> result;
    for (const auto & part : parts)
    {
        /// Most parts of a table with many buckets are of another one.
        if (bucket != "all" && !part->info.getPartitionId().ends_with(bucket))
            continue;
        const auto id = KafkaPartitionId::parse(part->info.getPartitionId());
        if (id.bucket == bucket)
            result.push_back({part, id.position(part->info.min_block), id.position(part->info.max_block)});
    }
    std::ranges::sort(result, {}, &BucketPart::first);
    return result;
}
}

std::optional<Int64> getEndOfRemovedBlocks(const ContextPtr & context, const KafkaEndpoint & endpoint, const String & bucket, Int64 block, Int64 last)
{
    auto storage = DatabaseCatalog::instance().getTable(endpoint.table, context);
    auto tree = castStorage<MergeTreeData>(storage, DeferredTable::Load);

    /// List the parts first. Those that appear later are known to the promoter.
    std::optional<Int64> next;
    for (const auto & part : getBucketParts(tree->getDataPartsVectorForInternalUsage(), bucket))
        if (part.last >= block)
            next = std::min(next.value_or(part.first), part.first);
    /// If the newest part was removed, nothing follows.
    if (!next)
        next = last + 1;
    /// It is here again.
    if (*next <= block)
        return {};
    if (!KafkaPromoters(context, endpoint).isEmptyBetween(bucket, block - 1, *next))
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
    /// A query can list all partitions of an endpoint.
    result->setSetting("max_query_size", Field(UInt64{1} << 30));
    for (const auto * name : {"max_ast_elements", "max_expanded_ast_elements"})
        result->setSetting(name, Field(UInt64{1} << 30));
    return result;
}

KafkaKeeper getKafkaKeeper(const ContextPtr & context, const KafkaEndpoint & endpoint)
{
    auto storage = DatabaseCatalog::instance().getTable(endpoint.table, context);
    auto table = castStorage<StorageReplicatedMergeTree>(storage, DeferredTable::Load);
    if (!table)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Kafka requires a ReplicatedMergeTree table");
    return {table->getZooKeeperAndAssertNotReadonly(), table->getZooKeeperPath(), table->getStorageID().uuid};
}

bool isKafkaTableWritable(const ContextPtr & context, const KafkaEndpoint & endpoint)
{
    auto storage = DatabaseCatalog::instance().tryGetTable(endpoint.table, context);
    if (!storage)
        return false;
    auto table = castStorage<StorageReplicatedMergeTree>(storage, DeferredTable::Load);
    return table && !table->isTableReadOnly();
}

PODArray<char> executeKafkaQuery(ContextMutablePtr query_context, const String & sql)
{
    query_context->setCurrentQueryId("");
    auto scope = QueryScope::create(query_context);
    ReadBufferFromString input(sql);
    PODArray<char> result;
    WriteBufferFromVector<PODArray<char>> out(result);
    executeQuery(input, out, query_context, {});
    out.finalize();
    return result;
}

KafkaPin pinCompleteBlocks(
    const ContextMutablePtr & query_context, const KafkaEndpoint & endpoint, const String & bucket, const BlockRanges & gaps, Int64 first, Int64 last, size_t max_bytes, bool one_day)
{
    auto storage = DatabaseCatalog::instance().getTable(endpoint.table, query_context);
    auto tree = castStorage<MergeTreeData>(storage, DeferredTable::Load);
    const auto metadata = tree->getInMemoryMetadataPtr(query_context, false);
    checkKafkaColumns(metadata->getColumns().getAllPhysical());
    auto snapshot = tree->getStorageSnapshot(metadata, query_context);
    const auto & data = assert_cast<const MergeTreeData::SnapshotData &>(*snapshot->data);

    MergeTreeData::DataPartsVector all;
    for (const auto & range : *data.parts)
        all.push_back(range.data_part);
    auto parts = getBucketParts(all, bucket);
    std::erase_if(parts, [&](const auto & part) { return part.last < first || part.first > last; });

    Int64 next = first;
    size_t used = 0;
    double bytes = 0;
    double rows = 0;
    double selected_bytes = 0;
    std::optional<Int64> day;
    for (auto part = parts.begin(); next <= last && (next == first || selected_bytes < static_cast<double>(max_bytes));)
    {
        while (part != parts.end() && part->last < next)
            ++part;
        if (part != parts.end() && part->first <= next)
        {
            const Int64 part_day = part->first / kafka_blocks_per_day;
            if (one_day && day && *day != part_day)
                break;
            if (!day)
                day = part_day;
            /// Assume that the blocks of a part have a similar size.
            const double part_bytes = static_cast<double>(part->part->getBytesUncompressedOnDisk());
            const double block_bytes = std::max(1.0, part_bytes / static_cast<double>(part->last - part->first + 1));
            const double affordable = std::max(1.0, (static_cast<double>(max_bytes) - selected_bytes) / block_bytes);
            const Int64 end = affordable < static_cast<double>(part->last - next) ? next + static_cast<Int64>(affordable) : part->last + 1;
            selected_bytes += block_bytes * static_cast<double>(end - next);
            bytes += part_bytes;
            rows += static_cast<double>(part->part->rows_count);
            next = end;
            used = part - parts.begin() + 1;
            continue;
        }
        auto gap = gaps.upper_bound(next);
        if (gap == gaps.begin() || (--gap)->second < next)
            break;
        next = gap->second + 1;
    }
    MergeTreeData::DataPartsVector selected;
    for (size_t i = 0; i < used; ++i)
        selected.push_back(parts[i].part);

    auto pinned = std::make_shared<MergeTreeData::SnapshotData>();
    pinned->storage = data.storage;
    pinned->mutations_snapshot = data.mutations_snapshot;
    pinned->parts = std::make_shared<RangesInDataParts>(selected);
    query_context->setPinnedStorageSnapshot(tree->getStorageID().uuid, snapshot->clone(std::move(pinned)));
    return {.last = std::min(next - 1, last), .day = day, .bytes_per_row = rows > 0 ? bytes / rows : 0};
}

KafkaLogStart findKafkaLogStart(
    const ContextPtr & global_context, const KafkaEndpoint & endpoint, const String & bucket, const BlockRanges & gaps, Int64 first, Int64 last, const String & known_part)
{
    auto storage = DatabaseCatalog::instance().getTable(endpoint.table, global_context);
    auto tree = castStorage<MergeTreeData>(storage, DeferredTable::Load);
    const auto parts = getBucketParts(tree->getDataPartsVectorForInternalUsage(), bucket);

    auto it = parts.begin();
    for (Int64 next = first; next <= last;)
    {
        while (it != parts.end() && it->last < next)
            ++it;
        if (it != parts.end() && it->first <= next)
        {
            const auto & part = it->part;
            const auto & info = part->info;
            if (part->rows_count == 0)
            {
                next = it->last + 1;
                continue;
            }
            if (part->name == known_part || it->first == it->last)
                return {.block = next, .part = part->name};
            /// It can be the result of a merge with a part that had no records anymore.
            const auto result = executeKafkaQuery(
                makeKafkaReadContext(global_context),
                fmt::format(
                    "SELECT min(_block_number)::Int64 FROM {} WHERE _part = {} HAVING count() > 0 FORMAT RowBinary",
                    endpoint.table.getFullTableName(),
                    quoteString(part->name)));
            if (result.empty())
            {
                if (!tree->getPartIfExists(info, {MergeTreeDataPartState::Active}))
                    throw Exception(ErrorCodes::TABLE_IS_BEING_RESTARTED, "Part {} was replaced in the meantime", part->name);
                /// A lightweight `DELETE` hides all of its rows.
                next = it->last + 1;
                continue;
            }
            ReadBufferFromMemory in(result.data(), result.size());
            Int64 block;
            readBinaryLittleEndian(block, in);
            return {.block = std::clamp(block - info.min_block + it->first, next, last + 1), .part = part->name};
        }
        auto gap = gaps.upper_bound(next);
        if (gap == gaps.begin() || (--gap)->second < next)
            return {.block = next, .is_missing = true, .part = {}};
        next = gap->second + 1;
    }
    return {.block = last + 1, .part = {}};
}
}
