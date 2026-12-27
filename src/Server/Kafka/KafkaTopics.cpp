#include <Server/Kafka/KafkaTopics.h>
#include <Server/Kafka/KafkaError.h>
#include <Server/Kafka/KafkaGroupCoordinator.h>

#include <Access/Common/AccessType.h>
#include <Access/ContextAccess.h>
#include <Columns/ColumnArray.h>
#include <Columns/ColumnMap.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnsDateTime.h>
#include <Columns/ColumnsNumber.h>
#include <Common/CurrentThread.h>
#include <Common/QueryScope.h>
#include <Common/ThreadStatus.h>
#include <Common/iota.h>
#include <Common/quoteString.h>
#include <Core/Block.h>
#include <Core/Settings.h>
#include <Core/UUID.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesNumber.h>
#include <Databases/IDatabase.h>
#include <Formats/FormatFactory.h>
#include <Formats/FormatParserSharedResources.h>
#include <Formats/NativeWriter.h>
#include <IO/EmptyReadBuffer.h>
#include <IO/NullWriteBuffer.h>
#include <IO/ReadBufferFromString.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/executeQuery.h>
#include <Parsers/ASTConstraintDeclaration.h>
#include <Parsers/ASTCreateQuery.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ParserCreateQuery.h>
#include <Parsers/parseQuery.h>
#include <Processors/Executors/PullingPipelineExecutor.h>
#include <Processors/Executors/StreamingFormatExecutor.h>
#include <Processors/Formats/IRowOutputFormat.h>
#include <Storages/MergeTree/MergeTreeData.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Storages/MergeTree/extractZooKeeperPathFromReplicatedTableDef.h>
#include <Storages/MergeTree/Streaming/Subscription/MergeTreeBoundsSubscription.h>
#include <Storages/MergeTree/Streaming/Subscription/SubscriptionEnrichment.h>
#include <Storages/StorageInMemoryMetadata.h>
#include <Storages/StorageFactory.h>
#include <Storages/StorageProxy.h>
#include <Poco/Util/AbstractConfiguration.h>

#include <mutex>


namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int INCORRECT_DATA;
    extern const int NOT_IMPLEMENTED;
    extern const int TOO_MANY_ROWS;
}

namespace Setting
{
    extern const SettingsUInt64 max_memory_usage;
}

namespace MergeTreeSetting
{
    extern const MergeTreeSettingsBool enable_block_number_column;
    extern const MergeTreeSettingsBool enable_block_offset_column;
    extern const MergeTreeSettingsString kafka_format;
}

namespace KafkaBroker
{

void BrokerSettings::load(const Poco::Util::AbstractConfiguration & config, const String & prefix)
{
    database = config.getString(prefix + ".database", database);
    advertised_host = config.getString(prefix + ".advertised_host", advertised_host);
    advertised_port = static_cast<UInt16>(config.getUInt(prefix + ".advertised_port", advertised_port));
    advertised_port_secure = static_cast<UInt16>(config.getUInt(prefix + ".advertised_port_secure", advertised_port_secure));
    cluster_id = config.getString(prefix + ".cluster_id", cluster_id);
    log_queries = config.getBool(prefix + ".log_queries", log_queries);
    max_request_size = config.getUInt64(prefix + ".max_request_size", max_request_size);
    max_decoded_batch_size = config.getUInt64(prefix + ".max_decoded_batch_size", max_decoded_batch_size);
    request_receive_timeout_ms = config.getUInt64(prefix + ".request_receive_timeout_ms", request_receive_timeout_ms);
    group_initial_rebalance_delay_ms = config.getUInt64(prefix + ".group_initial_rebalance_delay_ms", group_initial_rebalance_delay_ms);
    offsets_table = config.getString(prefix + ".offsets_table", offsets_table);
    topic_engine = config.getString(prefix + ".topic_engine", topic_engine);
    format = config.getString(prefix + ".format", format);
    auto_create_topics = config.getBool(prefix + ".auto_create_topics", auto_create_topics);
    default_num_partitions = config.getInt(prefix + ".default_num_partitions", default_num_partitions);
}


String Topic::partitionId(Int32 partition) const
{
    if (partition_column.empty())
        return "all";
    return std::to_string(partition);
}

std::optional<Int32> Topic::partitionIndex(const String & partition_id) const
{
    if (partition_column.empty())
    {
        if (partition_id == "all")
            return 0;
        return std::nullopt;
    }

    Int32 partition = 0;
    if (!tryParse(partition, partition_id) || std::to_string(partition) != partition_id || partition < 0)
        return std::nullopt;
    return partition;
}


namespace
{

TopicResolution makeTopic(
    const String & name,
    const StorageID & table_id,
    StoragePtr storage,
    const BrokerSettings & settings,
    DeferredTable deferred_table,
    const ContextPtr & context)
{
    TopicResolution res;
    auto fail = [&](String message)
    {
        res.error = ErrorCode::INVALID_TOPIC_EXCEPTION;
        res.error_message = std::move(message);
        return res;
    };

    /// The raw pointer stays valid while `topic->storage` holds the table, including through a proxy.
    auto * data = castStorage<MergeTreeData>(storage, deferred_table).get();
    if (!data || !storage->supportsStreaming())
        return fail(fmt::format("Table {} is not a MergeTree table", table_id.getNameForLogs()));

    const auto merge_tree_settings = data->getSettings();
    if (!(*merge_tree_settings)[MergeTreeSetting::enable_block_number_column] || !(*merge_tree_settings)[MergeTreeSetting::enable_block_offset_column])
        return fail(fmt::format("Table {} must have the settings `enable_block_number_column = 1` and `enable_block_offset_column = 1` to be a Kafka topic", table_id.getNameForLogs()));

    auto topic = std::make_shared<Topic>();
    topic->name = name;
    topic->table_id = table_id;
    topic->storage = storage;
    topic->data = data;

    auto metadata = storage->getInMemoryMetadataPtr(/* context = */ nullptr, /* bypass_metadata_cache = */ false);
    const auto & columns = metadata->getColumns();
    auto get_type = [&](const String & column_name) -> DataTypePtr
    {
        auto column = columns.tryGetPhysical(column_name);
        return column ? column->type : nullptr;
    };

    topic->key_type = get_type("key");
    topic->value_type = get_type("value");
    topic->timestamp_type = get_type("timestamp");
    topic->headers_type = get_type("headers");

    /// The columns with the key, the timestamp and the headers of the records are not a part of the messages,
    /// so a table where they have other types is not a topic, rather than a topic that fails on every read or write.
    auto is_string = [](const DataTypePtr & type) { return isString(removeNullable(removeLowCardinality(type))); };
    if (topic->key_type && !is_string(topic->key_type))
        return fail(fmt::format("The column `key` of the table {} must be `String` or `Nullable(String)` to be a Kafka topic, but it is `{}`",
            table_id.getNameForLogs(), topic->key_type->getName()));

    if (topic->timestamp_type)
    {
        const auto type = removeNullable(topic->timestamp_type);
        if (!isDateTime(type) && !isDateTime64(type))
            return fail(fmt::format("The column `timestamp` of the table {} must be `DateTime64` or `DateTime` to be a Kafka topic, but it is `{}`",
                table_id.getNameForLogs(), topic->timestamp_type->getName()));
    }

    if (topic->headers_type)
    {
        const auto * map_type = typeid_cast<const DataTypeMap *>(topic->headers_type.get());
        if (!map_type || !isString(removeLowCardinality(map_type->getKeyType())) || !isString(removeLowCardinality(map_type->getValueType())))
            return fail(fmt::format("The column `headers` of the table {} must be `Map(String, String)` to be a Kafka topic, but it is `{}`",
                table_id.getNameForLogs(), topic->headers_type->getName()));
    }

    const auto & partition_key = metadata->getPartitionKey();
    if (!partition_key.column_names.empty())
    {
        const ASTIdentifier * identifier = nullptr;
        if (partition_key.expression_list_ast && partition_key.expression_list_ast->children.size() == 1)
            identifier = partition_key.expression_list_ast->children[0]->as<ASTIdentifier>();

        if (!identifier || partition_key.data_types.size() != 1 || !isInteger(partition_key.data_types[0]))
            return fail(fmt::format("Table {} must be unpartitioned or partitioned by a single integer column to be a Kafka topic", table_id.getNameForLogs()));

        topic->partition_column = identifier->name();

        /// A produced record is written with its partition converted to the type of the partition column, so a partition
        /// that the type cannot represent (e.g. 256 for `UInt8`) would wrap around into another one.
        const auto & partition_type = partition_key.data_types[0];
        Int64 max_num_partitions = MAX_NUM_PARTITIONS;
        if (isBool(partition_type))
            max_num_partitions = 2;
        else if (const size_t size = partition_type->getSizeOfValueInMemory(); size < sizeof(Int32))
            max_num_partitions = std::min<Int64>(max_num_partitions, Int64(1) << (size * 8 - (isUInt(partition_type) ? 0 : 1)));

        Int64 num_partitions = 1;
        for (const auto & constraint_ast : metadata->getConstraints().getConstraints())
        {
            const auto * constraint = constraint_ast->as<ASTConstraintDeclaration>();
            if (!constraint || constraint->type != ASTConstraintDeclaration::Type::CHECK || !constraint->expr)
                continue;

            const auto * function = constraint->expr->as<ASTFunction>();
            if (!function || function->name != "less" || !function->arguments || function->arguments->children.size() != 2)
                continue;

            const auto * column = function->arguments->children[0]->as<ASTIdentifier>();
            const auto * literal = function->arguments->children[1]->as<ASTLiteral>();
            if (!column || !literal || column->name() != topic->partition_column || literal->value.getType() != Field::Types::UInt64)
                continue;

            num_partitions = std::max<Int64>(num_partitions, std::min<UInt64>(literal->value.safeGet<UInt64>(), max_num_partitions));
        }

        /// The rows of a partition that is not a valid Kafka partition (e.g. a negative one) would be unreachable from Kafka.
        for (const auto & part : data->getDataPartsVectorForInternalUsage())
        {
            const String & partition_id = part->info.getPartitionId();
            auto partition = topic->partitionIndex(partition_id);
            if (!partition)
                return fail(fmt::format("Table {} has the partition {}, which is not a non-negative 32-bit integer, so it is not a Kafka topic",
                    table_id.getNameForLogs(), partition_id));
            if (*partition >= MAX_NUM_PARTITIONS)
                return fail(fmt::format("Table {} has the partition {}, which is not less than the limit of {} partitions of a Kafka topic",
                    table_id.getNameForLogs(), partition_id, MAX_NUM_PARTITIONS));
            num_partitions = std::max<Int64>(num_partitions, static_cast<Int64>(*partition) + 1);
        }

        topic->num_partitions = static_cast<Int32>(num_partitions);
    }

    /// A table without the column `value` of type `String`, or with the setting `kafka_format`, has its rows serialized in the messages.
    /// A `FixedString` does not store arbitrary messages as is: it pads them with zero bytes, which are removed on read.
    String format = (*merge_tree_settings)[MergeTreeSetting::kafka_format];
    if (format.empty() && !(topic->value_type && is_string(topic->value_type)))
        format = settings.format;

    if (!format.empty())
    {
        const auto & format_factory = FormatFactory::instance();
        if (!format_factory.isInputFormat(format) || !format_factory.isOutputFormat(format))
            return fail(fmt::format("Format {} of the table {} is not an input and output format", format, table_id.getNameForLogs()));

        topic->format = format;
        topic->binary_format = format_factory.getContentType(format, std::nullopt) == "application/octet-stream";
        topic->value_type = nullptr;

        for (const auto & column : columns.getOrdinary())
        {
            if (column.name == topic->partition_column || column.name == "key" || column.name == "timestamp" || column.name == "headers")
                continue;
            topic->value_columns.push_back(column);
        }

        if (topic->value_columns.empty())
            return fail(fmt::format("Table {} has no columns for the messages", table_id.getNameForLogs()));

        /// The messages are serialized with `formatRow`, which supports only the row output formats.
        /// The format is created with the settings of the user (e.g. `format_schema`), as for the messages.
        Block sample;
        for (const auto & column : topic->value_columns)
            sample.insert({column.type->createColumn(), column.type, column.name});
        NullWriteBuffer null_out;
        OutputFormatPtr output_format;
        try
        {
            output_format = format_factory.getOutputFormat(format, null_out, sample, context);
        }
        catch (...)
        {
            null_out.cancel();
            return fail(fmt::format("Format {} of the table {} cannot be used for the messages: {}",
                format, table_id.getNameForLogs(), getCurrentExceptionMessage(false)));
        }
        const bool is_row_format = dynamic_cast<const IRowOutputFormat *>(output_format.get()) != nullptr;
        output_format->cancel();
        output_format.reset();
        null_out.cancel();
        if (!is_row_format)
            return fail(fmt::format("Format {} of the table {} is not a row output format, so it cannot be used for the messages",
                format, table_id.getNameForLogs()));
    }

    res.topic = std::move(topic);
    return res;
}

/// The end offset of a block is cached, because the high watermark is computed on every Fetch request.
/// It is the same for all users: it is computed from all rows of the block, regardless of the row policies.
/// An entry is tied to the storage it was computed for: after `DROP TABLE` it is not used for a table re-created
/// with the same name (e.g. in a database without the UUIDs of the tables), and the entries of the dropped tables
/// are removed when the cache grows.
class BlockEndOffsetCache
{
public:
    std::optional<UInt64> get(const String & key, const StoragePtr & storage, Int64 block_number)
    {
        std::lock_guard lock(mutex);
        auto it = cache.find(key);
        if (it == cache.end() || it->second.block_number != block_number || !isSameStorage(it->second.storage, storage))
            return std::nullopt;
        return it->second.end_offset;
    }

    void set(const String & key, const StoragePtr & storage, Int64 block_number, UInt64 end_offset)
    {
        std::lock_guard lock(mutex);
        cache[key] = Entry{storage, block_number, end_offset};

        /// The entries of the dropped tables are removed when the cache doubles, so its size stays proportional
        /// to the number of the partitions of the existing tables, which have been read.
        if (cache.size() >= size_to_cleanup)
        {
            std::erase_if(cache, [](const auto & key_and_entry) { return key_and_entry.second.storage.expired(); });
            size_to_cleanup = std::max(min_size_to_cleanup, cache.size() * 2);
        }
    }

    static BlockEndOffsetCache & instance()
    {
        static BlockEndOffsetCache res;
        return res;
    }

private:
    struct Entry
    {
        std::weak_ptr<IStorage> storage;
        Int64 block_number = 0;
        UInt64 end_offset = 0;
    };

    /// The weak pointer is compared by its control block, so a new storage at the address of a dropped one is different.
    static bool isSameStorage(const std::weak_ptr<IStorage> & cached, const StoragePtr & storage)
    {
        return !cached.expired() && !cached.owner_before(storage) && !storage.owner_before(cached);
    }

    static constexpr size_t min_size_to_cleanup = 1024;

    std::mutex mutex;
    std::unordered_map<String, Entry> cache;
    size_t size_to_cleanup = min_size_to_cleanup;
};

String tableName(const Topic & topic)
{
    return topic.table_id.getFullTableName();
}

/// The columns of the table with the parts of a record.
Names recordColumnNames(const Topic & topic)
{
    Names res;
    if (topic.key_type)
        res.push_back("key");
    if (topic.value_type)
        res.push_back("value");
    for (const auto & column : topic.value_columns)
        res.push_back(column.name);
    if (topic.timestamp_type)
        res.push_back("timestamp");
    if (topic.headers_type)
        res.push_back("headers");
    return res;
}

/// The number of the next offset in the block, i.e. the max `_block_offset` + 1.
/// The query is internal, not of the user of the connection: a row policy or a setting of a user must not
/// change the high watermark, which is cached and shared between the users.
UInt64 getBlockEndOffset(const Topic & topic, const String & partition_id, Int64 block_number, const ContextPtr & context)
{
    String cache_key = fmt::format("{}\n{}\n{}", toString(topic.storage->getStorageID().uuid), tableName(topic), partition_id);
    if (auto cached = BlockEndOffsetCache::instance().get(cache_key, topic.storage, block_number))
        return *cached;

    auto internal_context = Context::createCopy(context->getGlobalContext());
    internal_context->makeQueryContext();
    internal_context->setCurrentQueryId({});
    /// The table is local. With parallel replicas from the default profile, the query would be sent to the replicas
    /// as the user of the cluster, to which the row policies of the table apply.
    internal_context->setSetting("enable_parallel_replicas", Field(static_cast<UInt64>(0)));

    UInt64 result = 0;
    runSelect(
        fmt::format(
            "SELECT count(), max(_block_offset) FROM {} WHERE _partition_id = {} AND _block_number = {}",
            tableName(topic), quoteString(partition_id), block_number),
        internal_context,
        [&](const Block & block)
        {
            if (block.rows() && block.getByPosition(0).column->getUInt(0))
                result = block.getByPosition(1).column->getUInt(0) + 1;
            return true;
        },
        /* internal = */ true);

    BlockEndOffsetCache::instance().set(cache_key, topic.storage, block_number, result);
    return result;
}

}

/// The bounds of a partition are computed without a query of the user, and the records are not always read,
/// so the right to read the records is checked explicitly.
void checkReadAccess(const Topic & topic, const ContextPtr & context)
{
    context->checkAccess(AccessType::SELECT, topic.table_id, recordColumnNames(topic));
}


Int64 makeOffset(UInt64 block_number, UInt64 block_offset)
{
    if (block_offset > MAX_BLOCK_OFFSET)
        throw Exception(ErrorCodes::INCORRECT_DATA,
            "The block offset {} does not fit into a Kafka offset: a block of a topic can have at most {} rows",
            block_offset, MAX_BLOCK_OFFSET + 1);

    /// The last block number is reserved, so that the end offset of a block is not larger than the max `Int64`.
    if (block_number >= (1ULL << (63 - BLOCK_OFFSET_BITS)) - 1)
        throw Exception(ErrorCodes::INCORRECT_DATA, "The block number {} does not fit into a Kafka offset", block_number);

    return static_cast<Int64>((block_number << BLOCK_OFFSET_BITS) | block_offset);
}

Int64 makeEndOffset(UInt64 block_number, UInt64 end_offset)
{
    if (end_offset == 0)
        return makeOffset(block_number, 0);
    /// The rows of a larger block inserted with SQL, after the first `MAX_BLOCK_OFFSET + 1`, have no offsets and are not a part of the topic.
    end_offset = std::min(end_offset, MAX_BLOCK_OFFSET + 1);
    return makeOffset(block_number, end_offset - 1) + 1;
}

namespace
{

/// A topic name `database.table` means the table in another database, if the database exists. The database is only looked up
/// if the user is allowed to know about it (has any grant on it), otherwise the name is the table in `kafka_protocol.database`:
/// so the resolution, and the error of a request, does not depend on the existence of a database hidden from the user.
StorageID topicTableId(const String & name, const BrokerSettings & settings, const ContextPtr & context)
{
    if (auto dot = name.find('.'); dot != String::npos && dot > 0 && dot + 1 < name.size())
    {
        String database = name.substr(0, dot);
        if (context->getAccess()->isGranted(AccessType::SHOW_DATABASES, database)
            && DatabaseCatalog::instance().isDatabaseExist(database))
            return StorageID(database, name.substr(dot + 1));
    }
    return StorageID(settings.database, name);
}

}

TopicResolution resolveTopic(const String & name, const BrokerSettings & settings, ContextPtr context)
{
    TopicResolution res;
    if (!isValidTopicName(name))
    {
        res.error = ErrorCode::INVALID_TOPIC_EXCEPTION;
        res.error_message = "Invalid topic name";
        return res;
    }

    StorageID table_id = topicTableId(name, settings, context);

    if (!context->getAccess()->isGranted(AccessType::SHOW_TABLES, table_id.database_name, table_id.table_name))
    {
        res.error = ErrorCode::TOPIC_AUTHORIZATION_FAILED;
        res.error_message = fmt::format("Not enough privileges to access the table {}", table_id.getNameForLogs());
        return res;
    }

    auto storage = DatabaseCatalog::instance().tryGetTable(table_id, context);
    if (!storage)
    {
        res.error = ErrorCode::UNKNOWN_TOPIC_OR_PARTITION;
        res.error_message = fmt::format("Table {} does not exist", table_id.getNameForLogs());
        return res;
    }

    return makeTopic(name, storage->getStorageID(), storage, settings, DeferredTable::Load, context);
}

std::vector<String> listTopics(const BrokerSettings & settings, ContextPtr context)
{
    std::vector<String> res;
    auto database = DatabaseCatalog::instance().tryGetDatabase(settings.database);
    if (!database)
        return res;

    const auto access = context->getAccess();
    for (auto it = database->getTablesIterator(context); it->isValid(); it->next())
    {
        if (!access->isGranted(AccessType::SHOW_TABLES, settings.database, it->name()))
            continue;

        /// A table with a dot in its name, `a.b`, is not reachable by this name as a topic if the database `a` is visible
        /// to the user: the name means the table `b` in it then. Such a table is not listed, so that a listed topic name
        /// always means the listed table, as in explicit requests.
        if (topicTableId(it->name(), settings, context) != StorageID(settings.database, it->name()))
            continue;

        auto storage = it->table();
        if (!storage)
            continue;

        if (makeTopic(it->name(), storage->getStorageID(), storage, settings, DeferredTable::Skip, context).topic)
            res.push_back(it->name());
    }

    std::sort(res.begin(), res.end());
    return res;
}


std::map<String, Int64> getSafeBlockNumbers(const Topic & topic)
{
    LocalPartsByPartition local_parts;
    for (const auto & part : topic.data->getDataPartsVectorForInternalUsage())
        local_parts[part->info.getPartitionId()].push_back(part->info);

    auto promoters = topic.data->buildPromoters();
    MergeTreeBoundsSubscription subscription(1, 0);
    enrichSubscription(subscription, local_parts, promoters);
    return subscription.snapshot().safe_block_numbers;
}

std::map<Int32, PartitionState> getPartitionStates(const Topic & topic, const std::vector<Int32> & partitions, const ContextPtr & context)
{
    checkReadAccess(topic, context);

    std::map<String, Int64> min_block_numbers;
    for (const auto & part : topic.data->getDataPartsVectorForInternalUsage())
    {
        auto [it, inserted] = min_block_numbers.emplace(part->info.getPartitionId(), part->info.min_block);
        if (!inserted)
            it->second = std::min(it->second, part->info.min_block);
    }

    const auto safe_block_numbers = getSafeBlockNumbers(topic);

    std::map<Int32, PartitionState> res;
    for (Int32 partition : partitions)
    {
        if (res.contains(partition))
            continue;

        PartitionState & state = res[partition];
        const String partition_id = topic.partitionId(partition);

        if (auto it = min_block_numbers.find(partition_id); it != min_block_numbers.end())
            state.log_start_offset = makeOffset(it->second, 0);

        state.high_watermark = state.log_start_offset;
        if (auto it = safe_block_numbers.find(partition_id); it != safe_block_numbers.end() && it->second >= 0)
        {
            state.safe_block_number = it->second;
            UInt64 end_offset = getBlockEndOffset(topic, partition_id, it->second, context);
            state.high_watermark = std::max(state.high_watermark, makeEndOffset(it->second, end_offset));
        }
    }
    return res;
}


namespace
{

/// The upper bound of block numbers to read in one Fetch for a partition, to read roughly `max_bytes` of data
/// instead of the whole remainder of the partition. Estimated from the sizes of the parts.
Int64 chooseBlockNumberBound(const Topic & topic, const String & partition_id, Int64 start_block, Int64 safe_block_number, size_t max_bytes)
{
    struct PartRange
    {
        Int64 min_block;
        Int64 max_block;
        UInt64 bytes;
    };

    std::vector<PartRange> ranges;
    for (const auto & part : topic.data->getDataPartsVectorForInternalUsage())
    {
        if (part->info.getPartitionId() != partition_id || part->info.max_block < start_block || part->info.min_block > safe_block_number)
            continue;
        ranges.push_back({part->info.min_block, part->info.max_block, std::max<UInt64>(1, part->getBytesUncompressedOnDisk())});
    }
    std::sort(ranges.begin(), ranges.end(), [](const auto & a, const auto & b) { return a.min_block < b.min_block; });

    UInt64 accumulated = 0;
    for (const auto & range : ranges)
    {
        Int64 from = std::max(range.min_block, start_block);
        Int64 span = range.max_block - range.min_block + 1;
        UInt64 bytes_from = static_cast<UInt64>(static_cast<double>(range.bytes) * static_cast<double>(range.max_block - from + 1) / static_cast<double>(span));

        if (accumulated + bytes_from >= max_bytes)
        {
            /// Interpolate inside the part, assuming the blocks are of equal size.
            double bytes_per_block = static_cast<double>(range.bytes) / static_cast<double>(span);
            Int64 blocks_needed = static_cast<Int64>(static_cast<double>(max_bytes - accumulated) / bytes_per_block) + 1;
            return std::min(safe_block_number, from + blocks_needed - 1);
        }
        accumulated += bytes_from;
    }

    return safe_block_number;
}

struct PendingRead
{
    size_t result_index = 0;
    String partition_id;
    Int64 start_offset = 0;
    Int64 high_watermark = 0;
    Int64 safe_block_number = -1;
    /// The upper bound of `_block_number` of the next read.
    Int64 bound = -1;
    size_t max_bytes = 0;
    size_t bytes = 0;
    bool full = false;
    std::vector<Record> records;
};

String nullableStringExpression(const DataTypePtr & type, const String & column)
{
    if (!type)
        return "CAST(NULL AS Nullable(String))";
    return fmt::format("CAST({} AS Nullable(String))", backQuote(column));
}

/// The value of a message: the column `value`, or the row serialized in the format of the topic.
String valueExpression(const Topic & topic)
{
    if (topic.format.empty())
        return nullableStringExpression(topic.value_type, "value");

    String arguments;
    for (const auto & column : topic.value_columns)
        arguments += ", " + backQuote(column.name);

    /// A text format ends a row with a newline, which is not a part of the message. A binary format may end with this byte.
    return fmt::format("CAST({}({}{}) AS Nullable(String))",
        topic.binary_format ? "formatRow" : "formatRowNoNewline", quoteString(topic.format), arguments);
}

void appendBatches(FetchPartitionResult & result, std::vector<Record> & records)
{
    size_t begin = 0;
    while (begin < records.size())
    {
        /// One batch per block: the offset deltas inside it fit into `Int32`.
        size_t end = begin + 1;
        while (end < records.size() && offsetBlockNumber(records[end].offset) == offsetBlockNumber(records[begin].offset))
            ++end;

        std::vector<Record> batch(std::make_move_iterator(records.begin() + begin), std::make_move_iterator(records.begin() + end));
        writeRecordBatch(result.records, batch);
        result.num_records += batch.size();
        begin = end;
    }
}

/// Reads the records of the partitions from their start offsets up to their bounds of block numbers with one streaming query.
/// Returns false if the read was stopped because `max_bytes` were read.
bool readPartitions(
    const Topic & topic,
    const std::vector<PendingRead *> & reads,
    size_t max_bytes,
    size_t & total_bytes,
    const QueryContextFactory & make_context)
{
    String cursor;
    String filter;
    std::unordered_map<String, PendingRead *> reads_by_partition_id;

    for (PendingRead * read : reads)
    {
        reads_by_partition_id[read->partition_id] = read;

        const Int64 block_number = offsetBlockNumber(read->start_offset);
        const Int64 block_offset = offsetBlockOffset(read->start_offset);

        /// The cursor is the position of the last read record.
        if (!cursor.empty())
            cursor += ", ";
        if (block_offset > 0)
            cursor += fmt::format("{}: {{'block_number': {}, 'block_offset': {}}}", quoteString(read->partition_id), block_number, block_offset - 1);
        else
            cursor += fmt::format("{}: {{'block_number': {}}}", quoteString(read->partition_id), block_number);

        if (!filter.empty())
            filter += " OR ";
        filter += fmt::format("(_partition_id = {} AND _block_number <= {})", quoteString(read->partition_id), read->bound);
    }

    String timestamp_expression = "-1";
    if (topic.timestamp_type)
        timestamp_expression = fmt::format("ifNull(toUnixTimestamp64Milli(CAST({} AS Nullable(DateTime64(3)))), -1)", backQuote("timestamp"));

    String headers_expression = "CAST(map() AS Map(String, String))";
    if (topic.headers_type)
        headers_expression = fmt::format("CAST({} AS Map(String, String))", backQuote("headers"));

    String query = fmt::format(
        /// The bound of the read is in `PREWHERE`, so that it is applied by the streaming read before sorting the blocks,
        /// regardless of the settings of the user: a condition in `WHERE` is applied after it, unless it is moved to `PREWHERE`.
        "SELECT _partition_id, _block_number, _block_offset, {}, {}, {}, {} FROM {} STREAM BOUNDED CURSOR {{{}}} PREWHERE {}",
        nullableStringExpression(topic.key_type, "key"),
        valueExpression(topic),
        timestamp_expression,
        headers_expression,
        tableName(topic),
        cursor,
        filter);

    size_t num_full = 0;
    bool stopped_by_limit = false;

    runSelect(query, make_context(), [&](const Block & original_block)
    {
        Block block = original_block;
        removeSpecialColumnRepresentations(block);
        /// The missing columns of a record are constants, e.g. `map()`.
        for (auto & column : block)
            column.column = column.column->convertToFullColumnIfConst()->convertToFullColumnIfLowCardinality();

        const auto & partition_ids = *block.getByPosition(0).column;
        const auto & block_numbers = *block.getByPosition(1).column;
        const auto & block_offsets = *block.getByPosition(2).column;
        const auto & keys = assert_cast<const ColumnNullable &>(*block.getByPosition(3).column);
        const auto & values = assert_cast<const ColumnNullable &>(*block.getByPosition(4).column);
        const auto & timestamps = *block.getByPosition(5).column;
        const auto & headers = assert_cast<const ColumnMap &>(*block.getByPosition(6).column);
        const auto & headers_offsets = headers.getNestedColumn().getOffsets();
        const auto & header_keys = headers.getNestedData().getColumn(0);
        const auto & header_values = headers.getNestedData().getColumn(1);

        for (size_t row = 0; row < block.rows(); ++row)
        {
            auto it = reads_by_partition_id.find(String(partition_ids.getDataAt(row)));
            if (it == reads_by_partition_id.end() || it->second->full)
                continue;

            /// A block inserted with SQL can have more rows than a Kafka offset can address: the rest of them are not a part of the topic.
            const UInt64 block_offset = block_offsets.getUInt(row);
            if (block_offset > MAX_BLOCK_OFFSET)
                continue;

            PendingRead & read = *it->second;
            Int64 offset = makeOffset(block_numbers.getUInt(row), block_offset);
            if (offset < read.start_offset || offset >= read.high_watermark || (!read.records.empty() && offset <= read.records.back().offset))
                continue;

            Record & record = read.records.emplace_back();
            record.offset = offset;
            record.timestamp = timestamps.getInt(row);
            if (!keys.isNullAt(row))
                record.key = String(keys.getNestedColumn().getDataAt(row));
            if (!values.isNullAt(row))
                record.value = String(values.getNestedColumn().getDataAt(row));

            size_t record_bytes = 16 + (record.key ? record.key->size() : 0) + (record.value ? record.value->size() : 0);
            for (size_t j = headers.getNestedColumn().getOffset(row); j < headers_offsets[row]; ++j)
            {
                record.headers.emplace_back(String(header_keys.getDataAt(j)), String(header_values.getDataAt(j)));
                record_bytes += 2 + record.headers.back().first.size() + record.headers.back().second->size();
            }

            read.bytes += record_bytes;
            total_bytes += record_bytes;
            if (read.bytes >= read.max_bytes)
            {
                read.full = true;
                ++num_full;
            }

            if (total_bytes >= max_bytes)
            {
                stopped_by_limit = true;
                return false;
            }
        }

        return num_full < reads.size();
    });

    return !stopped_by_limit;
}

}

std::vector<FetchPartitionResult> fetch(
    const Topic & topic,
    const std::vector<FetchPartitionRequest> & requests,
    size_t max_bytes,
    const QueryContextFactory & make_context)
{
    std::vector<FetchPartitionResult> results(requests.size());

    std::vector<Int32> partitions;
    for (const auto & request : requests)
        if (topic.hasPartition(request.partition))
            partitions.push_back(request.partition);

    const auto states = getPartitionStates(topic, partitions, make_context());

    std::map<String, PendingRead> pending;

    for (size_t i = 0; i < requests.size(); ++i)
    {
        const auto & request = requests[i];
        auto & result = results[i];
        result.partition = request.partition;

        if (!topic.hasPartition(request.partition))
        {
            result.error = ErrorCode::UNKNOWN_TOPIC_OR_PARTITION;
            continue;
        }

        const auto & state = states.at(request.partition);
        result.high_watermark = state.high_watermark;
        result.log_start_offset = state.log_start_offset;
        result.safe_block_number = state.safe_block_number;

        /// The end offset of a block is computed from its surviving rows, so it moves backwards when the rows at the end of
        /// the last block are deleted (by a mutation or a TTL), e.g. after a restart, which drops the cached end offset.
        /// A consumer may have already committed the old end offset: up to the start of the next block it is at the end
        /// of the partition and gets no records, instead of `OFFSET_OUT_OF_RANGE`, which would reset its position.
        Int64 max_offset = state.high_watermark;
        if (state.safe_block_number >= 0)
            max_offset = std::max(max_offset, static_cast<Int64>(static_cast<UInt64>(state.safe_block_number + 1) << BLOCK_OFFSET_BITS));

        if (request.offset < 0 || request.offset > max_offset)
        {
            result.error = ErrorCode::OFFSET_OUT_OF_RANGE;
            continue;
        }

        const Int64 start_offset = std::max(request.offset, state.log_start_offset);
        if (start_offset >= state.high_watermark || state.safe_block_number < 0)
            continue;

        const String partition_id = topic.partitionId(request.partition);
        if (pending.contains(partition_id))
            continue;

        PendingRead & read = pending[partition_id];
        read.result_index = i;
        read.partition_id = partition_id;
        read.start_offset = start_offset;
        read.high_watermark = state.high_watermark;
        read.safe_block_number = state.safe_block_number;
        read.max_bytes = std::max<Int32>(request.max_bytes, 1);
        read.bound = chooseBlockNumberBound(topic, partition_id, offsetBlockNumber(start_offset), state.safe_block_number, std::min(read.max_bytes, max_bytes));
    }

    /// The budget of the request is exhausted by the previous topics: only the watermarks of the partitions are returned.
    if (pending.empty() || max_bytes == 0)
        return results;

    size_t total_bytes = 0;
    std::vector<PendingRead *> reads;
    for (auto & [_, read] : pending)
        reads.push_back(&read);

    bool complete = readPartitions(topic, reads, max_bytes, total_bytes, make_context);

    /// The estimated bound may be before the next record of a partition: read such partitions up to their end.
    if (complete)
    {
        reads.clear();
        for (auto & [_, read] : pending)
        {
            if (read.records.empty() && read.bound < read.safe_block_number)
            {
                read.bound = read.safe_block_number;
                reads.push_back(&read);
            }
        }
        if (!reads.empty())
            complete = readPartitions(topic, reads, max_bytes, total_bytes, make_context);
    }

    for (auto & [_, read] : pending)
    {
        FetchPartitionResult & result = results[read.result_index];
        appendBatches(result, read.records);

        /// There are no records between the requested offset and the high watermark (they were deleted):
        /// an empty batch moves the position of the consumer to the high watermark, as after a compaction in Kafka.
        if (complete && read.records.empty() && read.bound >= read.safe_block_number)
            writeEmptyRecordBatch(result.records, read.high_watermark - 1);
    }

    return results;
}


void produce(
    const Topic & topic,
    Int32 partition,
    std::string_view record_batches,
    size_t max_decoded_batch_size,
    const QueryContextFactory & make_context)
{
    /// The names of the inserted columns, in the order of the block below.
    Names column_names;
    for (const auto & column : topic.value_columns)
        column_names.push_back(column.name);
    if (!topic.partition_column.empty())
        column_names.push_back(topic.partition_column);
    if (topic.key_type)
        column_names.push_back("key");
    if (topic.value_type)
        column_names.push_back("value");
    if (topic.timestamp_type)
        column_names.push_back("timestamp");
    if (topic.headers_type)
        column_names.push_back("headers");

    /// Nothing is written if the batch is damaged or the request has more than one batch.
    validateRecordBatches(record_batches);

    Reader reader(record_batches.data(), record_batches.data() + record_batches.size());
    while (!reader.eof())
    {
        auto context = make_context();

        /// The records are decoded only for a user who may insert them, in the scope of the `INSERT` query and
        /// under its memory limit, and one batch at a time: a small compressed batch is decoded into a lot of memory.
        context->checkAccess(AccessType::INSERT, topic.table_id, column_names);
        QueryScope query_scope = QueryScope::create(context);
        if (const UInt64 max_memory_usage = context->getSettingsRef()[Setting::max_memory_usage])
            CurrentThread::getGroup()->memory_tracker.setOrRaiseHardLimit(max_memory_usage);

        const RecordBatch batch = readRecordBatch(reader, max_decoded_batch_size);

        if (batch.isTransactional() || batch.isControl())
            throw Error(ErrorCode::INVALID_RECORD, ErrorCodes::NOT_IMPLEMENTED, "Transactions are not supported");

        /// A delayed request of an idempotent producer from before its epoch bump must not insert the records again:
        /// the producer retries them in the new epoch with other sequence numbers, so the deduplication tokens differ.
        if (batch.producer_id >= 0)
            ProducerEpochs::instance().check(batch.producer_id, batch.producer_epoch);

        if (batch.records.empty())
            continue;

        Block block;

        /// The index of the record of every row: a message in a format may contain any number of rows.
        std::vector<size_t> row_records;

        /// The rows of a batch are inserted as one block (or several blocks, one per partition of the table), and the offset
        /// of a record encodes its position in the block in `BLOCK_OFFSET_BITS` bits. The rows of a larger block after the first
        /// `MAX_BLOCK_OFFSET + 1` would be committed but never delivered, so it is rejected before the insert.
        auto check_rows = [&](size_t rows)
        {
            if (rows > MAX_BLOCK_OFFSET + 1)
                throw Error(ErrorCode::MESSAGE_TOO_LARGE, ErrorCodes::TOO_MANY_ROWS,
                    "A batch of records written into the topic {} has more than {} rows, the limit of rows in a block of a topic",
                    topic.name, MAX_BLOCK_OFFSET + 1);
        };
        check_rows(batch.records.size());

        if (topic.format.empty())
        {
            row_records.resize(batch.records.size());
            iota(row_records.data(), row_records.size(), size_t(0));
        }
        else
        {
            Block header;
            for (const auto & column : topic.value_columns)
                header.insert({column.type->createColumn(), column.type, column.name});

            EmptyReadBuffer empty_buf;
            auto parser_shared_resources = FormatParserSharedResources::singleThreaded(context->getSettingsRef());
            auto create_format = [&]
            {
                return FormatFactory::instance().getInput(
                    topic.format, empty_buf, header, context, DEFAULT_BLOCK_SIZE, std::nullopt, parser_shared_resources);
            };

            /// Every message is parsed separately, as in the `Kafka` table engine.
            StreamingFormatExecutor executor(header, std::move(create_format));
            for (size_t i = 0; i < batch.records.size(); ++i)
            {
                const auto & value = batch.records[i].value;
                if (!value)
                    throw Error(ErrorCode::INVALID_RECORD, ErrorCodes::INCORRECT_DATA,
                        "A record without a value cannot be written into the topic {} of the format {}", topic.name, topic.format);

                ReadBufferFromString buf(*value);
                size_t rows = executor.execute(buf);
                check_rows(row_records.size() + rows);
                row_records.insert(row_records.end(), rows, i);
            }

            auto result_columns = executor.getResultColumns();
            for (size_t i = 0; i < header.columns(); ++i)
                block.insert({std::move(result_columns[i]), header.getByPosition(i).type, header.getByPosition(i).name});
        }

        const size_t num_rows = row_records.size();
        if (num_rows == 0)
            continue;

        if (!topic.partition_column.empty())
        {
            auto column = ColumnInt64::create(num_rows, partition);
            block.insert({std::move(column), make_intrusive<DataTypeInt64>(), topic.partition_column});
        }

        auto add_string_column = [&](const DataTypePtr & target_type, const String & name, auto && get)
        {
            if (!target_type)
                return;

            /// `LowCardinality(Nullable(String))` is nullable as well, although `isNullable` of `LowCardinality` is false.
            const bool nullable = removeLowCardinality(target_type)->isNullable();
            auto strings = ColumnString::create();
            auto null_map = ColumnUInt8::create();
            for (size_t record_index : row_records)
            {
                const std::optional<String> & value = get(batch.records[record_index]);
                /// A `NULL` key or value (e.g. a tombstone) is not replaced by an empty string, which is a different record.
                if (!value && !nullable)
                    throw Error(ErrorCode::INVALID_RECORD, ErrorCodes::INCORRECT_DATA,
                        "A record with a NULL {} cannot be written into the topic {}, where the column `{}` is `{}`",
                        name, topic.name, name, target_type->getName());
                strings->insertData(value ? value->data() : "", value ? value->size() : 0);
                null_map->insertValue(!value);
            }

            if (nullable)
                block.insert({ColumnNullable::create(std::move(strings), std::move(null_map)), makeNullable(make_intrusive<DataTypeString>()), name});
            else
                block.insert({std::move(strings), make_intrusive<DataTypeString>(), name});
        };

        add_string_column(topic.key_type, "key", [](const Record & record) -> const std::optional<String> & { return record.key; });
        add_string_column(topic.value_type, "value", [](const Record & record) -> const std::optional<String> & { return record.value; });

        if (topic.timestamp_type)
        {
            DataTypePtr type = make_intrusive<DataTypeDateTime64>(3);
            auto column = type->createColumn();
            auto & data = assert_cast<ColumnDateTime64 &>(*column).getData();
            data.reserve(num_rows);
            for (size_t record_index : row_records)
                data.push_back(batch.records[record_index].timestamp);

            /// A record without a timestamp (-1 in Kafka) is written as `NULL` into a nullable column,
            /// as it is read back as -1, rather than as a time before 1970.
            if (topic.timestamp_type->isNullable())
            {
                auto null_map = ColumnUInt8::create();
                auto & null_map_data = null_map->getData();
                null_map_data.reserve(num_rows);
                for (size_t record_index : row_records)
                    null_map_data.push_back(batch.records[record_index].timestamp == -1);
                block.insert({ColumnNullable::create(std::move(column), std::move(null_map)), makeNullable(type), "timestamp"});
            }
            else
            {
                /// A non-nullable column keeps the sentinel only if it stores milliseconds: a `DateTime` would clamp -1 ms to 1970
                /// and a `DateTime64` with a lower precision would round it to a different time, which is read back as a timestamp.
                const auto * target_type = typeid_cast<const DataTypeDateTime64 *>(topic.timestamp_type.get());
                if (!target_type || target_type->getScale() < 3)
                {
                    for (size_t record_index : row_records)
                        if (batch.records[record_index].timestamp == -1)
                            throw Error(ErrorCode::INVALID_TIMESTAMP, ErrorCodes::INCORRECT_DATA,
                                "A record without a timestamp cannot be written into the topic {}, where the column `timestamp` is `{}`: "
                                "it needs a nullable column or `DateTime64` with a precision of at least milliseconds",
                                topic.name, topic.timestamp_type->getName());
                }
                block.insert({std::move(column), type, "timestamp"});
            }
        }

        if (topic.headers_type)
        {
            auto type = make_intrusive<DataTypeMap>(make_intrusive<DataTypeString>(), make_intrusive<DataTypeString>());
            auto keys = ColumnString::create();
            auto values = ColumnString::create();
            auto offsets = ColumnArray::ColumnOffsets::create();
            UInt64 offset = 0;
            for (size_t record_index : row_records)
            {
                for (const auto & [header_key, header_value] : batch.records[record_index].headers)
                {
                    /// The headers are stored in `Map(String, String)`, where a NULL value is not distinguished from an empty one.
                    if (!header_value)
                        throw Error(ErrorCode::INVALID_RECORD, ErrorCodes::INCORRECT_DATA,
                            "A record with the header {} without a value cannot be written into the topic {}: "
                            "the values of the headers are not nullable", quoteString(header_key), topic.name);
                    keys->insertData(header_key.data(), header_key.size());
                    values->insertData(header_value->data(), header_value->size());
                    ++offset;
                }
                offsets->getData().push_back(offset);
            }

            MutableColumns tuple_columns;
            tuple_columns.push_back(std::move(keys));
            tuple_columns.push_back(std::move(values));
            MutableColumnPtr tuple = ColumnTuple::create(std::move(tuple_columns));
            MutableColumnPtr offsets_column = std::move(offsets);
            MutableColumnPtr nested = ColumnArray::create(std::move(tuple), std::move(offsets_column));
            block.insert({ColumnMap::create(std::move(nested)), type, "headers"});
        }

        String query = fmt::format("INSERT INTO {} (", tableName(topic));
        for (size_t i = 0; i < block.columns(); ++i)
            query += (i ? ", " : "") + backQuote(block.getByPosition(i).name);
        query += ") FORMAT Native\n";

        {
            WriteBufferFromString out(query, AppendModeTag{});
            NativeWriter writer(out, 0, std::make_shared<const Block>(block.cloneEmpty()));
            writer.write(block);
            writer.flush();
            out.finalize();
        }

        if (batch.producer_id >= 0)
        {
            /// An idempotent producer retries a batch with the same sequence number.
            context->setSetting("insert_deduplicate", Field(true));
            context->setSetting("insert_deduplication_token", Field(fmt::format(
                "kafka:{}:{}:{}:{}", batch.producer_id, batch.producer_epoch, partition, batch.base_sequence)));
        }

        chassert(block.getNames() == column_names);
        executeQueryWithData(query, context);
    }
}


OffsetForTimestamp getOffsetForTimestamp(const Topic & topic, Int32 partition, Int64 timestamp, const QueryContextFactory & make_context)
{
    OffsetForTimestamp res;
    const auto states = getPartitionStates(topic, {partition}, make_context());
    const auto & state = states.at(partition);

    if (timestamp == -1)
    {
        res.offset = state.high_watermark;
        return res;
    }
    if (timestamp == -2)
    {
        res.offset = state.log_start_offset;
        return res;
    }

    if (!topic.timestamp_type || state.safe_block_number < 0)
        return res;

    /// A `NULL` timestamp of a nullable column is `-1`, as in `Fetch`: it is never found by a timestamp
    /// and is the smallest one for the largest timestamp.
    String timestamp_expression = fmt::format("ifNull(toUnixTimestamp64Milli(CAST({} AS Nullable(DateTime64(3)))), -1)", backQuote("timestamp"));
    String condition;
    String order;
    if (timestamp == -3)
    {
        order = fmt::format("{} DESC, _block_number, _block_offset", timestamp_expression);
    }
    else
    {
        condition = fmt::format(" AND {} >= {}", timestamp_expression, timestamp);
        order = "_block_number, _block_offset";
    }

    runSelect(
        fmt::format(
            "SELECT _block_number, _block_offset, {} FROM {} WHERE _partition_id = {} AND _block_number <= {} AND _block_offset <= {}{} ORDER BY {} LIMIT 1",
            timestamp_expression, tableName(topic), quoteString(topic.partitionId(partition)), state.safe_block_number, MAX_BLOCK_OFFSET,
            condition, order),
        make_context(),
        [&](const Block & block)
        {
            if (block.rows())
            {
                res.offset = makeOffset(block.getByPosition(0).column->getUInt(0), block.getByPosition(1).column->getUInt(0));
                res.timestamp = block.getByPosition(2).column->getInt(0);
            }
            return true;
        });

    return res;
}


void createTopic(
    const String & name,
    Int32 num_partitions,
    const std::vector<std::pair<String, std::optional<String>>> & configs,
    bool validate_only,
    const BrokerSettings & settings,
    const QueryContextFactory & make_context)
{
    if (num_partitions == -1)
        num_partitions = 1;
    if (num_partitions <= 0)
        throw Error(ErrorCode::INVALID_PARTITIONS, ErrorCodes::BAD_ARGUMENTS, "The number of partitions must be positive");
    if (num_partitions > MAX_NUM_PARTITIONS)
        throw Error(ErrorCode::INVALID_PARTITIONS, ErrorCodes::BAD_ARGUMENTS,
            "The number of partitions {} is larger than the limit of {}", num_partitions, MAX_NUM_PARTITIONS);

    auto context = make_context();
    StorageID table_id = topicTableId(name, settings, context);

    String ttl;
    for (const auto & [config_name, config_value] : configs)
    {
        /// A config without a value is the default one.
        if (!config_value)
            continue;

        if (config_name == "retention.ms")
        {
            Int64 retention_ms = 0;
            if (!tryParse(retention_ms, *config_value) || retention_ms < -1)
                throw Error(ErrorCode::INVALID_CONFIG, ErrorCodes::BAD_ARGUMENTS, "Invalid value of `retention.ms`: {}", *config_value);
            /// A record without a timestamp (-1 in Kafka) is stored as a time before 1970, which would make it expired
            /// as soon as it is written, so its retention is counted from the time it was written, as in Kafka,
            /// where such records are retained by the time of the log segment.
            /// `TTL` is checked with a precision of one second: the expiry time in milliseconds is rounded up to a whole
            /// second, so a record is never deleted before `retention.ms` passes, and at most one second later.
            /// A retention of more than 3000 years (such as `Long.MAX_VALUE`) never expires a record, and the sum would
            /// overflow, so there is no `TTL` then. As in Kafka, -1 is no limit, and 0 expires the records at the next merge.
            static constexpr Int64 max_retention_ms = 100'000'000'000'000;
            if (retention_ms >= 0 && retention_ms < max_retention_ms)
                ttl = fmt::format(
                    " TTL toDateTime64(intDiv(toUnixTimestamp64Milli(if(toUnixTimestamp64Milli(timestamp) < 0, append_time, timestamp))"
                    " + {} + 999, 1000), 0)",
                    retention_ms);
        }
        else if (config_name == "cleanup.policy" && *config_value == "delete")
        {
            /// The records are deleted by retention, which is what the topics do.
        }
        else
        {
            /// The other configs are not applied, so the topic is not created rather than created without them.
            throw Error(ErrorCode::INVALID_CONFIG, ErrorCodes::BAD_ARGUMENTS,
                "The config {} = {} of a topic is not supported, only `retention.ms` and `cleanup.policy` = `delete` are",
                quoteString(config_name), quoteString(*config_value));
        }
    }

    /// The time when a record was written, for the retention of the records without a timestamp.
    const String append_time_column = ttl.empty() ? "" : "append_time DateTime64(3) MATERIALIZED now64(3), ";

    /// A row inserted with SQL without the column `timestamp` has no timestamp, as a record without one (-1 in Kafka):
    /// it is read back as -1 rather than as `1970-01-01`, and its retention is counted from `append_time`,
    /// rather than being expired as soon as it is written.
    String query = fmt::format(
        "CREATE TABLE {} (partition UInt32, key Nullable(String), value Nullable(String), "
        "timestamp DateTime64(3) DEFAULT fromUnixTimestamp64Milli(toInt64(-1), 'UTC'), headers Map(String, String), "
        "{}CONSTRAINT partition_count CHECK partition < {}) "
        "ENGINE = {} PARTITION BY partition ORDER BY tuple(){} "
        "SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1, "
        "add_minmax_index_for_block_number_column = 1, add_minmax_index_for_block_offset_column = 1, "
        "part_minmax_index_columns = 'with_block_number_offset'",
        table_id.getFullTableName(), append_time_column, num_partitions, settings.topic_engine, ttl);

    /// A topic is a table of the `MergeTree` family: with another engine of `kafka_protocol.topic_engine` the query fails
    /// (it has the settings of `MergeTree`) or creates a table that is not a topic. It is checked before the query,
    /// so that a request with `validate_only` fails in the same way as the real creation.
    ParserCreateQuery parser;
    auto ast = parseQuery(parser, query, 0, DBMS_DEFAULT_MAX_PARSER_DEPTH, DBMS_DEFAULT_MAX_PARSER_BACKTRACKS);
    const auto & create = ast->as<const ASTCreateQuery &>();
    const String & engine = create.storage->engine->name;
    if (!StorageFactory::instance().getAllStorages().contains(engine) || !engine.ends_with("MergeTree"))
        throw Error(ErrorCode::INVALID_CONFIG, ErrorCodes::BAD_ARGUMENTS,
            "The table engine {} of `kafka_protocol.topic_engine` is not an engine of the `MergeTree` family", engine);

    if (validate_only)
    {
        /// The other checks of the real creation that do not create anything: the grants and the database.
        context->checkAccess(AccessType::CREATE_TABLE, table_id.database_name, table_id.table_name);
        /// Checked by `CREATE TABLE` as well (it is only required with `table_engines_require_grant`).
        context->checkAccess(AccessType::TABLE_ENGINE, engine);
        auto database = DatabaseCatalog::instance().getDatabase(table_id.database_name);

        /// The arguments of a `Replicated*MergeTree` engine (the path in Keeper and the replica name, from the engine
        /// or from `default_replica_path` and `default_replica_name`) are resolved with the macros as by the real creation,
        /// so that e.g. a missing macro fails the request. The real creation assigns a UUID to a table in a database with UUIDs.
        StorageID resolved_table_id = table_id;
        if (database->getUUID() != UUIDHelpers::Nil)
            resolved_table_id.uuid = UUIDHelpers::generateV4();
        extractZnodeInfoFromReplicatedTableDef(create, resolved_table_id, LoadingStrictnessLevel::CREATE, context);
        return;
    }

    runQuery(query, context);
}

void deleteTopic(const StorageID & table_id, const QueryContextFactory & make_context)
{
    runQuery(fmt::format("DROP TABLE {} SYNC", table_id.getFullTableName()), make_context());
}


void runSelect(const String & query, ContextMutablePtr context, const std::function<bool(const Block &)> & on_block, bool internal)
{
    QueryScope query_scope = QueryScope::create(context);
    auto [ast, io] = executeQuery(query, context, QueryFlags{.internal = internal});

    try
    {
        PullingPipelineExecutor executor(io.pipeline);
        Block block;
        while (executor.pull(block))
        {
            if (block.rows() && !on_block(block))
            {
                executor.cancel();
                break;
            }
        }
        io.onFinish();
    }
    catch (...)
    {
        io.onException();
        throw;
    }
}

void runQueryWithData(const String & query_with_data, ContextMutablePtr context)
{
    QueryScope query_scope = QueryScope::create(context);
    executeQueryWithData(query_with_data, context);
}

void executeQueryWithData(const String & query_with_data, ContextMutablePtr context)
{
    ReadBufferFromString in(query_with_data);
    NullWriteBuffer out;
    executeQuery(in, out, context, {});
    out.finalize();
}

void runQuery(const String & query, ContextMutablePtr context)
{
    QueryScope query_scope = QueryScope::create(context);
    auto [ast, io] = executeQuery(query, context);

    try
    {
        if (io.pipeline.initialized())
        {
            if (io.pipeline.pulling())
            {
                PullingPipelineExecutor executor(io.pipeline);
                Block block;
                while (executor.pull(block))
                {
                }
            }
            else
            {
                executeTrivialBlockIO(io, context);
                return;
            }
        }
        io.onFinish();
    }
    catch (...)
    {
        io.onException();
        throw;
    }
}

}

}
