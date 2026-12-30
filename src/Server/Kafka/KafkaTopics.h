#pragma once

#include <Server/Kafka/KafkaProtocol.h>

#include <Core/NamesAndTypes.h>
#include <DataTypes/IDataType.h>
#include <Interpreters/Context_fwd.h>
#include <Parsers/StorageID.h>
#include <Storages/IStorage_fwd.h>

#include <functional>
#include <map>
#include <memory>
#include <string_view>
#include <vector>


namespace Poco::Util
{
class AbstractConfiguration;
}

namespace DB
{
class MergeTreeData;
}

/** A Kafka topic is a MergeTree table with the persistent `_block_number` and `_block_offset` columns
  * (the table settings `enable_block_number_column` and `enable_block_offset_column`).
  *
  * The table stores the records in the columns `value`, and optionally `key`, `timestamp` and `headers`.
  * An unpartitioned table is a topic with one partition. A table partitioned by a single integer column
  * is a topic with the partitions numbered by the values of this column. The number of partitions is taken
  * from a constraint `CHECK <column> < N`, or from the largest existing partition otherwise.
  *
  * The offset of a record is `_block_number << 24 | _block_offset`: the offsets are ascending in the
  * order of commit, and have gaps between blocks, as in a compacted Kafka topic. Every inserted record
  * batch is one block. The records are read with a streaming query (`FROM table STREAM`), which only
  * returns the committed prefix of blocks of every partition, so the offsets never go backwards
  * even with concurrent inserts into a `ReplicatedMergeTree`.
  */
namespace DB::KafkaBroker
{

struct BrokerSettings
{
    /// The database of the topics with unqualified names. A topic `db.table` is a table in the database `db`, if it exists.
    String database = "default";

    /// The host and port to return to clients in the metadata. By default, the address the client connected to.
    /// `advertised_port_secure` is returned to the clients connected to `kafka_port_secure`.
    String advertised_host;
    UInt16 advertised_port = 0;
    UInt16 advertised_port_secure = 0;

    String cluster_id = "ClickHouse";

    /// Whether to write the queries made for Kafka requests to `system.query_log`.
    bool log_queries = false;

    UInt64 max_request_size = 100 * 1024 * 1024;

    /// The limit of memory for the decoded records of one batch of a Produce request: the decompressed data and the parsed records.
    /// The batches of a request are decoded one at a time. It protects from the batches that are small only when compressed.
    UInt64 max_decoded_batch_size = 1024 * 1024 * 1024;

    /// The time to receive a whole request after its first byte. A connection that stalls in the middle of a request is closed.
    UInt64 request_receive_timeout_ms = 60000;

    /// The delay of the first rebalance of a group, to let more members join, as `group.initial.rebalance.delay.ms` of Kafka.
    UInt64 group_initial_rebalance_delay_ms = 3000;

    /// The table with the committed offsets of consumer groups, created on the first commit.
    String offsets_table = "__consumer_offsets";

    /// The table engine of the tables created by `CreateTopics`.
    String topic_engine = "MergeTree";

    /// The format of the messages of the tables without a column `value` and without the table setting `kafka_format`.
    String format = "JSONEachRow";

    /// Whether a Metadata request creates the missing topics, if the client allows it, as `auto.create.topics.enable` of Kafka.
    bool auto_create_topics = false;
    Int32 default_num_partitions = 1;

    void load(const Poco::Util::AbstractConfiguration & config, const String & prefix);
};

using QueryContextFactory = std::function<ContextMutablePtr()>;

struct Topic
{
    String name;
    StorageID table_id = StorageID::createEmpty();
    StoragePtr storage;
    MergeTreeData * data = nullptr;

    /// Empty for an unpartitioned table.
    String partition_column;
    Int32 num_partitions = 1;

    DataTypePtr key_type;
    DataTypePtr value_type;
    DataTypePtr timestamp_type;
    DataTypePtr headers_type;

    /// Non-empty if the rows are serialized into the messages in this format; then `value_type` is null,
    /// and the message contains `value_columns`.
    String format;
    bool binary_format = false;
    NamesAndTypesList value_columns;

    [[nodiscard]] String partitionId(Int32 partition) const;
    [[nodiscard]] std::optional<Int32> partitionIndex(const String & partition_id) const;
    [[nodiscard]] bool hasPartition(Int32 partition) const { return partition >= 0 && partition < num_partitions; }
};

using TopicPtr = std::shared_ptr<const Topic>;

struct TopicResolution
{
    TopicPtr topic;
    ErrorCode error = ErrorCode::NONE;
    String error_message;
};

/// The limit of the length of a topic name is the same as in Kafka.
constexpr bool isValidTopicName(std::string_view name)
{
    return !name.empty() && name.size() <= 249;
}

/// The limit of the number of partitions of a topic. Every request for the metadata of a topic lists all its partitions,
/// so a topic with an arbitrary number of them (up to 2^31 - 1 in the protocol) would make a tiny request build a huge response.
/// `CreateTopics` rejects a larger number, a `CHECK` constraint of a table does not advertise more partitions,
/// and a table with a part in a partition beyond the limit is not a topic.
constexpr Int32 MAX_NUM_PARTITIONS = 10'000;

/// The limit of the total number of partitions of all topics in one `Metadata` response (a few megabytes of the response),
/// because a request can name many topics, or none to list all of them. A request for more partitions closes the connection.
constexpr size_t MAX_METADATA_PARTITIONS = 100'000;

TopicResolution resolveTopic(const String & name, const BrokerSettings & settings, ContextPtr context);

/// The names of the topics in the default database, which the user is allowed to see.
std::vector<String> listTopics(const BrokerSettings & settings, ContextPtr context);

/// The offset of a record is `_block_number << BLOCK_OFFSET_BITS | _block_offset`. The number of the bits for the block
/// number is the larger part of the 63 bits of a non-negative offset: every produced record batch is a block, so a busy topic
/// has many blocks, while a block rarely has many rows (an insert is split into blocks of `max_insert_block_size` rows).
constexpr size_t BLOCK_OFFSET_BITS = 24;
constexpr UInt64 MAX_BLOCK_OFFSET = (1ULL << BLOCK_OFFSET_BITS) - 1;

/// The offset of the row `block_offset` of the block. Throws if it does not fit into a non-negative `Int64`,
/// or the block has too many rows: the offsets must not go backwards or collide with the offsets of other blocks.
Int64 makeOffset(UInt64 block_number, UInt64 block_offset);

/// The offset after the last row of the block, given the number of its rows.
Int64 makeEndOffset(UInt64 block_number, UInt64 end_offset);

constexpr Int64 offsetBlockNumber(Int64 offset)
{
    return offset >> BLOCK_OFFSET_BITS;
}

constexpr Int64 offsetBlockOffset(Int64 offset)
{
    return offset & MAX_BLOCK_OFFSET;
}

struct PartitionState
{
    Int64 log_start_offset = 0;
    Int64 high_watermark = 0;
    /// The highest block number up to which all blocks are committed, -1 if none.
    Int64 safe_block_number = -1;
};

/// Checks that the user of `context` may read the records of the topic.
void checkReadAccess(const Topic & topic, const ContextPtr & context);

/// The current committed bounds of the partitions of a topic. They do not depend on the user: the high watermark
/// is after the last committed row, even if a row policy hides it. Checks that the user of `context` may read the records.
std::map<Int32, PartitionState> getPartitionStates(const Topic & topic, const std::vector<Int32> & partitions, const ContextPtr & context);

/// The highest block numbers of the committed prefix of every partition, by partition id.
std::map<String, Int64> getSafeBlockNumbers(const Topic & topic);

struct FetchPartitionRequest
{
    Int32 partition = 0;
    Int64 offset = 0;
    Int32 max_bytes = 0;
};

struct FetchPartitionResult
{
    Int32 partition = 0;
    ErrorCode error = ErrorCode::NONE;
    Int64 high_watermark = -1;
    Int64 log_start_offset = -1;
    Int64 safe_block_number = -1;
    /// Encoded record batches.
    String records;
    size_t num_records = 0;
};

/// Reads the records of the partitions from the requested offsets, at most `max_bytes` in total (but at least one record).
/// If `max_bytes` is zero, reads no records and returns only the watermarks of the partitions.
std::vector<FetchPartitionResult> fetch(
    const Topic & topic,
    const std::vector<FetchPartitionRequest> & requests,
    size_t max_bytes,
    const QueryContextFactory & make_context);

/// Inserts the encoded record batches into one partition as one block per batch.
/// For an idempotent producer, the batch is deduplicated by its producer id, epoch and sequence number.
/// The batches are decoded one at a time, each within `max_decoded_batch_size` and the memory limit of its `INSERT` query.
void produce(
    const Topic & topic,
    Int32 partition,
    std::string_view record_batches,
    size_t max_decoded_batch_size,
    const QueryContextFactory & make_context);

struct OffsetForTimestamp
{
    Int64 offset = -1;
    Int64 timestamp = -1;
};

/// The first offset with the timestamp greater or equal to the given one, as the ListOffsets request.
/// The timestamp -1 means the latest offset, -2 the earliest, -3 the record with the largest timestamp.
OffsetForTimestamp getOffsetForTimestamp(const Topic & topic, Int32 partition, Int64 timestamp, const QueryContextFactory & make_context);

/// Creates a table for a topic.
void createTopic(
    const String & name,
    Int32 num_partitions,
    const std::vector<std::pair<String, std::optional<String>>> & configs,
    bool validate_only,
    const BrokerSettings & settings,
    const QueryContextFactory & make_context);

/// Drops the table of a topic. The caller must not hold a reference to the table, because the drop waits for all of them to be released.
void deleteTopic(const StorageID & table_id, const QueryContextFactory & make_context);

/// Runs a query and passes the blocks of its result to the callback, which returns false to stop the query.
/// An internal query is a query of the server, not of a user.
void runSelect(const String & query, ContextMutablePtr context, const std::function<bool(const Block &)> & on_block, bool internal = false);

/// Runs a query with no result.
void runQuery(const String & query, ContextMutablePtr context);

/// Runs an INSERT query with the data after the query text.
void runQueryWithData(const String & query_with_data, ContextMutablePtr context);

/// The same in the query scope of the caller.
void executeQueryWithData(const String & query_with_data, ContextMutablePtr context);

}
