#pragma once

#include <Access/Common/AccessType.h>
#include <Common/MapWithMemoryTracking.h>
#include <Common/PODArray.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/ZooKeeper/ZooKeeper.h>
#include <Core/NamesAndTypes.h>
#include <Core/UUID.h>
#include <Interpreters/Context_fwd.h>
#include <Parsers/StorageID.h>
#include <Storages/Kafka/Clients/Protocol/Records.h>
#include <Storages/MergeTree/Streaming/Cursors/CursorPromoter.h>

#include <chrono>
#include <optional>

namespace DB
{
/// Topic and logical partition.
using KafkaKey = std::pair<String, Int32>;

struct KafkaBrokerAddress
{
    Int32 id;
    String host;
    Int32 port;
};

struct KafkaEndpoint
{
    String user;
    StorageID table;
    VectorWithMemoryTracking<String> topics;
    Int32 partitions;
    Int32 broker_id;
    /// All replicas that serve this table, so that clients can continue with another one. If empty, clients see only this one,
    /// at the address that they have connected to.
    VectorWithMemoryTracking<KafkaBrokerAddress> brokers;
    /// Of the state of an idle producer in Keeper.
    std::chrono::milliseconds producer_expiration;
    /// Of the offsets of a consumer group without members.
    std::chrono::milliseconds offset_expiration;
    /// Of the batches that consumers get.
    Kafka::Protocol::CompressionType compression;
};

/// The table is partitioned by day, and by a hash of topic and partition if that is needed. The partitions of all days with the same
/// hash are a bucket. Block numbers start again in every partition, so the position of a block in its bucket begins with the day.
///
/// An insert only commits if the day in Keeper has not changed, and the day never goes back. So the first part of a later day proves
/// that nothing can be added to an earlier one, and positions grow in the order of commits.
inline constexpr Int64 kafka_blocks_per_day = 1 << 27;

struct KafkaPartitionId
{
    String bucket;
    /// Since 1970-01-01.
    Int64 day;

    static KafkaPartitionId parse(const String & partition_id);
    String toString() const;
    Int64 position(Int64 block) const { return day * kafka_blocks_per_day + block; }
};

/// One insert allocates one block per physical partition. The low bits hold the ordinal of a record among the records
/// of the same key in the block, so a merge or a change in physical row order cannot renumber records.
inline constexpr Int64 kafka_offsets_per_block = 1 << 20;

/// The buffer of `KafkaLog` is shared, and a producer needs to find its records after an insert, so row policies cannot be supported.
/// Checks on every request what a query would check. Returns the UUID of the table.
UUID checkKafkaAccess(const ContextPtr & context, const KafkaEndpoint & endpoint, AccessType access);

/// The types that both directions rely on. An `ALTER` can change them at any time, so check the ones that are used.
void checkKafkaColumns(const NamesAndTypesList & columns);

/// Throws unless the table can back a Kafka endpoint.
void validateKafkaTable(const ContextPtr & context, const KafkaEndpoint & endpoint);

/// The physical partition of a logical one. Its records have a common sequence of blocks.
String getKafkaBucket(const ContextPtr & context, const KafkaEndpoint & endpoint, const KafkaKey & key);


struct KafkaKeeper
{
    zkutil::ZooKeeperPtr client;
    String table_path;
    UUID table_uuid;
};
KafkaKeeper getKafkaKeeper(const ContextPtr & context, const KafkaEndpoint & endpoint);

/// False without a table or without a Keeper session.
bool isKafkaTableWritable(const ContextPtr & context, const KafkaEndpoint & endpoint);

/// Knows which blocks can still appear. Asks Keeper when it is created. All blocks are positions in a bucket.
class KafkaPromoters
{
public:
    KafkaPromoters(const ContextPtr & context, const KafkaEndpoint & endpoint);

    /// Whether nothing can appear between these two blocks. If they are of different days, the second one must have been seen.
    bool isEmptyBetween(const String & bucket, Int64 from, Int64 to) const;
    /// Of any replica, for all buckets.
    MapWithMemoryTracking<String, Int64> highestBlocks() const;

private:
    MapWithMemoryTracking<String, MapWithMemoryTracking<Int64, MergeTreeCursorPromoter>> buckets;
};

/// `block` is not here. Returns the last block of the hole if nothing can appear in it anymore, because its parts were removed.
std::optional<Int64> getEndOfRemovedBlocks(const ContextPtr & context, const KafkaEndpoint & endpoint, const String & bucket, Int64 block, Int64 last);

/// For queries that must return everything that they ask for, or fail. The access of the user must have been checked.
ContextMutablePtr makeKafkaReadContext(const ContextPtr & global_context);

/// Runs a query and returns its output.
PODArray<char> executeKafkaQuery(ContextMutablePtr query_context, const String & sql);

/// Where the first day of each bucket begins, no matter whether its records were removed since. Nothing was ever before that.
/// It is 0 if Keeper does not have all days anymore (`FORGET PARTITION`).
MapWithMemoryTracking<String, Int64> getKafkaBeginnings(const ContextPtr & context, const KafkaEndpoint & endpoint);

/// First to last block. They neither overlap nor touch.
using BlockRanges = std::map<Int64, Int64>;
void addBlockRange(BlockRanges & ranges, Int64 first, Int64 last);

struct KafkaPin
{
    /// Blocks up to this one are complete in the pinned parts. Less than the first requested block if that one is missing.
    Int64 last;
    /// Of the first pinned part. Nothing if there are no parts, only gaps.
    std::optional<Int64> day;
    double bytes_per_row = 0;
};

/// Takes a snapshot of the parts of a bucket and makes the queries of this context read exactly these parts.
/// Every block of the resulting range is in the parts, or is in `gaps`, the blocks that can never appear.
/// The range starts at `first` and ends at `last` or earlier, to stay near `max_bytes`. With `one_day` all parts are of the same day.
KafkaPin pinCompleteBlocks(
    const ContextMutablePtr & query_context, const KafkaEndpoint & endpoint, const String & bucket, const BlockRanges & gaps, Int64 first, Int64 last, size_t max_bytes, bool one_day);

struct KafkaLogStart
{
    /// The first block that has records, or that is missing, or `last + 1`.
    Int64 block;
    bool is_missing = false;
    /// The part of the block.
    String part;
};

/// Looks for records from `first` on. After a `TTL`, blocks can be in the parts without any records.
/// Does nothing if `known_part` still has the block `first`.
KafkaLogStart findKafkaLogStart(
    const ContextPtr & global_context, const KafkaEndpoint & endpoint, const String & bucket, const BlockRanges & gaps, Int64 first, Int64 last, const String & known_part);
}
