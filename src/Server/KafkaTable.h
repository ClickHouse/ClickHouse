#pragma once

#include <Access/Common/AccessType.h>
#include <Common/MapWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/ZooKeeper/ZooKeeper.h>
#include <Core/NamesAndTypes.h>
#include <Core/UUID.h>
#include <Interpreters/Context_fwd.h>
#include <Parsers/StorageID.h>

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

/// For all buckets. Asks Keeper.
MapWithMemoryTracking<String, Int64> getHighestKafkaBlocks(const ContextPtr & context, const KafkaEndpoint & endpoint);

/// `block` is not here. Returns the last block of the hole if nothing can appear in it anymore, because its parts were removed.
std::optional<Int64> getEndOfRemovedBlocks(const ContextPtr & context, const KafkaEndpoint & endpoint, const String & bucket, Int64 block, Int64 last);

/// For queries that must return everything that they ask for, or fail. The access of the user must have been checked.
ContextMutablePtr makeKafkaReadContext(const ContextPtr & global_context);

/// Runs a query and returns its output.
String executeKafkaQuery(ContextMutablePtr query_context, const String & sql);

/// First to last block.
using BlockRanges = std::map<Int64, Int64>;

struct KafkaPin
{
    /// Blocks up to this one are complete in the pinned parts. Less than the first requested block if that one is missing.
    Int64 last;
    double bytes_per_row = 0;
};

/// Takes a snapshot of the parts of a bucket and makes the queries of this context read exactly these parts.
/// Every block of the resulting range is in the parts, or is in `gaps`, the blocks that can never appear.
/// The range starts at `first` and ends at `last` or earlier, to stay near `max_bytes`.
KafkaPin pinCompleteBlocks(
    const ContextMutablePtr & query_context, const KafkaEndpoint & endpoint, const String & bucket, const BlockRanges & gaps, Int64 first, Int64 last, size_t max_bytes);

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
