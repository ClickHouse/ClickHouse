#pragma once

#include <Core/NamesAndTypes.h>
#include <Core/UUID.h>
#include <Interpreters/Context_fwd.h>
#include <Storages/MergeTree/InsertCommitParticipant.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/ZooKeeper/ZooKeeper.h>

#include <functional>

namespace DB
{
class DeduplicationInfo;
class ZooKeeperWithFaultInjection;
using ZooKeeperWithFaultInjectionPtr = std::shared_ptr<ZooKeeperWithFaultInjection>;

/// How records in a `ReplicatedMergeTree` table get offsets for Kafka clients, see `KafkaPartitionId` of the Kafka protocol endpoint.

/// Block numbers start again in every partition, so a position begins with the day.
inline constexpr Int64 kafka_blocks_per_day = 1 << 27;
/// One insert allocates one block per physical partition. The low bits hold the ordinal of a record among the records
/// of the same key in the block, so a merge or a change in physical row order cannot renumber records.
inline constexpr Int64 kafka_offsets_per_block = 1 << 20;

/// The types that both directions rely on. An `ALTER` can change them at any time, so check the ones that are used.
void checkKafkaColumns(const NamesAndTypesList & columns);

/// The day that inserts go to, from Keeper. It is the same for all replicas, whatever their clocks say, and never goes back.
struct KafkaDay
{
    Int64 number = -1;
    Int32 version = -1;

    static String path(const String & table_path);
    /// Starts the next day if it is time for that.
    template <typename KeeperPtr>
    static KafkaDay get(const KeeperPtr & keeper, const String & table_path, Int64 unix_ms);

    /// The clock of this server can be behind the one that has started the day.
    Int64 clamp(Int64 unix_ms) const;
    /// Fails the commit if another day has begun: consumers may have gone on already.
    void addCheck(const String & table_path, Int64 block_number, Coordination::Requests & ops) const;
};

/// Version 7: the time prefix lets the sorting key keep neighboring blocks together, so a replay can skip granules.
UUID makeKafkaBatchId(Int64 unix_ms);

/// For an insert that does not come from the endpoint, into a table with `assign_kafka_offsets`.
/// Equal rows are not duplicates there, only equal tokens are. If one block does not have enough offsets for all rows, returns the pieces
/// to insert one after another.
VectorWithMemoryTracking<Chunk> splitKafkaInsert(const Block & block, DeduplicationInfo & deduplication_info);
/// Prepares the block, and `deduplication_info` for the case that some of the rows are duplicates.
std::shared_ptr<IInsertCommitParticipant> startKafkaInsert(
    const String & table_path,
    const std::function<zkutil::ZooKeeperPtr()> & get_session,
    const ZooKeeperWithFaultInjectionPtr & zookeeper,
    const ContextPtr & context,
    Block & block,
    DeduplicationInfo & deduplication_info);

class KafkaInsert final : public IInsertCommitParticipant
{
public:
    KafkaInsert(String table_path_, const KafkaDay & day_, Int64 unix_ms_);

    void beforeSplit(Block & block) const override;
    void beforeWrite(Block & block) const override;
    void addOperations(Int64 block_number, size_t rows, Coordination::Requests & ops) override;
    void onConflict() override;

private:
    const String table_path;
    const KafkaDay day;
    const Int64 unix_ms;
    const UUID batch_id;
};
}
