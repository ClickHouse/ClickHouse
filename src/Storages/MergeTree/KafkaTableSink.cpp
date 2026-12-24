#include <Core/Settings.h>
#include <Interpreters/Context.h>
#include <Interpreters/InsertDeduplication.h>
#include <Storages/MergeTree/KafkaInsert.h>
#include <Storages/MergeTree/KafkaTableSink.h>
#include <Storages/StorageReplicatedMergeTree.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/ZooKeeper/ZooKeeperRetries.h>

namespace DB
{
namespace Setting
{
    extern const SettingsUInt64 insert_keeper_max_retries;
    extern const SettingsUInt64 insert_keeper_retry_initial_backoff_ms;
    extern const SettingsUInt64 insert_keeper_retry_max_backoff_ms;
}

void KafkaTableSink::consume(Chunk & chunk)
{
    const auto participant = chunk.getChunkInfos().get<InsertCommitParticipantInfo>();
    if (chunk.getNumRows() == 0 || (participant && participant->table == storage.getStorageID().uuid))
        return ReplicatedMergeTreeSink::consume(chunk);

    auto block = getHeader().cloneWithColumns(chunk.getColumns());
    /// One block does not have offsets for more rows. With a token it must stay whole: the parts would be duplicates of each other.
    const auto deduplication_info = chunk.getChunkInfos().getSafe<DeduplicationInfo>()->cloneSelf();
    deduplication_info->ignoreDataHashes();
    const size_t max_rows = deduplication_info->isDisabled() ? kafka_offsets_per_block : block.rows();
    if (block.rows() <= max_rows)
        return consumeRows(std::move(block), chunk);
    for (size_t begin = 0; begin < block.rows(); begin += max_rows)
        consumeRows(block.cloneWithCutColumns(begin, std::min(max_rows, block.rows() - begin)), chunk);
}

void KafkaTableSink::consumeRows(Block block, const Chunk & source)
{
    const auto & settings = context->getSettingsRef();
    const auto & path = storage.getZooKeeperPath();
    auto component_guard = Coordination::setCurrentComponent("KafkaTableSink::consume");
    std::shared_ptr<KafkaInsert> insert;
    ZooKeeperRetriesControl retries(
        "KafkaTableSink::consume",
        log,
        {settings[Setting::insert_keeper_max_retries],
         settings[Setting::insert_keeper_retry_initial_backoff_ms],
         settings[Setting::insert_keeper_retry_max_backoff_ms],
         context->getProcessListElement()});
    retries.retryLoop([&]
    {
        const auto zookeeper = createKeeper("KafkaTableSink::consume");
        const Int64 unix_ms = std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::system_clock::now().time_since_epoch()).count();
        insert = std::make_shared<KafkaInsert>(path, KafkaDay::get(zookeeper, path, unix_ms), unix_ms);
    });

    /// Equal rows are not duplicates of each other, only equal tokens are.
    auto deduplication_info = source.getChunkInfos().getSafe<DeduplicationInfo>()->cloneSelf();
    deduplication_info->ignoreDataHashes();
    deduplication_info->setPrepareRows([insert](Block & rows) { insert->beforeSplit(rows); });
    insert->beforeSplit(block);

    const size_t rows = block.rows();
    Chunk chunk(block.getColumns(), rows);
    chunk.getChunkInfos().add(std::move(deduplication_info));
    chunk.getChunkInfos().add(std::make_shared<InsertCommitParticipantInfo>(storage.getStorageID().uuid, std::move(insert)));
    ReplicatedMergeTreeSink::consume(chunk);
}
}
