#include <Storages/MergeTree/UniqueKey/BlockAllocation.h>

#include <Interpreters/MergeTreeTransaction.h>
#include <Storages/MergeTree/IMergeTreeDataPart.h>
#include <Storages/MergeTree/MergeTreeDeduplicationLog.h>
#include <Common/Exception.h>
#include <Common/logger_useful.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

BlockAllocation::BlockAllocation(
    LoggerPtr log,
    std::unique_ptr<PlainCommittingBlockHolder> block_holder_,
    std::shared_ptr<MergeTreeDeduplicationLog> deduplication_log_,
    IMergeTreeDataPart & part,
    const std::vector<DeduplicationHash> & deduplication_hashes)
    : block_holder(std::move(block_holder_))
    , deduplication_log(std::move(deduplication_log_))
    , block_ids(getDeduplicationBlockIds(deduplication_hashes))
{
    part.info.min_block = block_holder->block.number;
    part.info.max_block = block_holder->block.number;
    part.setName(part.getNewName(part.info));
    part_info = part.info;

    if (block_ids.empty())
        return;

    chassert(deduplication_log);
    for (const auto & block_id : block_ids)
    {
        if (!deduplication_log->containsAny({block_id}))
            continue;
        LOG_INFO(log, "Block with ID {} already exists; ignoring it", block_id);
        dedup_conflicts.push_back(block_id);
    }
}

void BlockAllocation::registerBlock(const MergeTreeTransactionPtr & txn)
{
    if (block_ids.empty())
        return;

    if (!deduplication_log->addPart(block_ids, part_info).empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "UNIQUE KEY INSERT: the block of part {} was deduplicated after its lookup", part_info.getPartNameForLogs());

    /// A rollback from outside may have run before the ids were added.
    if (txn->getState() == MergeTreeTransaction::ROLLED_BACK)
        deduplication_log->dropPart(part_info);
}

}
