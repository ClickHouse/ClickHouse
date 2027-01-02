#pragma once

#include <Interpreters/InsertDeduplication.h>
#include <Interpreters/MergeTreeTransactionHolder.h>
#include <Storages/MergeTree/MergeTreeCommittingBlock.h>
#include <Storages/MergeTree/MergeTreePartInfo.h>
#include <Common/Logger.h>

#include <memory>
#include <string>
#include <vector>

namespace DB
{

class IMergeTreeDataPart;
class MergeTreeDeduplicationLog;

class BlockAllocation
{
public:
    BlockAllocation(
        LoggerPtr log,
        std::unique_ptr<PlainCommittingBlockHolder> block_holder_,
        std::shared_ptr<MergeTreeDeduplicationLog> deduplication_log_,
        IMergeTreeDataPart & part,
        const std::vector<DeduplicationHash> & deduplication_hashes);

    /// Block ids already in the dedup log: the block is a replay, and nothing is published.
    [[nodiscard]] const std::vector<std::string> & dedupConflicts() const { return dedup_conflicts; }

    void registerBlock(const MergeTreeTransactionPtr & txn);

private:
    std::unique_ptr<PlainCommittingBlockHolder> block_holder;
    std::shared_ptr<MergeTreeDeduplicationLog> deduplication_log;
    MergeTreePartInfo part_info;
    std::vector<std::string> block_ids;
    std::vector<std::string> dedup_conflicts;
};

}
