#include <Storages/MergeTree/InsertBlockInfo.h>

namespace DB
{

BlockWithPartition::BlockWithPartition(std::shared_ptr<Block> block_, Row partition_)
    : block(std::move(block_))
    , partition(std::move(partition_))
{
}

}
