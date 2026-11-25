#pragma once

#include <Storages/MergeTree/MergeTreeData.h>

namespace DB
{

struct MergeSelectorChoice;

}


struct PreformattedMessage;

#include <expected>

namespace DB
{

std::expected<FutureMergedMutatedPartPtr, PreformattedMessage> constructFuturePart(const MergeTreeData & data, const MergeSelectorChoice & choice, MergeTreeData::DataPartStates lookup_statuses);

}
