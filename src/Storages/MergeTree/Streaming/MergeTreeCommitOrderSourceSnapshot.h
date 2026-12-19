#pragma once

#include <Core/Streaming/CursorTree.h>
#include <Core/Streaming/QuerySnapshots/QuerySnapshot.h>

namespace DB
{

struct MergeTreeCommitOrderSourceSnapshot final : public IProcessorSnapshot
{
    CursorTreeNodePtr cursor;
};

}
