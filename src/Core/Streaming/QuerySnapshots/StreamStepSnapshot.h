#pragma once

#include <Core/Streaming/CursorTree.h>
#include <Core/Streaming/QuerySnapshots/QuerySnapshot.h>

namespace DB
{

/// The snapshot of a plan step that reads a stream.
struct StreamStepSnapshot : public IStepSnapshot
{
    /// Where the read has come to. Null if the step has read nothing that a cursor can point to.
    CursorTreeNodePtr cursor;
};

}
