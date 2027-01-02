#include <Core/Streaming/QuerySnapshots/CursorSnapshot.h>

#include <Common/typeid_cast.h>

namespace DB
{

void CursorStepSnapshot::addProcessorSnapshot(std::shared_ptr<const IProcessorSnapshot> snapshot)
{
    mergeCursors(cursor, typeid_cast<const CursorProcessorSnapshot &>(*snapshot).cursor);
}

void CursorStepSnapshot::mergeStepSnapshot(const IStepSnapshot & other)
{
    mergeCursors(cursor, typeid_cast<const CursorStepSnapshot &>(other).cursor);
}

std::shared_ptr<IStepSnapshot> CursorStepSnapshotFactory::createStepSnapshot() const
{
    auto snapshot = std::make_shared<CursorStepSnapshot>();
    snapshot->cursor = std::make_shared<CursorTreeNode>();
    return snapshot;
}

}
