#include <Storages/MergeTree/StreamFromMergeTreeSnapshot.h>

#include <Storages/MergeTree/Streaming/MergeTreeCommitOrderSourceSnapshot.h>

#include <Core/Streaming/QuerySnapshots/CursorSnapshot.h>

#include <Common/Exception.h>
#include <Common/typeid_cast.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

void StreamFromMergeTreeSnapshot::addProcessorSnapshot(std::shared_ptr<const IProcessorSnapshot> snapshot)
{
    mergeCursors(cursor, typeid_cast<const MergeTreeCommitOrderSourceSnapshot &>(*snapshot).cursor);
}

void StreamFromMergeTreeSnapshot::mergeStepSnapshot(const IStepSnapshot & other)
{
    mergeCursors(cursor, typeid_cast<const StreamFromMergeTreeSnapshot &>(other).cursor);
}

std::shared_ptr<IStepSnapshot> StreamFromMergeTreeSnapshotFactory::createStepSnapshot() const
{
    auto snapshot = std::make_shared<StreamFromMergeTreeSnapshot>();
    snapshot->cursor = std::make_shared<CursorTreeNode>();
    return snapshot;
}

CursorTreeNodePtr getStreamCursor(const QuerySnapshot & snapshot)
{
    if (snapshot.steps.size() != 1)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Expected a query snapshot of one stream read, got {} steps", snapshot.steps.size());

    const auto & step_snapshot = *snapshot.steps.begin()->second;
    if (const auto * cursor_step_snapshot = typeid_cast<const CursorStepSnapshot *>(&step_snapshot))
        return cursor_step_snapshot->cursor;
    return typeid_cast<const StreamFromMergeTreeSnapshot &>(step_snapshot).cursor;
}

}
