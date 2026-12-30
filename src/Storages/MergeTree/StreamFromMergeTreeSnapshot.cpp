#include <Storages/MergeTree/StreamFromMergeTreeSnapshot.h>

#include <Storages/MergeTree/Streaming/MergeTreeCommitOrderSourceSnapshot.h>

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

    const auto * stream_snapshot = dynamic_cast<const StreamStepSnapshot *>(snapshot.steps.begin()->second.get());
    if (!stream_snapshot)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "The step of the query snapshot is not a stream read");
    return stream_snapshot->cursor;
}

}
