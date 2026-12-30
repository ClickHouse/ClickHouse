#pragma once

#include <Core/Streaming/QuerySnapshots/StreamStepSnapshot.h>
#include <Common/typeid_cast.h>

namespace DB
{

/// Given by a source of a stream read of an object storage table when the files of the read are over.
struct ObjectStorageSourceSnapshot final : public IProcessorSnapshot
{
    /// The end of the read, the same for all sources. Null for a table without data.
    CursorTreeNodePtr cursor;
};

struct StreamFromObjectStorageSnapshot final : public StreamStepSnapshot
{
    void addProcessorSnapshot(std::shared_ptr<const IProcessorSnapshot> snapshot) override
    {
        cursor = typeid_cast<const ObjectStorageSourceSnapshot &>(*snapshot).cursor;
    }

    void mergeStepSnapshot(const IStepSnapshot & other) override
    {
        cursor = typeid_cast<const StreamFromObjectStorageSnapshot &>(other).cursor;
    }
};

class StreamFromObjectStorageSnapshotFactory final : public IStepSnapshotFactory
{
public:
    [[nodiscard]] std::shared_ptr<IStepSnapshot> createStepSnapshot() const override
    {
        return std::make_shared<StreamFromObjectStorageSnapshot>();
    }
};

}
