#pragma once

#include <Core/Streaming/CursorTree.h>
#include <Core/Streaming/QuerySnapshots/QuerySnapshot.h>

#include <memory>

namespace DB
{

struct StreamFromMergeTreeSnapshot final : public IStepSnapshot
{
    CursorTreeNodePtr cursor;

    void addProcessorSnapshot(std::shared_ptr<const IProcessorSnapshot> snapshot) override;
    void mergeStepSnapshot(const IStepSnapshot & other) override;
};

class StreamFromMergeTreeSnapshotFactory final : public IStepSnapshotFactory
{
public:
    [[nodiscard]] std::shared_ptr<IStepSnapshot> createStepSnapshot() const override;
};

/// The cursor of a query snapshot whose only step is a stream read (of `MergeTree`, or a `CursorStepSnapshot` of another engine).
/// TODO: Remove once IRMV will be able to record the full query snapshot.
CursorTreeNodePtr getStreamCursor(const QuerySnapshot & snapshot);

}
