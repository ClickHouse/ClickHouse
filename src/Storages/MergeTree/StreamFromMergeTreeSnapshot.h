#pragma once

#include <Core/Streaming/CursorTree.h>
#include <Core/Streaming/QuerySnapshots/QuerySnapshot.h>

#include <memory>

namespace DB
{

/// The snapshot of a step that reads a stream: the cursor the read advanced to.
struct IStreamStepSnapshot : public IStepSnapshot
{
    CursorTreeNodePtr cursor;
};

struct StreamFromMergeTreeSnapshot final : public IStreamStepSnapshot
{

    void addProcessorSnapshot(std::shared_ptr<const IProcessorSnapshot> snapshot) override;
    void mergeStepSnapshot(const IStepSnapshot & other) override;
};

class StreamFromMergeTreeSnapshotFactory final : public IStepSnapshotFactory
{
public:
    [[nodiscard]] std::shared_ptr<IStepSnapshot> createStepSnapshot() const override;
};

/// The cursor of a query snapshot whose only step is a stream read.
/// TODO: Remove once IRMV will be able to record the full query snapshot.
CursorTreeNodePtr getStreamCursor(const QuerySnapshot & snapshot);

}
