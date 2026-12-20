#pragma once

#include <Core/Streaming/CursorTree.h>
#include <Core/Streaming/QuerySnapshots/QuerySnapshot.h>

#include <memory>

namespace DB
{

/// What a processor of a stream read saved: the cursor it advanced to.
struct CursorProcessorSnapshot final : public IProcessorSnapshot
{
    CursorTreeNodePtr cursor;
};

/// The cursor of a stream read step: the union of the cursors of its processors.
struct CursorStepSnapshot final : public IStepSnapshot
{
    CursorTreeNodePtr cursor;

    void addProcessorSnapshot(std::shared_ptr<const IProcessorSnapshot> snapshot) override;
    void mergeStepSnapshot(const IStepSnapshot & other) override;
};

class CursorStepSnapshotFactory final : public IStepSnapshotFactory
{
public:
    [[nodiscard]] std::shared_ptr<IStepSnapshot> createStepSnapshot() const override;
};

}
