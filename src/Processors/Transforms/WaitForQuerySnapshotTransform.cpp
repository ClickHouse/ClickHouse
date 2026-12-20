#include <Processors/Transforms/WaitForQuerySnapshotTransform.h>

#include <Core/Streaming/QuerySnapshots/IQuerySnapshotStore.h>
#include <Processors/Port.h>
#include <Common/EventFD.h>
#include <Common/Exception.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int NOT_IMPLEMENTED;
}

WaitForQuerySnapshotTransform::WaitForQuerySnapshotTransform(SharedHeader header, QuerySnapshotStorePtr store_)
    : IProcessor({header}, {header})
    , store(std::move(store_))
{
}

IProcessor::Status WaitForQuerySnapshotTransform::prepare()
{
    auto & input = inputs.front();
    auto & output = outputs.front();

    if (output.isFinished())
    {
        input.close();
        return Status::Finished;
    }

    if (!output.canPush())
    {
        input.setNotNeeded();
        return Status::PortFull;
    }

    if (input.isFinished())
    {
        if (!store->getLastCommittedSnapshot())
            return Status::Async;

        output.finish();
        return Status::Finished;
    }

    input.setNeeded();
    if (!input.hasData())
        return Status::NeedData;

    output.push(input.pull(/*set_not_needed=*/true));
    return Status::PortFull;
}

void WaitForQuerySnapshotTransform::work()
{
    /// Nothing to do: the descriptor of `schedule` became readable, so `prepare` checks the snapshot again.
}

int WaitForQuerySnapshotTransform::schedule()
{
#if defined(OS_LINUX) || defined(OS_DARWIN)
    /// The event is registered once: once written, it stays readable.
    if (!snapshot_committed)
    {
        snapshot_committed = std::make_shared<EventFD>();
        store->notifyOnCommit([event = snapshot_committed]
        {
            /// Writing to an eventfd fails only on a counter overflow, which cannot happen for a single write.
            [[maybe_unused]] const bool written = event->write();
            chassert(written);
        });
    }
    return snapshot_committed->fd;
#else
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Waiting for the query snapshot is not supported on this platform");
#endif
}

}
