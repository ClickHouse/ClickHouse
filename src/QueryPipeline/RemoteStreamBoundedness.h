#pragma once

#include <Common/VectorWithMemoryTracking.h>

#include <atomic>
#include <memory>

namespace DB
{

/// Whether the stream of a query that another server runs ends. The stream counts as ending from the first
/// block of rows without `BlockInfo::from_unbounded_stream`, or from the end of the source. A server writes
/// the same field on every block of a query, so the first block of one server decides. Several replicas can
/// send one stream (the offset modes of parallel replicas): when they run different versions, the stream
/// counts as ending once an older replica sends rows, because an older server never sends the field.
class RemoteStreamBoundedness
{
public:
    /// A report that the stream may never end changes nothing, and a report that it ends is final.
    void report(bool unbounded)
    {
        if (!unbounded)
            bounded.store(true, std::memory_order_release);
    }

    /// The source has ended, so it ends whatever it reported before.
    void reportEnd() { bounded.store(true, std::memory_order_release); }

    /// False until the stream reports that it ends, and true from then on.
    bool isBounded() const { return bounded.load(std::memory_order_acquire); }

private:
    std::atomic<bool> bounded = false;
};

using RemoteStreamBoundednessPtr = std::shared_ptr<RemoteStreamBoundedness>;
using RemoteStreamsBoundedness = VectorWithMemoryTracking<std::shared_ptr<const RemoteStreamBoundedness>>;

}
