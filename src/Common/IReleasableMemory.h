#pragma once

class MemoryTracker;

namespace DB
{

/// Memory that the threads of a query can do without, like the work intervals that `EXPLAIN ANALYZE` records to time the steps
/// of the query. It is the query's memory, charged to its trackers like the rest. But when an allocation of one of these threads
/// is about to exceed a memory limit, the tracker asks for this memory back before it fails the allocation, and fails it only if
/// it still does not fit. See `MemoryTracker::addReleasableMemory`.
class IReleasableMemory
{
public:
    virtual ~IReleasableMemory() = default;

    /// Frees the memory before it returns: on the calling thread, or by waiting for another thread that is freeing it. Called
    /// from inside an allocation that is over a limit, on any thread charged to the tracker. So it must not allocate, and must
    /// not wait for anything that a thread does while it allocates.
    virtual void releaseMemory() noexcept = 0;

private:
    friend class ::MemoryTracker;

    /// The next memory of the same tracker: the tracker links its list through the objects, so that adding one allocates nothing.
    IReleasableMemory * next_releasable_memory = nullptr;
};

}
