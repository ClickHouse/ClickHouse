#pragma once

#include <base/types.h>

#include <memory>
#include <optional>

namespace DB
{

enum class CostUnit;
class ISchedulerQueue;
class IAllocationQueue;
class ResourceSchedulingContext;
struct ResourceQueryState;
class ResourceRequest;
extern ResourceQueryState default_scheduling_state; // fallback state (see ResourceLink.cpp), keeps scheduling_state non-null
using ResourceCost = Int64;

/*
 * Everything required for resource consumption. Connection to a specific resource queue.
 */
struct ResourceLink
{
    /// Queue to enqueue resource requests to. Only one of the two fields is set.
    ISchedulerQueue * queue = nullptr; // queue for time-shared resources (CPU, network, etc)
    IAllocationQueue * allocation_queue = nullptr; // queue for space-shared resources (memory, disk, etc)

    /// Per-query scheduling pointers, stamped by the classifier that produced this link (both
    /// non-owning; the classifier owns them for the query's lifetime). `scheduling_context` is the
    /// query-global config (weight/priority/…); `scheduling_state` points straight at this query's
    /// per-resource slot for this leaf, so the query-aware schedulers reach it with one dereference.
    /// Requests tagged with this link carry both. `scheduling_context` is null for links not produced
    /// by a classifier (internal/test `getLink()`); `scheduling_state` defaults to the shared fallback
    /// state (never null) so the schedulers dereference it without a null check.
    ResourceSchedulingContext * scheduling_context = nullptr;
    ResourceQueryState * scheduling_state = &default_scheduling_state;

    /// Cost unit of the resource, set by the classifier. A consumer uses only a link of the unit it consumes.
    std::optional<CostUnit> unit = std::nullopt;

    /// Enqueue `request` into this link's time-shared `queue`, first stamping the query's scheduling
    /// pointers onto it (so the query-aware schedulers reach this query's state with one dereference).
    /// Returns false and does nothing when the link has no `queue` (unclassified/unlimited access) —
    /// the caller treats that as "granted for free". Uses `enqueueRequest`, not the budget-aware
    /// variant. Defined out-of-line to keep this widely-included header free of scheduler deps.
    bool enqueue(ResourceRequest * request) const;

    /// Identity is the resource target only; the context is derived from the same classifier as the
    /// queue, so it does not participate in comparison.
    bool operator==(const ResourceLink & rhs) const
    {
        return queue == rhs.queue && allocation_queue == rhs.allocation_queue;
    }

    explicit operator bool() const
    {
        return queue != nullptr || allocation_queue != nullptr;
    }

    void reset()
    {
        queue = nullptr;
        allocation_queue = nullptr;
        scheduling_context = nullptr;
        scheduling_state = &default_scheduling_state;
        unit.reset();
    }
};

/// The workload and the resources of the links in `IOSchedulingSettings`, for work that outlives the query
/// and has to get its own links (from its own classifier) for the same workload. An empty name has no link.
struct IOSchedulingWorkload
{
    String workload;
    String read_resource;
    String write_resource;
};

/*
 * Everything required for IO scheduling.
 * Note that raw pointer are stored inside, so make sure that `ClassifierPtr` that produced
 * resource links will outlive them. Usually classifier is stored in query `Context`.
 */
struct IOSchedulingSettings
{
    ResourceLink read_resource_link;
    ResourceLink write_resource_link;
    /// Null if there are no links from a workload classifier.
    std::shared_ptr<const IOSchedulingWorkload> workload;

    bool operator==(const IOSchedulingSettings &) const = default;
    explicit operator bool() const { return read_resource_link && write_resource_link; }
};

}
