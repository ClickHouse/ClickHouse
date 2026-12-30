#pragma once

#include <Common/Scheduler/CostUnit.h>

#include <base/types.h>

namespace DB
{

// Forward declarations
class ResourceAllocation;

/// Request to increase the resource allocation of a space-shared resource.
///
/// ----1=2222222222222=3----> time
///     ^       ^       ^
///  increase  wait  approve
///
/// 1) Request is prepared and allocation is enqueued using IAllocationQueue::increaseAllocation().
/// 2) Allocation competes with others for resource; effectively just waiting in a queue.
/// 3) Whenever request is approved by the scheduler, ResourceAllocation::increaseApproved() is called.
///
/// Every ResourceAllocation may have zero or one pending IncreaseRequest.
/// NOTE: Calling queue methods from `increaseApproved` or `increaseRefused` is not allowed because they are called
/// during scheduler hierarchy traversal.
class IncreaseRequest final
{
public:
    enum class Kind
    {
        Regular, /// Regular increase request of running allocation
        Initial, /// The first increase request of a running allocation with zero size (e.g. due to `reserve_memory = 0`)
        Pending, /// The first increase request of a pending allocation (often handled differently than previous because query is not running yet)
    };

    /// Allocation associated with this request.
    ResourceAllocation & allocation;

    /// Allocation increase size.
    /// It must be greater than zero and remain constant until increaseApproved().
    ResourceCost size = 0;

    /// When allocation is inserted into a queue, allocation should be increased from zero to its initial size.
    /// During this period allocation is pending (i.e. not yet running).
    Kind kind = Kind::Regular;

    /// A limit that the request would cross refuses it instead of evicting an allocation: it sets `refused`, and the queue then
    /// withdraws the request and calls `ResourceAllocation::increaseRefused`. While a decrease is pending below, the limit waits.
    bool non_evicting = false;
    bool refused = false;

    explicit IncreaseRequest(ResourceAllocation & allocation_)
        : allocation(allocation_)
    {}

    void prepare(ResourceCost size_, Kind kind_, bool non_evicting_ = false)
    {
        size = size_;
        kind = kind_;
        non_evicting = non_evicting_;
        refused = false;
    }
};

}
