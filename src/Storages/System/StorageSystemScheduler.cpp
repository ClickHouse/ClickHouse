#include <Storages/System/StorageSystemScheduler.h>
#include <Storages/System/SystemTableSourceRegistry.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/DataTypeNullable.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnsNumber.h>
#include <Common/Scheduler/ISchedulerNode.h>
#include <Common/Scheduler/ISchedulerQueue.h>
#include <Common/Scheduler/IResourceManager.h>
#include <Common/Scheduler/Nodes/TimeShared/FairPolicy.h>
#include <Common/Scheduler/Nodes/TimeShared/PriorityPolicy.h>
#include <Common/Scheduler/Nodes/TimeShared/SemaphoreConstraint.h>
#include <Common/Scheduler/Nodes/TimeShared/ThrottlerConstraint.h>
#include <Common/Scheduler/Nodes/SpaceShared/AllocationLimit.h>
#include <Common/Scheduler/Nodes/SpaceShared/AllocationQueue.h>
#include <Common/Scheduler/Nodes/SpaceShared/AllocationRateLimit.h>
#include <Interpreters/Context.h>


namespace DB
{

ColumnsDescription StorageSystemScheduler::getColumnsDescription()
{
    return ColumnsDescription
    {
        {"resource", make_intrusive<DataTypeString>(), "Resource name"},

        // ISchedulerNode (common for all nodes)
        {"path", make_intrusive<DataTypeString>(), "Path to a scheduling node within this resource scheduling hierarchy"},
        {"type", make_intrusive<DataTypeString>(), "Type of a scheduling node."},
        {"weight", make_intrusive<DataTypeFloat64>(), "Weight of a node, used by a parent node of `fair` type."},
        {"priority", make_intrusive<DataTypeInt64>(), "Priority of a node, used by a parent node of 'priority' type (Lower value means higher priority)."},
        {"precedence", make_intrusive<DataTypeInt64>(), "Precedence of a node, used by space-shared parent nodes (memory reservations and query slots) to order admission and eviction (Lower value means higher precedence)."},

        // ITimeSharedNode
        {"is_active", make_intrusive<DataTypeNullable>(make_intrusive<DataTypeUInt8>()),
            "Whether this node is currently active - has resource requests to be dequeued and constraints satisfied."},
        {"active_children", make_intrusive<DataTypeNullable>(make_intrusive<DataTypeUInt64>()),
            "The number of children in active state."},
        {"dequeued_requests", make_intrusive<DataTypeNullable>(make_intrusive<DataTypeUInt64>()),
            "The total number of resource requests dequeued from this node."},
        {"canceled_requests", make_intrusive<DataTypeNullable>(make_intrusive<DataTypeUInt64>()),
            "The total number of resource requests canceled from this node."},
        {"rejected_requests", make_intrusive<DataTypeNullable>(make_intrusive<DataTypeUInt64>()),
            "The total number of resource requests rejected from this node."},
        {"dequeued_cost", make_intrusive<DataTypeNullable>(make_intrusive<DataTypeInt64>()),
            "The sum of costs (e.g. size in bytes) of all requests dequeued from this node."},
        {"canceled_cost", make_intrusive<DataTypeNullable>(make_intrusive<DataTypeInt64>()),
            "The sum of costs (e.g. size in bytes) of all requests canceled from this node."},
        {"rejected_cost", make_intrusive<DataTypeNullable>(make_intrusive<DataTypeInt64>()),
            "The sum of costs (e.g. size in bytes) of all requests rejected from this node."},
        {"busy_periods", make_intrusive<DataTypeNullable>(make_intrusive<DataTypeUInt64>()),
            "The total number of deactivations of this node."},
        {"throughput", make_intrusive<DataTypeNullable>(make_intrusive<DataTypeFloat64>()),
            "Current average throughput (dequeued cost per second)."},

        // FairPolicy
        {"vruntime", make_intrusive<DataTypeNullable>(make_intrusive<DataTypeFloat64>()),
            "For children of `fair` nodes only. Virtual runtime of a node used by SFQ algorithm to select the next child to process in a max-min fair manner."},
        {"system_vruntime", make_intrusive<DataTypeNullable>(make_intrusive<DataTypeFloat64>()),
            "For `fair` nodes only. Virtual runtime showing `vruntime` of the last processed resource request. "
            "Used during child activation as the new value of `vruntime`."
        },

        // RequestQueue and AllocationQueue
        {"queue_length", make_intrusive<DataTypeNullable>(make_intrusive<DataTypeUInt64>()),
            "For `request_queue` and `allocation_queue` nodes. Current number of resource requests residing in the queue."
        },
        {"queue_cost", make_intrusive<DataTypeNullable>(make_intrusive<DataTypeInt64>()),
            "For `request_queue` and `allocation_queue` nodes. Sum of costs (e.g. size in bytes) of all requests residing in the queue."
        },

        // RequestQueue
        {"budget", make_intrusive<DataTypeNullable>(make_intrusive<DataTypeInt64>()),
            "For `request_queue` nodes. The number of available 'cost units' for new resource requests. "
            "Can appear in case of discrepancy of estimated and real costs of resource requests (e.g. after read/write failure)"
        },

        // ISchedulerConstraint
        {"is_satisfied", make_intrusive<DataTypeNullable>(make_intrusive<DataTypeUInt8>()),
            "For constraint nodes only (e.g. `inflight_limit`). Equals to `1` if all the constraint of this node are satisfied."
        },

        // SemaphoreConstraint
        {"inflight_requests", make_intrusive<DataTypeNullable>(make_intrusive<DataTypeInt64>()),
            "For `inflight_limit` nodes only. The number of resource requests dequeued from this node, that are currently in consumption state."
        },
        {"inflight_cost", make_intrusive<DataTypeNullable>(make_intrusive<DataTypeInt64>()),
            "For `inflight_limit` nodes only. "
            "The sum of costs (e.g. bytes) of all resource requests dequeued from this node, that are currently in consumption state."
        },
        {"max_requests", make_intrusive<DataTypeNullable>(make_intrusive<DataTypeInt64>()),
            "For `inflight_limit` nodes only. Upper limit for inflight_requests leading to constraint violation."
        },
        {"max_cost", make_intrusive<DataTypeNullable>(make_intrusive<DataTypeInt64>()),
            "For `inflight_limit` nodes, upper limit for inflight_cost leading to constraint violation. For `allocation_limit` nodes, admission limit for `allocated` plus `consumed`."
        },

        // ThrottlerConstraint
        {"max_speed", make_intrusive<DataTypeNullable>(make_intrusive<DataTypeFloat64>()),
            "For `bandwidth_limit` and `allocation_rate_limit` nodes only. Upper limit for speed in tokens per second (queries per second for a `QUERY` resource)."
        },
        {"max_burst", make_intrusive<DataTypeNullable>(make_intrusive<DataTypeFloat64>()),
            "For `bandwidth_limit` and `allocation_rate_limit` nodes only. Upper limit for tokens available in token-bucket throttler."
        },
        {"throttling_us", make_intrusive<DataTypeNullable>(make_intrusive<DataTypeInt64>()),
            "For `bandwidth_limit` and `allocation_rate_limit` nodes only. Total number of microseconds this node was in throttling state."
        },
        {"tokens", make_intrusive<DataTypeNullable>(make_intrusive<DataTypeFloat64>()),
            "For `bandwidth_limit` and `allocation_rate_limit` nodes only. Number of tokens currently available in token-bucket throttler."
        },

        // ISpaceSharedNode
        {"allocated", make_intrusive<DataTypeNullable>(make_intrusive<DataTypeInt64>()),
            "For space-shared nodes only. The currently allocated amount of resource under this node."
        },
        {"consumed", make_intrusive<DataTypeNullable>(make_intrusive<DataTypeInt64>()),
            "For space-shared nodes only. Usage reported without admission, counted against limits in addition to `allocated`."
        },
        {"unattributed", make_intrusive<DataTypeNullable>(make_intrusive<DataTypeInt64>()),
            "For `allocation_limit` nodes only. The part of `consumed` charged directly to the server limit because no workload accounts for it."
        },
        {"reclaimable", make_intrusive<DataTypeNullable>(make_intrusive<DataTypeInt64>()),
            "For space-shared nodes only. Memory available for new spill requests under this node. "
            "For each allocation, outstanding requests are subtracted from its reported reclaimable memory and the result is clamped at zero before summing."
        },
        {"reclaiming", make_intrusive<DataTypeNullable>(make_intrusive<DataTypeInt64>()),
            "For space-shared nodes only. Memory requested for spilling but not yet settled under this node, including requests that have not started executing. "
            "Settlement retires the requested amount independently of the amount actually freed."
        },
        {"allocations", make_intrusive<DataTypeNullable>(make_intrusive<DataTypeUInt64>()),
            "For space-shared nodes only. The current number of running resource allocations under this node."
        },
        {"updates", make_intrusive<DataTypeNullable>(make_intrusive<DataTypeUInt64>()),
            "For space-shared nodes only. The total number of updates propagated through this node."
        },
        {"increases", make_intrusive<DataTypeNullable>(make_intrusive<DataTypeUInt64>()),
            "For space-shared nodes only. The total number of increase requests approved by this node."
        },
        {"decreases", make_intrusive<DataTypeNullable>(make_intrusive<DataTypeUInt64>()),
            "For space-shared nodes only. The total number of decrease requests approved by this node."
        },
        {"admits", make_intrusive<DataTypeNullable>(make_intrusive<DataTypeUInt64>()),
            "For space-shared nodes only. The total number of allocations admitted by this node."
        },
        {"removes", make_intrusive<DataTypeNullable>(make_intrusive<DataTypeUInt64>()),
            "For space-shared nodes only. The total number of allocations removed from this node."
        },
        {"killers", make_intrusive<DataTypeNullable>(make_intrusive<DataTypeUInt64>()),
            "For space-shared nodes only. The total number of evictions initiated due to increase requests by this node."
        },
        {"victims", make_intrusive<DataTypeNullable>(make_intrusive<DataTypeUInt64>()),
            "For space-shared nodes only. The total number of allocations that were evicted from this node."
        },
        {"spills", make_intrusive<DataTypeNullable>(make_intrusive<DataTypeUInt64>()),
            "For space-shared nodes only. The total number of spill requests issued by this node due to its soft memory limit being exceeded."
        },
        // AllocationLimit
        {"soft_limit", make_intrusive<DataTypeNullable>(make_intrusive<DataTypeInt64>()),
            "For `allocation_limit` nodes only. The effective soft memory limit above which reclaimable allocations are asked to spill "
            "(the smaller of `max_memory_before_spill` and `max_memory_to_spill_ratio * max_memory`). Values not below the hard limit mean spilling is disabled."
        },
        // AllocationQueue
        {"rejects", make_intrusive<DataTypeNullable>(make_intrusive<DataTypeUInt64>()),
            "For `allocation_queue` nodes only. The total number of resource allocations rejected from this node."
        },
        {"pending", make_intrusive<DataTypeNullable>(make_intrusive<DataTypeUInt64>()),
            "For `allocation_queue` nodes only. The current number of pending resource allocations in this node."
        },
    };
}


void StorageSystemScheduler::fillData(MutableColumns & res_columns, ContextPtr context, const ActionsDAG::Node *, std::vector<UInt8>) const
{
    context->getResourceManager()->forEachNode([&] (const String & resource, const String & path, ISchedulerNode * node)
    {
        size_t i = 0;
        res_columns[i]->insert(resource);
        ++i;
        res_columns[i]->insert(path);
        ++i;
        res_columns[i]->insert(node->getTypeName());
        ++i;
        res_columns[i]->insert(node->info.weight);
        ++i;
        res_columns[i]->insert(node->info.priority.value);
        ++i;
        res_columns[i]->insert(node->info.precedence.value);
        ++i;

        Field is_active;
        Field active_children;
        Field dequeued_requests;
        Field canceled_requests;
        Field rejected_requests;
        Field dequeued_cost;
        Field canceled_cost;
        Field rejected_cost;
        Field busy_periods;
        Field throughput;
        Field vruntime;
        Field system_vruntime;
        Field queue_length;
        Field queue_cost;
        Field budget;
        Field is_satisfied;
        Field inflight_requests;
        Field inflight_cost;
        Field max_requests;
        Field max_cost;
        Field max_speed;
        Field max_burst;
        Field throttling_us;
        Field tokens;
        Field allocated;
        Field consumed;
        Field unattributed;
        Field reclaimable;
        Field reclaiming;
        Field allocations;
        Field updates;
        Field increases;
        Field decreases;
        Field admits;
        Field removes;
        Field killers;
        Field victims;
        Field spills;
        Field soft_limit;
        Field rejects;
        Field pending;

        if (auto * ptr = dynamic_cast<ITimeSharedNode *>(node))
        {
            is_active = ptr->isActive();
            active_children = ptr->activeChildren();
            dequeued_requests = ptr->dequeued_requests.load();
            canceled_requests = ptr->canceled_requests.load();
            rejected_requests = ptr->rejected_requests.load();
            dequeued_cost = ptr->dequeued_cost.load();
            canceled_cost = ptr->canceled_cost.load();
            rejected_cost = ptr->rejected_cost.load();
            busy_periods = ptr->busy_periods.load();
            throughput = ptr->getThroughput();
        }
        if (auto * parent = dynamic_cast<FairPolicy *>(node->parent))
        {
            if (auto value = parent->getChildVRuntime(node))
                vruntime = *value;
        }
        if (auto * ptr = dynamic_cast<FairPolicy *>(node))
            system_vruntime = ptr->getSystemVRuntime();
        // Covers every time-shared leaf (RequestQueue) through the interface,
        // so introspection does not depend on the concrete queue type.
        if (auto * ptr = dynamic_cast<ISchedulerQueue *>(node))
            std::tie(queue_length, queue_cost) = ptr->getQueueLengthAndCost();
        if (auto * ptr = dynamic_cast<AllocationQueue *>(node))
            std::tie(queue_length, queue_cost) = ptr->getQueueLengthAndSize();
        if (auto * ptr = dynamic_cast<ISchedulerQueue *>(node))
            budget = ptr->getBudget();
        if (auto * ptr = dynamic_cast<ISchedulerConstraint *>(node))
            is_satisfied = ptr->isSatisfied();
        if (auto * ptr = dynamic_cast<SemaphoreConstraint *>(node))
        {
            std::tie(inflight_requests, inflight_cost) = ptr->getInflights();
            std::tie(max_requests, max_cost) = ptr->getLimits();
        }
        if (auto * ptr = dynamic_cast<ThrottlerConstraint *>(node))
        {
            std::tie(max_speed, max_burst) = ptr->getParams();
            throttling_us = ptr->getThrottlingDuration().count() / 1000;
            tokens = ptr->getTokens();
        }
        if (auto * ptr = dynamic_cast<AllocationRateLimit *>(node))
        {
            std::tie(max_speed, max_burst) = ptr->getParams();
            throttling_us = ptr->getThrottlingDuration().count() / 1000;
            tokens = ptr->getTokens();
        }
        if (auto * ptr = dynamic_cast<ISpaceSharedNode *>(node))
        {
            allocated = ptr->allocated;
            consumed = ptr->consumed;
            reclaimable = ptr->reclaimable;
            reclaiming = ptr->reclaiming;
            allocations = ptr->allocations;
            updates = ptr->updates;
            increases = ptr->increases;
            decreases = ptr->decreases;
            admits = ptr->admits;
            removes = ptr->removes;
            killers = ptr->killers;
            victims = ptr->victims;
            spills = ptr->spills;
        }
        if (auto * ptr = dynamic_cast<AllocationLimit *>(node))
        {
            max_cost = ptr->getLimit();
            soft_limit = ptr->getSoftLimit();
            unattributed = ptr->getUnattributed();
        }
        if (auto * ptr = dynamic_cast<AllocationQueue *>(node))
        {
            rejects = ptr->getRejects();
            pending = ptr->getPending();
        }

        res_columns[i]->insert(is_active);
        ++i;
        res_columns[i]->insert(active_children);
        ++i;
        res_columns[i]->insert(dequeued_requests);
        ++i;
        res_columns[i]->insert(canceled_requests);
        ++i;
        res_columns[i]->insert(rejected_requests);
        ++i;
        res_columns[i]->insert(dequeued_cost);
        ++i;
        res_columns[i]->insert(canceled_cost);
        ++i;
        res_columns[i]->insert(rejected_cost);
        ++i;
        res_columns[i]->insert(busy_periods);
        ++i;
        res_columns[i]->insert(throughput);
        ++i;
        res_columns[i]->insert(vruntime);
        ++i;
        res_columns[i]->insert(system_vruntime);
        ++i;
        res_columns[i]->insert(queue_length);
        ++i;
        res_columns[i]->insert(queue_cost);
        ++i;
        res_columns[i]->insert(budget);
        ++i;
        res_columns[i]->insert(is_satisfied);
        ++i;
        res_columns[i]->insert(inflight_requests);
        ++i;
        res_columns[i]->insert(inflight_cost);
        ++i;
        res_columns[i]->insert(max_requests);
        ++i;
        res_columns[i]->insert(max_cost);
        ++i;
        res_columns[i]->insert(max_speed);
        ++i;
        res_columns[i]->insert(max_burst);
        ++i;
        res_columns[i]->insert(throttling_us);
        ++i;
        res_columns[i]->insert(tokens);
        ++i;
        res_columns[i]->insert(allocated);
        ++i;
        res_columns[i]->insert(consumed);
        ++i;
        res_columns[i]->insert(unattributed);
        ++i;
        res_columns[i]->insert(reclaimable);
        ++i;
        res_columns[i]->insert(reclaiming);
        ++i;
        res_columns[i]->insert(allocations);
        ++i;
        res_columns[i]->insert(updates);
        ++i;
        res_columns[i]->insert(increases);
        ++i;
        res_columns[i]->insert(decreases);
        ++i;
        res_columns[i]->insert(admits);
        ++i;
        res_columns[i]->insert(removes);
        ++i;
        res_columns[i]->insert(killers);
        ++i;
        res_columns[i]->insert(victims);
        ++i;
        res_columns[i]->insert(spills);
        ++i;
        res_columns[i]->insert(soft_limit);
        ++i;
        res_columns[i]->insert(rejects);
        ++i;
        res_columns[i]->insert(pending);
        ++i;
    });
}

}

/// Register the source file of this system table for `system.documentation`.
namespace DB { REGISTER_SYSTEM_TABLE_SOURCE(StorageSystemScheduler) }
