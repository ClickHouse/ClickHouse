#include <Common/Scheduler/WorkloadResourceManager.h>
#include <Common/Scheduler/MemoryConsumer.h>
#include <Common/Scheduler/ResourceSchedulingContext.h>
#include <Common/Stopwatch.h>

#include <Common/Scheduler/Nodes/SpaceShared/SpaceSharedScheduler.h>
#include <Common/Scheduler/Nodes/TimeShared/TimeSharedScheduler.h>
#include <Common/Scheduler/Nodes/WorkloadNode.h>
#include <Common/Scheduler/Debug.h>
#include <Common/CurrentMetrics.h>

#include <Common/logger_useful.h>
#include <Common/Exception.h>
#include <Common/assert_cast.h>
#include <Common/typeid_cast.h>

#include <Parsers/ASTCreateWorkloadQuery.h>
#include <Parsers/ASTCreateResourceQuery.h>

#include <memory>
#include <mutex>
#include <unordered_map>


namespace CurrentMetrics
{
    extern const Metric MemoryReservationActual;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int RESOURCE_ACCESS_DENIED;
    extern const int LOGICAL_ERROR;
}

namespace
{
    String getEntityName(const ASTPtr & ast)
    {
        if (auto * create = typeid_cast<ASTCreateWorkloadQuery *>(ast.get()))
            return create->getWorkloadName();
        if (auto * create = typeid_cast<ASTCreateResourceQuery *>(ast.get()))
            return create->getResourceName();
        return "unknown-workload-entity";
    }

    CostUnit getResourceUnit(const ASTPtr & ast)
    {
        // CPU resource must have exactly one access mode specified
        if (auto * create = typeid_cast<ASTCreateResourceQuery *>(ast.get()))
            return create->unit;
        return CostUnit::IOByte;
    }
}

WorkloadResourceManager::NodeInfo::NodeInfo(CostUnit unit_, const ASTPtr & ast, const String & resource_name, bool admission_uses_priority)
{
    auto * create = assert_cast<ASTCreateWorkloadQuery *>(ast.get());
    name = create->getWorkloadName();
    parent = create->getWorkloadParent();
    unit = unit_;
    // We ignore unknown settings here for forward-compatibility.
    // There is no way to report error at this point other than stop server.
    settings.initFromChanges(create->changes, resource_name, /*throw_on_unknown_setting=*/ false);
    // Sibling workloads of a query slot resource are ordered by `precedence`, which only affects the order of
    // admission, because query slots are never evicted. In the compatibility mode `priority` is used instead.
    if (unit == CostUnit::QuerySlot && admission_uses_priority)
        settings.precedence = settings.priority;
}

WorkloadResourceManager::Resource::Resource(const ASTPtr & resource_entity_)
    : resource_entity(resource_entity_)
    , resource_name(getEntityName(resource_entity))
    , unit(getResourceUnit(resource_entity_))
{
    switch (getSharingMode(unit))
    {
        case SharingMode::TimeShared:
        {
            setup<TimeSharedWorkloadNode, TimeSharedScheduler>();
            break;
        }
        case SharingMode::SpaceShared:
        {
            setup<SpaceSharedWorkloadNode, SpaceSharedScheduler>();
            break;
        }
    }
}

WorkloadResourceManager::Resource::~Resource()
{
    stop(scheduler);
}

void WorkloadResourceManager::Resource::createNode(const NodeInfo & info)
{
    // The node of the root workload entity is the implicit root, which always exists. It has no parent, priority or
    // precedence, so `updateNode` sets its settings in place.
    if (info.name.empty())
    {
        NodeInfo defaults = info;
        defaults.settings = {};
        updateNode(defaults, info);
        return;
    }

    if (info.name == info.parent)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Self-referencing workload '{}' is not allowed in resource '{}'",
            info.name, resource_name);

    if (node_for_workload.contains(info.name))
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Node for creating workload '{}' already exist in resource '{}'",
            info.name, resource_name);

    if (!node_for_workload.contains(info.parent))
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Parent node '{}' for creating workload '{}' does not exist in resource '{}'",
            info.parent, info.name, resource_name);

    executeInSchedulerThread([&, this]
    {
        auto node_pair = make_workload_node(scheduler->event_queue, info);
        const WorkloadNodePtr & workload_node = node_pair.first;
        // A parentless workload has parent == "", which maps to the implicit root in node_for_workload.
        node_for_workload[info.parent]->attachWorkloadChild(workload_node);
        node_for_workload[info.name] = workload_node;

        updateCurrentVersion();
    }, /* modifies_hierarchy = */ true);
}

void WorkloadResourceManager::Resource::deleteNode(const NodeInfo & info)
{
    if (info.name.empty())
    {
        NodeInfo defaults = info;
        defaults.settings = {};
        updateNode(info, defaults);
        return;
    }

    if (!node_for_workload.contains(info.name))
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Node for removing workload '{}' does not exist in resource '{}'",
            info.name, resource_name);

    if (!node_for_workload.contains(info.parent))
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Parent node '{}' for removing workload '{}' does not exist in resource '{}'",
            info.parent, info.name, resource_name);

    auto node = node_for_workload[info.name];

    if (node->hasWorkloadChildren())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Removing workload '{}' with children in resource '{}'",
        info.name, resource_name);

    executeInSchedulerThread([&, n = std::move(node)]() mutable
    {
        // A parentless workload has parent == "", which maps to the implicit root in node_for_workload.
        node_for_workload[info.parent]->detachWorkloadChild(n);

        // Fail the queue's requests while the node is fully alive: query threads may still reach the queue through
        // older versions, and the queue's error messages read the workload's name.
        n->purgeQueue();

        node_for_workload.erase(info.name);

        updateCurrentVersion();

        // Note: `n` must be explicitly destroyed here, in the scheduler thread,
        // to avoid a data race between the destructor and the scheduler thread
        // that may still process activations for this node.
        // Without this explicit reset, `n` (a captured lambda member) would be
        // destroyed when the lambda itself is destroyed — which happens in the
        // caller's thread after `executeInSchedulerThread` returns, not here.
        n.reset();
    }, /* modifies_hierarchy = */ true);
}

void WorkloadResourceManager::Resource::updateNode(const NodeInfo & old_info, const NodeInfo & new_info)
{
    SCHED_DBG("WorkloadResourceManager -- updateNode(resource={}, workload={})", resource_name, old_info.name);
    if (old_info.name != new_info.name)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Updating a name of workload '{}' to '{}' is not allowed in resource '{}'",
            old_info.name, new_info.name, resource_name);

    if (!node_for_workload.contains(old_info.name))
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Node for updating workload '{}' does not exist in resource '{}'",
            old_info.name, resource_name);

    if (!node_for_workload.contains(old_info.parent))
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Old parent node '{}' for updating workload '{}' does not exist in resource '{}'",
            old_info.parent, old_info.name, resource_name);

    if (!node_for_workload.contains(new_info.parent))
        throw Exception(ErrorCodes::LOGICAL_ERROR, "New parent node '{}' for updating workload '{}' does not exist in resource '{}'",
            new_info.parent, new_info.name, resource_name);

    executeInSchedulerThread([&, this]
    {
        SCHED_DBG("WorkloadResourceManager -- [begin] updateNode(resource={}, workload={})", resource_name, old_info.name);
        auto node = node_for_workload[old_info.name];
        bool detached = false;
        if (IWorkloadNode::updateRequiresDetach(
            old_info.parent,
            new_info.parent,
            old_info.settings,
            new_info.settings,
            getSharingMode(getUnit())))
        {
            // Detach here and reattach below so the workload is re-positioned among its siblings for
            // the new parent/priority/precedence (parent "" maps to the implicit root).
            node_for_workload[old_info.parent]->detachWorkloadChild(node);
            detached = true;
        }

        node->updateSchedulingSettings(new_info.settings);

        /// Explicit resources and workloads can survive disabling the server budget.
        if (unit == CostUnit::MemoryByte && new_info.name.empty() && !new_info.settings.hasAllocationLimit(unit))
        {
            if (auto * queue = systemMemoryQueue())
                queue->setConsumed(0);
        }

        if (detached)
            node_for_workload[new_info.parent]->attachWorkloadChild(node);
        updateCurrentVersion();
        SCHED_DBG("WorkloadResourceManager -- [end] updateNode(resource={}, workload={})", resource_name, old_info.name);
    }, /* modifies_hierarchy = */ true);
}

void WorkloadResourceManager::Resource::updateCurrentVersion()
{
    auto previous_version = current_version;

    // Create a full list of constraints and queues in the current hierarchy (walk from the implicit
    // root, which owns every workload subtree of this resource).
    current_version = std::make_shared<Version>();
    if (auto root = implicitRoot())
        root->addRawPointerNodes(current_version->nodes);

    // See details in version control section of description in WorkloadResourceManager.h
    if (previous_version)
    {
        previous_version->newer_version = current_version;
        previous_version.reset(); // Destroys previous version nodes if there are no classifiers referencing it
    }
}

WorkloadResourceManager::Workload::Workload(WorkloadResourceManager * resource_manager_, const ASTPtr & workload_entity_)
    : resource_manager(resource_manager_)
    , workload_entity(workload_entity_)
{
    try
    {
        for (auto & [resource_name, resource] : resource_manager->resources)
            resource->createNode(NodeInfo(resource->getUnit(), workload_entity, resource_name, resource_manager->query_slot_admission_uses_priority));
    }
    catch (...)
    {
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected error in WorkloadResourceManager: {}",
            getCurrentExceptionMessage(/* with_stacktrace = */ true));
    }
}

WorkloadResourceManager::Workload::~Workload()
{
    try
    {
        for (auto & [resource_name, resource] : resource_manager->resources)
            resource->deleteNode(NodeInfo(resource->getUnit(), workload_entity, resource_name, resource_manager->query_slot_admission_uses_priority));
    }
    catch (...)
    {
        tryLogCurrentException("Workload");
        chassert(false);
    }
}

void WorkloadResourceManager::Workload::updateWorkload(const ASTPtr & new_entity)
{
    try
    {
        for (auto & [resource_name, resource] : resource_manager->resources)
            resource->updateNode(NodeInfo(resource->getUnit(), workload_entity, resource_name, resource_manager->query_slot_admission_uses_priority), NodeInfo(resource->getUnit(), new_entity, resource_name, resource_manager->query_slot_admission_uses_priority));
        workload_entity = new_entity;
    }
    catch (...)
    {
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected error in WorkloadResourceManager: {}",
            getCurrentExceptionMessage(/* with_stacktrace = */ true));
    }
}

String WorkloadResourceManager::Workload::getParent() const
{
    return assert_cast<ASTCreateWorkloadQuery *>(workload_entity.get())->getWorkloadParent();
}

WorkloadResourceManager::WorkloadResourceManager(std::shared_ptr<IWorkloadEntityStorage> storage_, bool query_slot_admission_uses_priority_)
    : storage(std::move(storage_))
    , query_slot_admission_uses_priority(query_slot_admission_uses_priority_)
    , log{getLogger("WorkloadResourceManager")}
{
    subscription = storage->getAllEntitiesAndSubscribe(
        [this] (const std::vector<IWorkloadEntityStorage::Event> & events)
        {
            for (const auto & [entity_type, entity_name, entity] : events)
            {
                switch (entity_type)
                {
                    case WorkloadEntityType::Workload:
                    {
                        if (entity)
                            createOrUpdateWorkload(entity_name, entity);
                        else
                            deleteWorkload(entity_name);
                        break;
                    }
                    case WorkloadEntityType::Resource:
                    {
                        if (entity)
                            createOrUpdateResource(entity_name, entity);
                        else
                            deleteResource(entity_name);
                        break;
                    }
                    case WorkloadEntityType::MAX: break;
                }
            }
        });
}

WorkloadResourceManager::~WorkloadResourceManager()
{
    subscription.reset();
    resources.clear();
    workloads.clear();
}

void WorkloadResourceManager::createOrUpdateWorkload(const String & workload_name, const ASTPtr & ast)
{
    std::unique_lock lock{mutex};
    if (auto workload_iter = workloads.find(workload_name); workload_iter != workloads.end())
        workload_iter->second->updateWorkload(ast);
    else
        workloads.emplace(workload_name, std::make_shared<Workload>(this, ast));
}

void WorkloadResourceManager::deleteWorkload(const String & workload_name)
{
    std::unique_lock lock{mutex};
    if (auto workload_iter = workloads.find(workload_name); workload_iter != workloads.end())
    {
        // Note that we rely of the fact that workload entity storage will not drop workload that is used as a parent
        workloads.erase(workload_iter);
    }
    else // Workload to be deleted does not exist -- do nothing, throwing exceptions from a subscription is pointless
        LOG_ERROR(log, "Delete workload that doesn't exist: {}", workload_name);
}

void WorkloadResourceManager::createOrUpdateResource(const String & resource_name, const ASTPtr & ast)
{
    std::unique_lock lock{mutex};
    if (auto resource_iter = resources.find(resource_name); resource_iter != resources.end())
        resource_iter->second->updateResource(ast);
    else
    {
        // Add all workloads into the new resource
        auto resource = std::make_shared<Resource>(ast);
        for (Workload * workload : topologicallySortedWorkloads())
            resource->createNode(NodeInfo(resource->getUnit(), workload->workload_entity, resource_name, query_slot_admission_uses_priority));

        // Attach the resource
        resources.emplace(resource_name, resource);
    }
}

void WorkloadResourceManager::deleteResource(const String & resource_name)
{
    std::unique_lock lock{mutex};
    if (auto resource_iter = resources.find(resource_name); resource_iter != resources.end())
    {
        // Running queries keep their classifiers, which reference this resource. They must not get its links any longer:
        // a resource recreated under the same name may have another cost unit, and consumers expect the new one.
        resource_iter->second->markDropped();
        resources.erase(resource_iter);
    }
    else // Resource to be deleted does not exist -- do nothing, throwing exceptions from a subscription is pointless
        LOG_ERROR(log, "Delete resource that doesn't exist: {}", resource_name);
}

WorkloadResourceManager::Classifier::Classifier(const ClassifierSettings & settings_)
    : settings(settings_)
    // One context per classifier (i.e. per query), built from the query's scheduling settings; get()
    // stamps it onto every link so the query-aware schedulers always have it.
    , scheduling_context(std::make_shared<ResourceSchedulingContext>(
          clock_gettime_ns(),
          settings.weight,
          settings.weight_lowering_factor,
          settings.weight_lowering_age_seconds,
          settings.weight_lowering_cpu_seconds,
          settings.weight_lowering_io_bytes,
          settings.priority))
{
}

WorkloadResourceManager::Classifier::~Classifier()
{
    // Detach classifier from all resources in parallel (executed in every scheduler thread)
    std::vector<std::future<void>> futures;
    {
        std::unique_lock lock{mutex};
        futures.reserve(attachments.size());
        for (auto & [resource_name, attachment] : attachments)
        {
            futures.emplace_back(attachment.resource->detachClassifier(std::move(attachment.version)));
            attachment.link.reset(); // Just in case because it is not valid any longer
        }
    }

    // Wait for all tasks to finish (to avoid races in case of exceptions)
    for (auto & future : futures)
        future.wait();

    // There should not be any exceptions because it just destruct few objects, but let's rethrow just in case
    for (auto & future : futures)
        future.get();

    // This unreferences and probably destroys `Resource` objects.
    // NOTE: We cannot do it in the scheduler threads (because thread cannot join itself).
    attachments.clear();
}

std::future<void> WorkloadResourceManager::Resource::detachClassifier(VersionPtr && version)
{
    auto detach_promise = std::make_shared<std::promise<void>>(); // event queue task is std::function, which requires copy semanticss
    auto future = detach_promise->get_future();
    scheduler->event_queue.enqueue([detached_version = std::move(version), promise = std::move(detach_promise)] mutable
    {
        try
        {
            // Unreferences and probably destroys the version and scheduler nodes it owns.
            // The main reason from moving destruction into the scheduler thread is to
            // free memory in the same thread it was allocated to avoid memtrackers drift.
            detached_version.reset();
            promise->set_value();
        }
        catch (...)
        {
            promise->set_exception(std::current_exception());
        }
    });
    return future;
}

const WorkloadResourceManager::Classifier::Attachment * WorkloadResourceManager::Classifier::findAttachment(const String & resource_name) const
{
    auto iter = attachments.find(resource_name);
    if (iter == attachments.end() || iter->second.resource->isDropped())
        return nullptr;
    return &iter->second;
}

bool WorkloadResourceManager::Classifier::has(const String & resource_name)
{
    std::unique_lock lock{mutex};
    return findAttachment(resource_name) != nullptr;
}

ResourceLink WorkloadResourceManager::Classifier::get(const String & resource_name)
{
    std::unique_lock lock{mutex};
    if (const auto * attachment = findAttachment(resource_name))
    {
        ResourceLink link = attachment->link;
        link.scheduling_context = scheduling_context.get();
        return link;
    }
    // The workload existed when the query started, so a resource dropped since then is unlimited rather than an error
    if (settings.throw_on_unknown_workload && !attachments.contains(resource_name))
        throw Exception(ErrorCodes::RESOURCE_ACCESS_DENIED, "Could not access resource '{}'. Please check `throw_on_unknown_workload` setting", resource_name);
    return ResourceLink{}; // unlimited access
}

WorkloadSettings WorkloadResourceManager::Classifier::getWorkloadSettings(const String & resource_name) const
{
    std::unique_lock lock{mutex};
    if (const auto * attachment = findAttachment(resource_name))
        return attachment->settings;
    return {};
}

void WorkloadResourceManager::Classifier::attach(const ResourcePtr & resource, const VersionPtr & version, IWorkloadNode & node)
{
    std::unique_lock lock{mutex};
    chassert(!attachments.contains(resource->getName()));
    ResourceLink link = node.getLink();
    link.unit = resource->getUnit();
    attachments[resource->getName()] = Attachment{.resource = resource, .version = version, .link = link, .settings = node.getSettings()};
}

void WorkloadResourceManager::Classifier::finalizeResourceStates()
{
    std::unique_lock lock{mutex};
    scheduling_context->initResourceStates(attachments.size());
    size_t index = 0;
    for (auto & item : attachments)
    {
        item.second.link.scheduling_state = scheduling_context->resourceState(index);
        ++index;
    }
}

void WorkloadResourceManager::Resource::updateResource(const ASTPtr & new_resource_entity)
{
    chassert(getEntityName(new_resource_entity) == resource_name);
    chassert(getResourceUnit(new_resource_entity) == unit); // resource unit cannot be changed
    resource_entity = new_resource_entity;
}

std::future<void> WorkloadResourceManager::Resource::attachClassifier(Classifier & classifier, const String & workload_name)
{
    auto attach_promise = std::make_shared<std::promise<void>>(); // event queue task is std::function, which requires copy semantics
    auto future = attach_promise->get_future();
    scheduler->event_queue.enqueue([&, this, promise = std::move(attach_promise)]
    {
        try
        {
            // The implicit root lives under the empty-string key; it is internal, not a workload a
            // query can be classified into, so an empty workload name is treated as unknown.
            if (auto iter = node_for_workload.find(workload_name); !workload_name.empty() && iter != node_for_workload.end())
                classifier.attach(shared_from_this(), current_version, *iter->second);
            else
            {
                // This resource does not have specified workload. It is either unknown or managed by another resource manager.
                // We leave this resource not attached to the classifier. Access denied will be thrown later on `classifier->get(resource_name)`
            }
            promise->set_value();
        }
        catch (...)
        {
            promise->set_exception(std::current_exception());
        }
    });
    return future;
}

bool WorkloadResourceManager::hasResource(const String & resource_name) const
{
    std::unique_lock lock{mutex};
    return resources.contains(resource_name);
}

ClassifierPtr WorkloadResourceManager::acquire(const String & workload_name, const ClassifierSettings & settings)
{
    auto classifier = std::make_shared<Classifier>(settings);

    // Attach classifier to all resources in parallel (executed in every scheduler thread)
    std::vector<std::future<void>> futures;
    {
        std::unique_lock lock{mutex};
        futures.reserve(resources.size());
        for (auto & [resource_name, resource] : resources)
            futures.emplace_back(resource->attachClassifier(*classifier, workload_name));
    }

    // Wait for all tasks to finish (to avoid races in case of exceptions)
    for (auto & future : futures)
        future.wait();

    // Rethrow exceptions if any
    for (auto & future : futures)
        future.get();

    // All resources are attached now; size the per-resource scheduling state (one slot per attached
    // leaf) and stamp each link with a direct pointer to its slot. Done on the acquiring
    // (query-setup) thread, before the classifier is handed out, so the scheduler and enqueue hot
    // paths only ever read an already-resolved pointer and never allocate.
    classifier->finalizeResourceStates();

    return classifier;
}

void WorkloadResourceManager::reportMemoryUsage(Int64 total_usage)
{
    /// `MemoryWorker` must not wait for workload DDL. Its next sample supersedes this one.
    std::unique_lock lock(mutex, std::try_to_lock);
    if (!lock)
        return;
    for (const auto & [_, resource] : resources)
    {
        if (resource->getUnit() == CostUnit::MemoryByte)
        {
            resource->reportMemoryUsage(total_usage);
            return;
        }
    }
}

IAllocationQueue * WorkloadResourceManager::Resource::systemMemoryQueue()
{
    /// An explicit `system` workload may have children. Only leaves accept consumers.
    auto it = node_for_workload.find(String(SYSTEM_WORKLOAD_NAME));
    if (it == node_for_workload.end() || it->second->hasWorkloadChildren())
        return nullptr;
    return it->second->getLink().allocation_queue;
}

void WorkloadResourceManager::Resource::reportMemoryUsage(Int64 total_usage)
{
    /// Sample query trackers alongside the server total. Subtracting approved reservations would
    /// give away their unused portions to other queries. A later approval must not change this sample.
    const auto queries = CurrentMetrics::get(CurrentMetrics::MemoryReservationActual);
    const auto other = total_usage - std::min(total_usage, queries);
    const auto system_usage = MemoryConsumer::system().getUsage();
    updateMemoryConsumption(other, system_usage);
}

void WorkloadResourceManager::Resource::markDropped()
{
    /// Existing reservations can outlive the resource. Stop charging them for a server
    /// sample that will never be updated again.
    if (unit == CostUnit::MemoryByte)
        updateMemoryConsumption(0, 0);
    dropped.store(true);
}

void WorkloadResourceManager::Resource::updateMemoryConsumption(Int64 other, Int64 system_usage)
{
    scheduler->event_queue.enqueue([this, other, system_usage]
    {
        auto * limit = static_cast<SpaceSharedWorkloadNode &>(*implicitRoot()).getAllocationLimit();
        if (!limit)
            return;

        auto * queue = systemMemoryQueue();
        if (!queue)
        {
            limit->setUnattributed(other);
            return;
        }

        /// Cache weights are estimates and may exceed the server sample. Apply decreases
        /// before increases so moving bytes between workloads cannot trigger a spurious spill.
        const auto unattributed = std::max<Int64>(0, other - system_usage);
        if (unattributed < limit->getUnattributed())
            limit->setUnattributed(unattributed);
        queue->setConsumed(system_usage);
        if (unattributed > limit->getUnattributed())
            limit->setUnattributed(unattributed);
    });
}

void WorkloadResourceManager::Resource::forEachResourceNode(IResourceManager::VisitorFunc & visitor)
{
    executeInSchedulerThread([&, this]
    {
        // node_for_workload includes the implicit root under the empty-string key, so this also
        // exposes the implicit root and the inter-root scheduling nodes it holds in system.scheduler.
        for (auto & [path, node] : node_for_workload)
        {
            node->forEachSchedulerNode([&] (ISchedulerNode * scheduler_node)
            {
                visitor(resource_name, scheduler_node->getPath(), scheduler_node);
            });
        }
    });
}

void WorkloadResourceManager::forEachNode(IResourceManager::VisitorFunc visitor)
{
    // Copy resource to avoid holding mutex for a long time
    std::unordered_map<String, ResourcePtr> resources_copy;
    {
        std::unique_lock lock{mutex};
        resources_copy = resources;
    }

    /// Run tasks one by one to avoid concurrent calls to visitor
    for (auto & [resource_name, resource] : resources_copy)
        resource->forEachResourceNode(visitor);
}

void WorkloadResourceManager::topologicallySortedWorkloadsImpl(Workload * workload, std::unordered_set<Workload *> & visited, std::vector<Workload *> & sorted_workloads)
{
    if (visited.contains(workload))
        return;
    visited.insert(workload);

    // Recurse into parent (if any)
    String parent = workload->getParent();
    if (!parent.empty())
    {
        auto parent_iter = workloads.find(parent);
        if (parent_iter == workloads.end())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Parent workload '{}' of workload '{}' does not exist", parent, getEntityName(workload->workload_entity));
        topologicallySortedWorkloadsImpl(parent_iter->second.get(), visited, sorted_workloads);
    }

    sorted_workloads.push_back(workload);
}

std::vector<WorkloadResourceManager::Workload *> WorkloadResourceManager::topologicallySortedWorkloads()
{
    std::vector<Workload *> sorted_workloads;
    std::unordered_set<Workload *> visited;
    for (auto & [workload_name, workload] : workloads)
        topologicallySortedWorkloadsImpl(workload.get(), visited, sorted_workloads);
    return sorted_workloads;
}

}
