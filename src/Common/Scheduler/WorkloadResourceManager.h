#pragma once

#include <base/defines.h>
#include <base/scope_guard.h>

#include <Common/Logger.h>
#include <Common/Scheduler/EventQueue.h>
#include <Common/Scheduler/IWorkloadNode.h>
#include <Common/Scheduler/IResourceManager.h>
#include <Common/Scheduler/ResourceSchedulingContext.h>
#include <Common/Scheduler/WorkloadSettings.h>
#include <Common/Scheduler/Workload/IWorkloadEntityStorage.h>
#include <Common/setThreadName.h>

#include <Parsers/IAST_fwd.h>

#include <boost/core/noncopyable.hpp>

#include <atomic>
#include <memory>
#include <mutex>
#include <future>
#include <unordered_set>

namespace DB
{

/*
 * Implementation of `IResourceManager` that creates hierarchy of scheduler nodes according to
 * workload entities (WORKLOADs and RESOURCEs). It subscribes for updates in IWorkloadEntityStorage and
 * creates hierarchy of WorkloadNode identical to the hierarchy of WORKLOADs.
 * For every RESOURCE an independent hierarchy of scheduler nodes is created.
 *
 * Manager process updates of WORKLOADs and RESOURCEs: CREATE/DROP/ALTER.
 * When a RESOURCE is created (dropped) a corresponding scheduler nodes hierarchy is created (destroyed).
 * After DROP RESOURCE parts of hierarchy might be kept alive while at least one query uses it.
 *
 * Classifiers are used (1) to access resources and (2) to keep shared ownership of scheduling nodes.
 * This allows `ResourceRequest` and `ResourceLink` to hold raw pointers as long as
 * `ClassifierPtr` is acquired and held.
 *
 * === RESOURCE ARCHITECTURE ===
 * Let's consider how a single resource is implemented. Every workload is represented by corresponding WorkloadNode.
 * Every WorkloadNode manages its own subtree of ISchedulerNode objects (see details in WorkloadNode.h)
 * WorkloadNode for workload w/o children has a queue, which provide a ResourceLink for consumption.
 * A resource may have several root workloads (workloads created without a parent). They are not
 * attached to the scheduler directly; instead each resource has one implicit anonymous root workload
 * that is the scheduler's single child, and every parentless workload is attached as a child of it.
 * This keeps the scheduler single-child while letting the otherwise-root workloads be scheduled with
 * fairness/priorities via the normal workload policy machinery.
 * The implicit root node exists in every resource regardless of entities. Its settings come from the root
 * workload entity, the WORKLOAD with the empty name (see IWorkloadEntityStorage.h). It is handled like any other
 * workload, except that its node is the implicit root itself: creating or updating the entity sets the root node's
 * settings in place, and dropping it resets them to defaults.
 * So every resource has its dedicated thread for processing of resource request and other events (see EventQueue).
 *
 * Here is an example of SQL and corresponding hierarchy of scheduler nodes:
 *    CREATE RESOURCE my_io_resource (...)
 *    CREATE WORKLOAD all
 *    CREATE WORKLOAD production PARENT all
 *    CREATE WORKLOAD development PARENT all
 *
 *             root                - TimeSharedScheduler (with a thread and an EventQueue)
 *               |
 *           (implicit)            - anonymous root WorkloadNode with an empty name (the scheduler's single child)
 *               |
 *              all                - WorkloadNode (has no explicit parent, so a child of the implicit root)
 *               |
 *            p0_fair              - FairPolicy (part of parent WorkloadNode internal structure)
 *            /     \
 *    production     development   - WorkloadNode
 *        |               |
 *      queue           queue      - RequestQueue (part of parent WorkloadNode internal structure)
 *
 * === UPDATING WORKLOADS ===
 * Workload may be created, updated or deleted.
 * Updating a child of a workload might lead to updating other workloads:
 *  1. Workload itself: it's structure depend on settings of children workloads
 *     (e.g. fifo node of a leaf workload is remove when the first child is added;
 *      and a fair node is inserted after the first two children are added).
 *  2. Other children: for them path to root might be changed (e.g. intermediate priority node is inserted)
 *
 * === VERSION CONTROL ===
 * Versions are created on hierarchy updates and hold ownership of nodes that are used through raw pointers.
 * Classifier reference version of every resource it use. Older version reference newer version.
 * Here is a diagram explaining version control based on Version objects (for 1 resource):
 *
 *       [nodes]      [nodes]         [nodes]
 *          ^            ^               ^
 *          |            |               |
 *       version1 --> version2 -...-> versionN
 *          ^                           ^  ^
 *          |                           |  |
 *       old_classifier    new_classifier  current_version
 *
 * Previous version should hold reference to a newer version. It is required for proper handling of updates.
 * Classifiers that were created for any of old versions may use nodes of newer version due to updateNode().
 * It may move a queue to a new position in the hierarchy or create/destroy constraints, thus resource requests
 * created by old classifier may reference constraints of newer versions through `request->constraints` which
 * is filled during dequeueRequest().
 *
 * === THREADS ===
 * scheduler thread:
 *  - one thread per resource
 *  - uses event_queue (per resource) for processing w/o holding mutex for every scheduler node
 *  - handle resource requests
 *  - node activations
 *  - scheduler hierarchy updates
 * query thread:
 *  - multiple independent threads
 *  - send resource requests
 *  - acquire classifiers (attach them directly, holding WorkloadResourceManager::mutex)
 *  - release classifiers (via scheduler event queues)
 * control thread:
 *  - modify workload and resources through subscription
 *
 * === SYNCHRONIZATION ===
 * List of related sync primitives and their roles:
 * WorkloadResourceManager::mutex
 *  - protects resource manager data structures - resource and workloads
 *  - serialize control thread actions
 *  - allows reading the scheduler hierarchy outside of the scheduler thread: nodes, their links and settings, and the current
 *    version are modified only in the scheduler thread, while a control thread holds this mutex and waits for the scheduler thread
 * WorkloadResourceManager::Resource::scheduler->event_queue
 *  - serializes scheduler hierarchy events
 *  - events are created in control and query threads
 *  - all events are processed by specific scheduler thread
 *  - hierarchy-wide actions: requests dequeueing, activations propagation and nodes updates.
 *  - resource version control management
 * RequestQueue::mutex and SemaphoreContraint::mutex
 *  - serializes query and scheduler threads on specific node accesses
 *  - resource request processing: enqueueRequest(), dequeueRequest() and finishRequest()
 */
class WorkloadResourceManager : public IResourceManager
{
public:
    /// `query_slot_admission_uses_priority_`: whether the `QUERY` resource orders sibling workloads by `priority` (compatibility) or by `precedence`.
    explicit WorkloadResourceManager(std::shared_ptr<IWorkloadEntityStorage> storage_, bool query_slot_admission_uses_priority_ = true);
    ~WorkloadResourceManager() override;
    bool hasResource(const String & resource_name) const override;
    ClassifierPtr acquire(const String & workload_name, const ClassifierSettings & settings) override;
    void forEachNode(VisitorFunc visitor) override;

private:
    // Forward declarations
    struct NodeInfo;
    struct Version;
    class Resource;
    struct Workload;
    class Classifier;

    friend struct Workload;

    using VersionPtr = std::shared_ptr<Version>;
    using ResourcePtr = std::shared_ptr<Resource>;
    using WorkloadPtr = std::shared_ptr<Workload>;

    /// Helper for parsing workload AST for a specific resource
    struct NodeInfo
    {
        String name; // Workload name
        String parent; // Name of parent workload
        CostUnit unit; // Cost unit of the resource
        WorkloadSettings settings; // Settings specific for a given resource

        NodeInfo(CostUnit unit_, const ASTPtr & ast, const String & resource_name, bool admission_uses_priority);
    };

    /// Ownership control for scheduler nodes, which could be referenced by raw pointers
    struct Version
    {
        std::vector<SchedulerNodePtr> nodes;
        VersionPtr newer_version;
    };

    /// Holds a thread and hierarchy of unified scheduler nodes for specific RESOURCE
    class Resource : public std::enable_shared_from_this<Resource>, boost::noncopyable
    {
    public:
        explicit Resource(const ASTPtr & resource_entity_);
        ~Resource();

        const String & getName() const { return resource_name; }
        CostUnit getUnit() const { return unit; }

        /// A dropped resource stays alive while classifiers reference it, but is not handed out to new requests
        void markDropped() { dropped.store(true); }
        [[nodiscard]] bool isDropped() const { return dropped.load(); }

        /// Hierarchy management
        void createNode(const NodeInfo & info);
        void deleteNode(const NodeInfo & info);
        void updateNode(const NodeInfo & old_info, const NodeInfo & new_info);

        /// Updates resource entity
        void updateResource(const ASTPtr & new_resource_entity);

        /// Updates a classifier to contain a reference for specified workload. Requires `WorkloadResourceManager::mutex`.
        void attachClassifier(Classifier & classifier, const String & workload_name);

        /// Remove classifier reference. This destroys scheduler nodes in proper scheduler thread
        std::future<void> detachClassifier(VersionPtr && version);

        /// Introspection
        void forEachResourceNode(WorkloadResourceManager::VisitorFunc & visitor);

    private:
        void updateCurrentVersion();

        /// The implicit anonymous root workload, stored in node_for_workload under the empty-string key.
        WorkloadNodePtr implicitRoot()
        {
            auto it = node_for_workload.find("");
            return it == node_for_workload.end() ? nullptr : it->second;
        }

        /// Runs `task` in the scheduler thread and rethrows its exception in the caller. If the task modifies
        /// the hierarchy, a failure would leave it half-modified, so the exception terminates the server instead.
        template <class Task>
        void executeInSchedulerThread(Task && task, bool modifies_hierarchy = false)
        {
            std::promise<void> promise;
            auto future = promise.get_future();
            scheduler->event_queue.enqueue([&]
            {
                if (modifies_hierarchy)
                {
                    task();
                    promise.set_value();
                    return;
                }
                try
                {
                    task();
                    promise.set_value();
                }
                catch (...)
                {
                    promise.set_exception(std::current_exception());
                }
            });
            future.get(); // Blocks until execution is done in the scheduler thread
        }

        // Setup resource for specific node and scheduler types
        template <class Node, class Scheduler>
        void setup()
        {
            auto sched = std::make_shared<Scheduler>();
            sched->start(ThreadName::WORKLOAD_RESOURCE_MANAGER);
            scheduler = sched;

            stop = [] (const SchedulerNodePtr & root)
            {
                std::static_pointer_cast<Scheduler>(root)->stop();
            };
            make_workload_node = [this] (EventQueue & event_queue, const NodeInfo & info) -> std::pair<WorkloadNodePtr, SchedulerNodePtr>
            {
                auto result = std::make_shared<Node>(event_queue, info.settings, info.unit, resource_name);
                result->basename = info.name;
                // We return pointers to the same workload node for both independent base classes to erase type time-shared vs. space-shared
                // This is safe as pointers will share the same control block
                return
                {
                    std::static_pointer_cast<IWorkloadNode>(result),
                    std::static_pointer_cast<typename Node::Base>(result)
                };
            };

            // Create the implicit anonymous root workload as the scheduler's single child. Every
            // workload without an explicit parent becomes a child of it (see createNode()), so the
            // scheduler always has exactly one child and the otherwise-root workloads are scheduled
            // with fairness/priorities by the normal workload policy machinery.
            auto implicit = std::make_shared<Node>(scheduler->event_queue, WorkloadSettings{}, unit, resource_name);
            // Anonymous root: an empty basename, which getPath() skips, so a workload directly under
            // the implicit root renders as "/all".
            implicit->basename = {};
            // Store the implicit root under the empty-string key so a parentless workload (parent == "")
            // attaches through the same node_for_workload[parent] path as any other child.
            node_for_workload[""] = std::static_pointer_cast<IWorkloadNode>(implicit);
            auto implicit_scheduler_node = std::static_pointer_cast<typename Node::Base>(implicit);
            executeInSchedulerThread([&, this]
            {
                scheduler->attachChild(implicit_scheduler_node);
                updateCurrentVersion();
            }, /* modifies_hierarchy = */ true);
        }

        // Type-erasure for time-shared vs. space-shared resources
        std::function<void(const SchedulerNodePtr &)> stop;
        std::function<std::pair<WorkloadNodePtr, SchedulerNodePtr>(EventQueue &, const NodeInfo &)> make_workload_node;

        ASTPtr resource_entity;
        const String resource_name;
        const CostUnit unit;
        std::atomic<bool> dropped{false};
        SchedulerNodePtr scheduler;

        /// Once the resource is constructed, these fields are modified only in the scheduler thread with `WorkloadResourceManager::mutex`
        /// held by the waiting control thread. They may be read either in the scheduler thread or with that mutex held.
        /// Maps workload name to its node. The implicit anonymous root workload (the scheduler's
        /// single child, empty basename) is stored under the empty-string key: every workload without
        /// an explicit parent is its child, so multiple SQL "root" workloads form one hierarchy under
        /// it, scheduled with fairness/priorities by the normal policy machinery.
        std::unordered_map<String, WorkloadNodePtr> node_for_workload;
        VersionPtr current_version;
    };

    struct Workload : boost::noncopyable
    {
        WorkloadResourceManager * resource_manager;
        ASTPtr workload_entity;

        Workload(WorkloadResourceManager * resource_manager_, const ASTPtr & workload_entity_);
        ~Workload();

        void updateWorkload(const ASTPtr & new_entity);
        [[nodiscard]] String getParent() const;
    };

    class Classifier : public IClassifier
    {
    public:
        explicit Classifier(const ClassifierSettings & settings_);
        ~Classifier() override;

        /// Implements IClassifier interface
        /// NOTE: It is called from query threads (possibly multiple)
        bool has(const String & resource_name) override;
        ResourceLink get(const String & resource_name) override;
        WorkloadSettings getWorkloadSettings(const String & resource_name) const override;

        /// Attaches/detaches a specific resource
        /// NOTE: `attach` is called from the query thread, with `WorkloadResourceManager::mutex` held
        void attach(const ResourcePtr & resource, const VersionPtr & version, IWorkloadNode & node);
        void detach(const ResourcePtr & resource);

        /// Size the per-resource scheduling state (one slot per attached leaf) and stamp each link
        /// with a pointer to its slot. Called once by `acquire()` after all attaches complete, on
        /// the query-setup thread, before the classifier is handed out — so the hot paths only ever
        /// read an already-resolved `ResourceLink::scheduling_state`, never allocate.
        void finalizeResourceStates();

    private:
        const ClassifierSettings settings;
        /// Per-query scheduling context, stamped by get() onto every link this classifier hands out.
        const ResourceSchedulingContextPtr scheduling_context;
        WorkloadResourceManager * resource_manager{};
        mutable std::mutex mutex;
        struct Attachment
        {
            ResourcePtr resource;
            VersionPtr version;
            ResourceLink link;
            WorkloadSettings settings;
        };
        std::unordered_map<String, Attachment> attachments; // TSA_GUARDED_BY(mutex);

        /// Returns nullptr if the resource is not attached or was dropped. Requires `mutex`.
        [[nodiscard]] const Attachment * findAttachment(const String & resource_name) const;
    };

    void createOrUpdateWorkload(const String & workload_name, const ASTPtr & ast);
    void deleteWorkload(const String & workload_name);
    void createOrUpdateResource(const String & resource_name, const ASTPtr & ast);
    void deleteResource(const String & resource_name);

    // Topological sorting of workloads
    void topologicallySortedWorkloadsImpl(Workload * workload, std::unordered_set<Workload *> & visited, std::vector<Workload *> & sorted_workloads);
    std::vector<Workload *> topologicallySortedWorkloads();

    /// Hold shared ownership of the storage so it cannot be destroyed during lazy initialization,
    /// which may run concurrently with server shutdown. The storage is only accessed in the constructor.
    std::shared_ptr<IWorkloadEntityStorage> storage;
    const bool query_slot_admission_uses_priority;
    scope_guard subscription;

    mutable std::mutex mutex;
    std::unordered_map<String, WorkloadPtr> workloads; // TSA_GUARDED_BY(mutex);
    std::unordered_map<String, ResourcePtr> resources; // TSA_GUARDED_BY(mutex);

    LoggerPtr log;
};

}
