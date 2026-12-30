#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <future>
#include <limits>
#include <memory>
#include <mutex>
#include <optional>
#include <thread>
#include <utility>
#include <gtest/gtest.h>

#include <Core/Defines.h>
#include <Core/Settings.h>

#include <Common/CacheLine.h>
#include <Common/EventRateMeter.h>
#include <Common/CurrentThread.h>
#include <Common/FailPoint.h>
#include <Common/Stopwatch.h>
#include <Common/setThreadName.h>
#include <Common/ThreadPool.h>
#include <Common/ThreadStatus.h>
#include <Common/WakeupFd.h>
#include <Common/Scheduler/CPULeaseAllocation.h>
#include <Common/Scheduler/ISpaceSharedNode.h>
#include <Common/Scheduler/MemoryReservation.h>
#include <Common/Scheduler/Nodes/SpaceShared/AllocationLimit.h>
#include <Common/Scheduler/Nodes/SpaceShared/AllocationQueue.h>
#include <Common/Scheduler/ResourceAllocation.h>
#include <Common/Scheduler/Nodes/tests/ResourceTest.h>
#include <Common/Scheduler/Workload/WorkloadEntityImplicitStorage.h>
#include <Common/Scheduler/Workload/WorkloadEntityStorageBase.h>
#include <Common/Scheduler/WorkloadResourceManager.h>
#include <Common/Scheduler/WorkloadSettings.h>
#include <Common/Scheduler/Nodes/WorkloadNode.h>
#include <base/getMemoryAmount.h>
#include <Common/getNumberOfCPUCoresToUse.h>
#include <Common/ProfileEvents.h>
#include <Common/CurrentMetrics.h>
#include <Common/ErrorCodes.h>

#include <base/scope_guard.h>

#include <Interpreters/Context.h>
#include <Interpreters/ProcessList.h>
#include <Interpreters/QuerySlot.h>
#include <Processors/Executors/Runtime/V1/PipelineExecutor.h>
#include <Processors/IProcessor.h>
#include <Processors/SpillableAdapter.h>
#include <QueryPipeline/ReadProgressCallback.h>

#include <Parsers/parseQuery.h>
#include <Parsers/ASTCreateWorkloadQuery.h>
#include <Parsers/ASTCreateResourceQuery.h>
#include <Parsers/ASTDropWorkloadQuery.h>
#include <Parsers/ASTDropResourceQuery.h>
#include <Parsers/ParserCreateWorkloadQuery.h>
#include <Parsers/ParserCreateResourceQuery.h>
#include <Parsers/ParserDropWorkloadQuery.h>
#include <Parsers/ParserDropResourceQuery.h>

#ifdef SCHEDULER_DEBUG
#include <iostream>
#include <base/getThreadId.h>
#define DBG_PRINT(...) std::cout << fmt::format("\033[01;3{}m[{}] {:#x} {} {}\033[00m {}:{}\n", 1 + getThreadId() % 8, getThreadId(), reinterpret_cast<uintptr_t>(this), fmt::format(__VA_ARGS__), __PRETTY_FUNCTION__, __FILE__, __LINE__)
#else
#include <base/defines.h>
#define DBG_PRINT(...) UNUSED(__VA_ARGS__)
#endif

namespace DB::ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int LOGICAL_ERROR;
    extern const int SERVER_OVERLOADED;
    extern const int RESOURCE_LIMIT_EXCEEDED;
    extern const int INVALID_SCHEDULER_NODE;
    extern const int MEMORY_RESERVATION_ACQUISITION_TIMEOUT;
    extern const int QUERY_SLOT_ACQUISITION_TIMEOUT;
    extern const int SYNTAX_ERROR;
}

using namespace DB;
namespace ProfileEvents
{
    extern const Event ConcurrencyControlUpscales;
    extern const Event ConcurrencyControlDownscales;
    extern const Event ConcurrencyControlWaitMicroseconds;
}

namespace CurrentMetrics
{
    extern const Metric QueryPipelineExecutorThreads;
    extern const Metric QueryPipelineExecutorThreadsActive;
    extern const Metric QueryPipelineExecutorThreadsScheduled;
    extern const Metric ConcurrencyControlAcquired;
    extern const Metric ConcurrencyControlPreempted;
}


static constexpr auto WORKLOAD = WorkloadEntityType::Workload;
static constexpr auto RESOURCE = WorkloadEntityType::Resource;

/// Executes CREATE/DROP WORKLOAD/RESOURCE through `storage`, the way the interpreters do
static void executeWorkloadEntityQuery(IWorkloadEntityStorage & storage, const String & query)
{
    ParserCreateWorkloadQuery create_workload_p;
    ParserDropWorkloadQuery drop_workload_p;
    ParserCreateResourceQuery create_resource_p;
    ParserDropResourceQuery drop_resource_p;

    auto parse = [&] (IParser & parser)
    {
        String error;
        const char * end = query.data();
        return tryParseQuery(parser, end, query.data() + query.size(), error, false, "", false, 0,
            DBMS_DEFAULT_MAX_PARSER_DEPTH, DBMS_DEFAULT_MAX_PARSER_BACKTRACKS, true);
    };

    if (ASTPtr create_workload = parse(create_workload_p))
    {
        auto & parsed = create_workload->as<ASTCreateWorkloadQuery &>();
        storage.storeEntity(nullptr, WORKLOAD, parsed.getWorkloadName(), create_workload, !parsed.if_not_exists && !parsed.or_replace, parsed.or_replace, {});
    }
    else if (ASTPtr create_resource = parse(create_resource_p))
    {
        auto & parsed = create_resource->as<ASTCreateResourceQuery &>();
        storage.storeEntity(nullptr, RESOURCE, parsed.getResourceName(), create_resource, !parsed.if_not_exists && !parsed.or_replace, parsed.or_replace, {});
    }
    else if (ASTPtr drop_workload = parse(drop_workload_p))
    {
        auto & parsed = drop_workload->as<ASTDropWorkloadQuery &>();
        storage.removeEntity(nullptr, WORKLOAD, parsed.workload_name, !parsed.if_exists);
    }
    else if (ASTPtr drop_resource = parse(drop_resource_p))
    {
        auto & parsed = drop_resource->as<ASTDropResourceQuery &>();
        storage.removeEntity(nullptr, RESOURCE, parsed.resource_name, !parsed.if_exists);
    }
    else
        throw Exception(ErrorCodes::SYNTAX_ERROR, "Invalid query in WorkloadEntityTestStorage: {}", query);
}

class WorkloadEntityTestStorage : public WorkloadEntityStorageBase
{
public:
    explicit WorkloadEntityTestStorage(std::string_view name_ = "test", std::unique_ptr<IWorkloadEntityStorage> next_storage_ = {})
        : WorkloadEntityStorageBase(Context::getGlobalContextInstance(), std::move(next_storage_))
        , name(name_)
    {}

    std::string_view getName() const override { return name; }

    void loadEntities(const Poco::Util::AbstractConfiguration & config) override
    {
        WorkloadEntityStorageBase::loadEntities(config);
    }

    // Drive the load path of configuration, Keeper and disk (setOwnEntities) directly from SQL text
    void loadFromString(const String & data)
    {
        setOwnEntities(parseEntitiesFromString(data, getLogger("WorkloadEntityTestStorage")));
    }

    // Replaces own entities without validation, e.g. with a root workload, which cannot be written in SQL
    void injectOwnEntities(WorkloadEntities entities)
    {
        auto lock = getLock();
        replaceOwnEntities(lock, std::move(entities));
    }

    void executeQuery(const String & query)
    {
        executeWorkloadEntityQuery(*this, query);
    }

private:
    WorkloadEntityStorageBase::OperationResult storeEntityImpl(
        const ContextPtr & current_context,
        WorkloadEntityType entity_type,
        const String & entity_name,
        ASTPtr create_entity_query,
        bool throw_if_exists,
        bool replace_if_exists,
        const Settings & settings) override
    {
        UNUSED(current_context, entity_type, entity_name, create_entity_query, throw_if_exists, replace_if_exists, settings);
        return OperationResult::Ok;
    }

    WorkloadEntityStorageBase::OperationResult removeEntityImpl(
        const ContextPtr & current_context,
        WorkloadEntityType entity_type,
        const String & entity_name,
        bool throw_if_not_exists) override
    {
        UNUSED(current_context, entity_type, entity_name, throw_if_not_exists);
        return OperationResult::Ok;
    }

    const String name;
};

namespace
{

/// The storage chain of the server: implicit (outermost) -> SQL -> configuration (innermost).
/// The manager is subscribed to the outermost layer, and queries go through it like in interpreters.
struct ResourceTest : ResourceTestManager<WorkloadResourceManager>
{
    WorkloadEntityTestStorage * config_storage = nullptr;
    WorkloadEntityTestStorage * sql_storage = nullptr;
    std::shared_ptr<WorkloadEntityImplicitStorage> storage_ptr;
    WorkloadEntityImplicitStorage & storage;

    explicit ResourceTest(size_t thread_count = 1, bool query_slot_admission_uses_priority = true)
        : ResourceTestManager(thread_count, DoNotInitManager)
        , storage_ptr(makeStorageChain(config_storage, sql_storage))
        , storage(*storage_ptr)
    {
        manager = std::make_shared<WorkloadResourceManager>(storage_ptr, query_slot_admission_uses_priority);
    }

    static std::shared_ptr<WorkloadEntityImplicitStorage> makeStorageChain(WorkloadEntityTestStorage *& config, WorkloadEntityTestStorage *& sql)
    {
        auto config_layer = std::make_unique<WorkloadEntityTestStorage>("configuration", nullptr);
        config = config_layer.get();
        auto sql_layer = std::make_unique<WorkloadEntityTestStorage>("sql", std::move(config_layer));
        sql = sql_layer.get();
        return std::make_shared<WorkloadEntityImplicitStorage>(Context::getGlobalContextInstance(), std::move(sql_layer));
    }

    void query(const String & query_str)
    {
        executeWorkloadEntityQuery(storage, query_str);
    }

    /// Replaces entities of the configuration layer
    void loadConfig(const String & sql) const
    {
        config_storage->loadFromString(sql);
    }

    void setImplicitEntities(const ImplicitWorkloadEntitiesConfig & config)
    {
        storage.updateImplicitEntities(config);
    }

    template <class Func>
    ThreadFromGlobalPool * async(Func func)
    {
        std::scoped_lock lock{threads_mutex};
        threads.emplace_back([func2 = std::move(func)] mutable
        {
            func2();
        });
        return &threads.back();
    }

    template <class Func>
    ThreadFromGlobalPool * async(const String & workload, Func func)
    {
        std::scoped_lock lock{threads_mutex};
        threads.emplace_back([=, this, func2 = std::move(func)] mutable
        {
            ClassifierPtr classifier = manager->acquire(workload);
            func2(classifier);
        });
        return &threads.back();
    }

    template <class Func>
    ThreadFromGlobalPool * async(const String & workload, const String & resource, Func func)
    {
        std::scoped_lock lock{threads_mutex};
        threads.emplace_back([=, this, func2 = std::move(func)] mutable
        {
            ClassifierPtr classifier = manager->acquire(workload);
            ResourceLink link = classifier->get(resource);
            func2(link);
        });
        return &threads.back();
    }

    template <class Func>
    ThreadFromGlobalPool * async(const String & workload, const String & resource1, const String & resource2, Func func)
    {
        std::scoped_lock lock{threads_mutex};
        threads.emplace_back([=, this, func2 = std::move(func)] mutable
        {
            ClassifierPtr classifier = manager->acquire(workload);
            ResourceLink link1 = resource1.empty() ? ResourceLink{} : classifier->get(resource1);
            ResourceLink link2 = resource2.empty() ? ResourceLink{} : classifier->get(resource2);
            func2(link1, link2);
        });
        return &threads.back();
    }

    template <class Func>
    void async(ThreadPool & pool, Func func)
    {
        pool.scheduleOrThrowOnError([func2 = std::move(func)] mutable
        {
            func2();
        });
    }

    template <class Func>
    void async(ThreadPool & pool, const String & workload, Func func)
    {
        pool.scheduleOrThrowOnError([=, this, func2 = std::move(func)] mutable
        {
            ClassifierPtr classifier = manager->acquire(workload);
            func2(classifier);
        });
    }

    template <class Func>
    void async(ThreadPool & pool, const String & workload, const String & resource, Func func)
    {
        pool.scheduleOrThrowOnError([=, this, func2 = std::move(func)] mutable
        {
            ClassifierPtr classifier = manager->acquire(workload);
            ResourceLink link = classifier->get(resource);
            func2(link);
        });
    }

    template <class Func>
    void async(ThreadPool & pool, const String & workload, const String & resource1, const String & resource2, Func func)
    {
        pool.scheduleOrThrowOnError([=, this, func2 = std::move(func)] mutable
        {
            ClassifierPtr classifier = manager->acquire(workload);
            ResourceLink link1 = resource1.empty() ? ResourceLink{} : classifier->get(resource1);
            ResourceLink link2 = resource2.empty() ? ResourceLink{} : classifier->get(resource2);
            func2(link1, link2);
        });
    }

    template <class Func>
    void executeFromScheduler(const String & resource, Func func)
    {
        bool done = false;
        manager->forEachNode([&, func2 = std::move(func)] (const String & r, const String &, ISchedulerNode *) mutable
        {
            if (!done && r == resource)
            {
                func2();
                done = true;
            }
        });
    }
};

}

using TestGuard = ResourceTest::Guard;

TEST(SchedulerWorkloadResourceManager, Smoke)
{
    ResourceTest t;

    t.query("CREATE RESOURCE res1 (WRITE DISK disk, READ DISK disk)");
    t.query("CREATE WORKLOAD all SETTINGS max_io_requests = 10");
    t.query("CREATE WORKLOAD A in all");
    t.query("CREATE WORKLOAD B in all SETTINGS weight = 3");

    ClassifierPtr c_a = t.manager->acquire("A");
    ClassifierPtr c_b = t.manager->acquire("B");

    for (int i = 0; i < 10; i++)
    {
        ResourceGuard g_a(ResourceGuard::Metrics::getIOWrite(), c_a->get("res1"), 1, ResourceGuard::Lock::Defer);
        g_a.lock();
        g_a.consume(1);
        g_a.unlock();

        ResourceGuard g_b(ResourceGuard::Metrics::getIOWrite(), c_b->get("res1"));
        g_b.unlock();

        ResourceGuard g_c(ResourceGuard::Metrics::getIORead(), c_b->get("res1"));
        g_b.consume(2);
    }
}

// Requests from several threads of one query pass through every `scheduler` algorithm of a leaf, switched
// by `CREATE OR REPLACE WORKLOAD`. The real cost differs from the estimate, so `finish` corrects the query state.
TEST(SchedulerWorkloadResourceManager, SchedulerAlgorithms)
{
    constexpr size_t threads = 4;
    constexpr size_t requests_per_thread = 1000;

    ResourceTest t;
    t.query("CREATE RESOURCE res1 (WRITE DISK disk, READ DISK disk)");
    t.query("CREATE WORKLOAD all");

    for (const char * scheduler : {"fair", "las", "priority", "fifo"})
    {
        t.query(fmt::format("CREATE OR REPLACE WORKLOAD all SETTINGS scheduler = '{}'", scheduler));
        ClassifierPtr classifier = t.manager->acquire("all");
        ResourceLink link = classifier->get("res1");
        EXPECT_EQ(dynamic_cast<RequestQueue &>(*link.queue).getScheduler(), parseSchedulerAlgorithm(scheduler));
        std::atomic<size_t> finished{0};
        /// Joins the workers before the state they use is destroyed, also if scheduling one of them throws.
        SCOPE_EXIT({ t.wait(); });
        for (size_t thread = 0; thread < threads; ++thread)
        {
            t.async([&]
            {
                for (size_t i = 0; i < requests_per_thread; ++i)
                {
                    ResourceGuard guard(ResourceGuard::Metrics::getIOWrite(), link, 1 + i % 3);
                    guard.unlock(2);
                    ++finished;
                }
            });
        }
        t.wait();
        EXPECT_EQ(finished, threads * requests_per_thread);
    }
}

// Multiple root workloads (workloads created without a parent): each becomes a child of the
// resource's implicit anonymous root workload, so several SQL roots coexist and are scheduled
// among each other.
TEST(SchedulerWorkloadResourceManager, MultipleRoots)
{
    ResourceTest t;

    t.query("CREATE RESOURCE res1 (WRITE DISK disk, READ DISK disk)");
    t.query("CREATE WORKLOAD root_a SETTINGS max_io_requests = 10");
    t.query("CREATE WORKLOAD a_child IN root_a SETTINGS weight = 3");
    t.query("CREATE WORKLOAD root_b SETTINGS max_io_requests = 10");
    t.query("CREATE WORKLOAD b_child IN root_b");

    ClassifierPtr c_a = t.manager->acquire("a_child");
    ClassifierPtr c_b = t.manager->acquire("b_child");

    // Both independent trees consume the shared resource.
    for (int i = 0; i < 10; i++)
    {
        ResourceGuard g_a(ResourceGuard::Metrics::getIOWrite(), c_a->get("res1"), 1, ResourceGuard::Lock::Defer);
        g_a.lock();
        g_a.consume(1);
        g_a.unlock();

        ResourceGuard g_b(ResourceGuard::Metrics::getIOWrite(), c_b->get("res1"), 1, ResourceGuard::Lock::Defer);
        g_b.lock();
        g_b.consume(1);
        g_b.unlock();
    }

    // Dropping one whole tree leaves the other working.
    t.query("DROP WORKLOAD a_child");
    t.query("DROP WORKLOAD root_a");

    ClassifierPtr c_b2 = t.manager->acquire("b_child");
    ResourceGuard g(ResourceGuard::Metrics::getIOWrite(), c_b2->get("res1"), 1, ResourceGuard::Lock::Defer);
    g.lock();
    g.consume(1);
    g.unlock();
}

// Changing the priority of a parentless workload via CREATE OR REPLACE re-positions it among the
// implicit root's children: two equal-priority parentless workloads share one fair branch, and
// giving one a distinct priority introduces a "prio" policy node under the implicit root.
TEST(SchedulerWorkloadResourceManager, UpdateParentlessWorkloadPriorityReattaches)
{
    ResourceTest t;

    t.query("CREATE RESOURCE res (WRITE DISK d, READ DISK d)");
    t.query("CREATE WORKLOAD a");
    t.query("CREATE WORKLOAD b");

    auto has_priority_node = [&]
    {
        bool seen = false;
        t.manager->forEachNode([&](const String &, const String & path, ISchedulerNode *)
        {
            if (path.contains("/prio/"))
                seen = true;
        });
        return seen;
    };

    // Equal priority: both parentless workloads sit under one fair branch, no priority node.
    EXPECT_FALSE(has_priority_node());

    // Distinct priority must re-position b under a newly created priority node.
    t.query("CREATE OR REPLACE WORKLOAD b SETTINGS priority = 1");
    EXPECT_TRUE(has_priority_node())
        << "priority change on a parentless workload was not re-positioned under the implicit root";
}

// A workload may have the same name as an internal node of its parent: the fair node that joins
// siblings with equal priority is named `p<priority>_fair`. Both orders of creation must work.
TEST(SchedulerWorkloadResourceManager, WorkloadNamedLikeInternalNode)
{
    ResourceTest t;

    t.query("CREATE RESOURCE res (WRITE DISK d, READ DISK d)");

    // The internal fair node is created after the workload with the same name
    t.query("CREATE WORKLOAD x");
    t.query("CREATE WORKLOAD p1_fair IN x");
    t.query("CREATE WORKLOAD a IN x SETTINGS priority = 1");
    t.query("CREATE WORKLOAD b IN x SETTINGS priority = 1");

    // The internal fair node is created before the workload with the same name
    t.query("CREATE WORKLOAD y");
    t.query("CREATE WORKLOAD c IN y SETTINGS priority = 2");
    t.query("CREATE WORKLOAD d IN y SETTINGS priority = 2");
    t.query("CREATE WORKLOAD p2_fair IN y");

    for (const String & workload : {"p1_fair", "a", "b", "c", "d", "p2_fair"})
    {
        ClassifierPtr classifier = t.manager->acquire(workload);
        ResourceGuard guard(ResourceGuard::Metrics::getIOWrite(), classifier->get("res"), 1, ResourceGuard::Lock::Defer);
        guard.lock();
        guard.consume(1);
        guard.unlock();
    }

    t.query("DROP WORKLOAD a");
    t.query("DROP WORKLOAD p2_fair");
    for (const String & workload : {"p1_fair", "b", "c", "d"})
    {
        ClassifierPtr classifier = t.manager->acquire(workload);
        ResourceGuard guard(ResourceGuard::Metrics::getIOWrite(), classifier->get("res"), 1, ResourceGuard::Lock::Defer);
        guard.lock();
        guard.consume(1);
        guard.unlock();
    }
}

// The implicit anonymous root workload is exposed by forEachNode so system.scheduler is complete:
// it has an empty basename and renders at the root path "/".
TEST(SchedulerWorkloadResourceManager, ImplicitRootExposedInIntrospection)
{
    ResourceTest t;

    t.query("CREATE RESOURCE res (WRITE DISK d, READ DISK d)");
    t.query("CREATE WORKLOAD a");
    t.query("CREATE WORKLOAD b");

    bool seen_root = false;
    String root_type;
    t.manager->forEachNode([&](const String &, const String & path, ISchedulerNode * node)
    {
        if (path == "/")
        {
            seen_root = true;
            root_type = String(node->getTypeName());
        }
    });
    EXPECT_TRUE(seen_root)
        << "implicit root workload was not exposed in system.scheduler introspection";
    EXPECT_EQ(root_type, "workload")
        << "the node exposed at \"/\" should be the implicit root workload";
}

TEST(SchedulerWorkloadResourceManager, Fairness)
{
    // Total cost for A and B cannot differ for more than 1 (every request has cost equal to 1).
    // Requests from A use `value = 1` and from B `value = -1` is used.
    std::atomic<Int64> unfairness = 0;
    auto fairness_diff = [&] (Int64 value)
    {
        Int64 cur_unfairness = unfairness.fetch_add(value, std::memory_order_relaxed) + value;
        EXPECT_NEAR(static_cast<double>(cur_unfairness), 0, 1);
    };

    constexpr size_t threads_per_queue = 2;
    int requests_per_thread = 100;
    ResourceTest t(2 * threads_per_queue + 1);

    t.query("CREATE RESOURCE res1 (WRITE DISK disk, READ DISK disk)");
    t.query("CREATE WORKLOAD all SETTINGS max_io_requests = 1");
    t.query("CREATE WORKLOAD A IN all");
    t.query("CREATE WORKLOAD B IN all");
    t.query("CREATE WORKLOAD leader IN all");

    for (int thread = 0; thread < threads_per_queue; thread++)
    {
        t.async([&]
        {
            ClassifierPtr c = t.manager->acquire("A");
            ResourceLink link = c->get("res1");
            t.startBusyPeriod(link, 1, requests_per_thread);
            for (int request = 0; request < requests_per_thread; request++)
            {
                TestGuard g(t, link, 1);
                fairness_diff(1);
            }
        });
    }

    for (int thread = 0; thread < threads_per_queue; thread++)
    {
        t.async([&]
        {
            ClassifierPtr c = t.manager->acquire("B");
            ResourceLink link = c->get("res1");
            t.startBusyPeriod(link, 1, requests_per_thread);
            for (int request = 0; request < requests_per_thread; request++)
            {
                TestGuard g(t, link, 1);
                fairness_diff(-1);
            }
        });
    }

    ClassifierPtr c = t.manager->acquire("leader");
    ResourceLink link = c->get("res1");
    t.blockResource(link);

    t.wait(); // Wait for threads to finish before destructing locals
}

// Regression: `ConstraintsBranch::updateSchedulingSettings` must keep the
// constraint chain (`throttler -> semaphore -> branch_root`) intact when topology
// changes. Adding a semaphore to a workload that already has a throttler must
// leave the semaphore reattached under the throttler. Without the fix the
// throttler's child becomes null and the new `semaphore -> queue` subtree is
// orphaned (parent == nullptr), so requests submitted to that workload can never
// be admitted.
TEST(SchedulerWorkloadResourceManager, UpdateAddSemaphoreToWorkloadWithThrottler)
{
    ResourceTest t;

    t.query("CREATE RESOURCE io (WRITE DISK d, READ DISK d)");
    // Throttler only — semaphore not present yet.
    t.query("CREATE WORKLOAD all SETTINGS max_bytes_per_second = 1000000");
    // Add semaphore while the throttler is still there.
    t.query("CREATE OR REPLACE WORKLOAD all SETTINGS max_bytes_per_second = 1000000, max_io_requests = 5");

    ISchedulerNode * semaphore = nullptr;
    t.manager->forEachNode([&](const String &, const String &, ISchedulerNode * node)
    {
        if (node->basename == "semaphore")
            semaphore = node;
    });
    ASSERT_NE(semaphore, nullptr);
    EXPECT_NE(semaphore->parent, nullptr)
        << "semaphore subtree is orphaned (semaphore->parent == nullptr) after adding a semaphore while a throttler is present";
}

TEST(SchedulerWorkloadResourceManager, DropNotEmptyQueue)
{
    ResourceTest t;

    t.query("CREATE RESOURCE res1 (WRITE DISK disk, READ DISK disk)");
    t.query("CREATE WORKLOAD all SETTINGS max_io_requests = 1");
    t.query("CREATE WORKLOAD intermediate IN all");

    std::barrier<std::__empty_completion> sync_before_enqueue(2);
    std::barrier<std::__empty_completion> sync_before_drop(3);
    std::barrier<std::__empty_completion> sync_after_drop(2);
    t.async("intermediate", "res1", [&] (ResourceLink link)
    {
        TestGuard g(t, link, 1);
        sync_before_enqueue.arrive_and_wait();
        sync_before_drop.arrive_and_wait(); // 1st resource request is consuming
        sync_after_drop.arrive_and_wait(); // 1st resource request is still consuming
    });

    sync_before_enqueue.arrive_and_wait(); // to maintain correct order of resource requests

    t.async("intermediate", "res1", [&] (ResourceLink link)
    {
        TestGuard g(t, link, 1, EnqueueOnly);
        sync_before_drop.arrive_and_wait(); // 2nd resource request is enqueued
        g.waitFailed("is about to be destructed");
    });

    sync_before_drop.arrive_and_wait(); // main thread triggers RequestQueue destruction by adding a unified child
    t.query("CREATE WORKLOAD leaf IN intermediate");
    sync_after_drop.arrive_and_wait();

    t.wait(); // Wait for threads to finish before destructing locals
}

// Regression: when `ResourceGuard`'s Default-lock constructor's `wait()` throws (the scheduler
// failed the request), the thread-local `Request` must be reset back to `Finished`. Otherwise
// the next `ResourceGuard` on the same thread chasserts in `enqueue` because the request is
// still in `Dequeued` state with `exception` set.
TEST(SchedulerWorkloadResourceManager, DropWorkloadFailsPendingRequests)
{
    ResourceTest t;

    t.query("CREATE RESOURCE res1 (WRITE DISK disk, READ DISK disk)");
    t.query("CREATE WORKLOAD all SETTINGS max_io_requests = 1");
    t.query("CREATE WORKLOAD intermediate IN all");

    std::barrier<std::__empty_completion> sync_before_enqueue(2);
    std::barrier<std::__empty_completion> sync_before_drop(3);
    std::barrier<std::__empty_completion> sync_after_drop(2);
    t.async("intermediate", "res1", [&] (ResourceLink link)
    {
        TestGuard g(t, link, 1);
        sync_before_enqueue.arrive_and_wait();
        sync_before_drop.arrive_and_wait(); // 1st resource request is consuming
        sync_after_drop.arrive_and_wait(); // 1st resource request is still consuming
    });

    sync_before_enqueue.arrive_and_wait(); // to maintain correct order of resource requests

    t.async("intermediate", "res1", [&] (ResourceLink link)
    {
        {
            TestGuard g(t, link, 1, EnqueueOnly);
            sync_before_drop.arrive_and_wait(); // 2nd resource request is enqueued
            g.waitFailed("is about to be destructed");
        }
        // The dropped workload's queue is kept alive by this classifier, but it must not accept new requests.
        EXPECT_THROW(ResourceGuard(ResourceGuard::Metrics::getIOWrite(), link, 1), DB::Exception);
    });

    sync_before_drop.arrive_and_wait();
    t.query("DROP WORKLOAD intermediate");
    sync_after_drop.arrive_and_wait();

    t.wait(); // Wait for threads to finish before destructing locals
}

TEST(SchedulerWorkloadResourceManager, ResourceGuardDefaultLockResetsOnFailure)
{
    ResourceTest t;
    t.query("CREATE RESOURCE res1 (WRITE DISK disk, READ DISK disk)");
    t.query("CREATE WORKLOAD all SETTINGS max_io_requests = 1");
    t.query("CREATE WORKLOAD intermediate IN all");

    std::barrier<std::__empty_completion> sync_before_enqueue(2);
    std::barrier<std::__empty_completion> sync_before_drop(3);
    std::barrier<std::__empty_completion> sync_after_drop(2);

    // Holder keeps the only slot busy so the second request blocks in `wait()`.
    t.async("intermediate", "res1", [&] (ResourceLink link)
    {
        TestGuard g(t, link, 1);
        sync_before_enqueue.arrive_and_wait();
        sync_before_drop.arrive_and_wait();
        sync_after_drop.arrive_and_wait();
    });

    sync_before_enqueue.arrive_and_wait();

    t.async("intermediate", "res1", [&] (ResourceLink link)
    {
        sync_before_drop.arrive_and_wait();
        // Default-lock guard: blocks in the ctor's `wait()`. The queue purge below fails the
        // request, so the ctor throws.
        EXPECT_THROW(ResourceGuard(ResourceGuard::Metrics::getIOWrite(), link, 1), DB::Exception);
        // Reusing the thread-local `Request` must NOT trip the `state == Finished` chassert.
        // With the fix the call cleanly throws (queue is now `is_not_usable`); without the fix
        // it would SIGABRT first.
        EXPECT_THROW(ResourceGuard(ResourceGuard::Metrics::getIOWrite(), link, 1), DB::Exception);
    });

    sync_before_drop.arrive_and_wait();
    t.query("CREATE WORKLOAD leaf IN intermediate"); // detaches and purges intermediate's RequestQueue
    sync_after_drop.arrive_and_wait();
    t.wait();
}

TEST(SchedulerWorkloadResourceManager, DropNotEmptyQueueLong)
{
    ResourceTest t;

    t.query("CREATE RESOURCE res1 (WRITE DISK disk, READ DISK disk)");
    t.query("CREATE WORKLOAD all SETTINGS max_io_requests = 1");
    t.query("CREATE WORKLOAD intermediate IN all");

    static constexpr int queue_size = 100;
    std::barrier<std::__empty_completion> sync_before_enqueue(2);
    std::barrier<std::__empty_completion> sync_before_drop(2 + queue_size);
    std::barrier<std::__empty_completion> sync_after_drop(2);
    t.async("intermediate", "res1", [&] (ResourceLink link)
    {
        TestGuard g(t, link, 1);
        sync_before_enqueue.arrive_and_wait();
        sync_before_drop.arrive_and_wait(); // 1st resource request is consuming
        sync_after_drop.arrive_and_wait(); // 1st resource request is still consuming
    });

    sync_before_enqueue.arrive_and_wait(); // to maintain correct order of resource requests

    for (int i = 0; i < queue_size; i++)
    {
        t.async("intermediate", "res1", [&] (ResourceLink link)
        {
            TestGuard g(t, link, 1, EnqueueOnly);
            sync_before_drop.arrive_and_wait(); // many resource requests are enqueued
            g.waitFailed("is about to be destructed");
        });
    }

    sync_before_drop.arrive_and_wait(); // main thread triggers RequestQueue destruction by adding a unified child
    t.query("CREATE WORKLOAD leaf IN intermediate");
    sync_after_drop.arrive_and_wait();

    t.wait(); // Wait for threads to finish before destructing locals
}

// Regression test: a thread reuses the `ResourceGuard::Request::local()` thread-local instance across requests.
// After a request fails (queue destroyed), a subsequent request granted on the same thread must not observe the
// previous request's stale `exception` and spuriously throw `RESOURCE_ACCESS_DENIED`.
// The failing request uses the `Lock::Defer` path here, so `~ResourceGuard()` runs and brings the request back to
// the `Finished` state; only the stale `exception` would leak without the fix in `Request::enqueue()`.
TEST(SchedulerWorkloadResourceManager, ReuseRequestAfterFailedDeferRequestIsGranted)
{
    ResourceTest t;

    t.query("CREATE RESOURCE res1 (WRITE DISK disk, READ DISK disk)");
    t.query("CREATE WORKLOAD all");
    t.query("CREATE WORKLOAD production IN all SETTINGS max_io_requests = 1");
    t.query("CREATE WORKLOAD analytics IN all SETTINGS max_io_requests = 1");

    std::barrier<std::__empty_completion> sync_before_enqueue(2);
    std::barrier<std::__empty_completion> sync_before_drop(3);
    std::barrier<std::__empty_completion> sync_after_drop(2);

    // Leader holds the only `production` slot so the worker's request stays queued and is failed by the drop.
    t.async("production", "res1", [&] (ResourceLink link)
    {
        TestGuard g(t, link, 1);
        sync_before_enqueue.arrive_and_wait();
        sync_before_drop.arrive_and_wait();
        sync_after_drop.arrive_and_wait();
    });

    sync_before_enqueue.arrive_and_wait(); // to maintain correct order of resource requests

    t.async("production", "res1", [&] (ResourceLink prod_link)
    {
        // A healthy resource link in a sibling workload that is not affected by dropping `production`'s queue.
        ClassifierPtr c_analytics = t.manager->acquire("analytics");
        ResourceLink analytics_link = c_analytics->get("res1");

        {
            TestGuard g(t, prod_link, 1, EnqueueOnly);
            sync_before_drop.arrive_and_wait(); // resource request is enqueued
            g.waitFailed("is about to be destructed"); // request fails; `~g` finishes it but leaves a stale `exception`
        }

        // Reuse the thread-local `Request` for a request that is granted: it must not throw.
        // NOTE: an uncaught exception in this worker thread would be swallowed, so assert explicitly.
        EXPECT_NO_THROW({
            ResourceGuard g2(ResourceGuard::Metrics::getIOWrite(), analytics_link, 1, ResourceGuard::Lock::Default);
            g2.consume(1);
            g2.unlock(1);
        });
    });

    sync_before_drop.arrive_and_wait(); // main thread triggers RequestQueue destruction by adding a unified child
    t.query("CREATE WORKLOAD child IN production");
    sync_after_drop.arrive_and_wait();

    t.wait(); // Wait for threads to finish before destructing locals
}

// Regression test for the `Lock::Default` failure path: when `ResourceGuard`'s constructor throws (the request
// failed in `enqueue()` or `wait()`), `~ResourceGuard()` does not run, so the reused thread-local `Request` must be
// restored to the `Finished` state by the constructor itself. Otherwise the next request enqueued on the same thread
// would hit `chassert(state == Finished)`.
TEST(SchedulerWorkloadResourceManager, ReuseRequestAfterFailedDefaultRequestIsGranted)
{
    ResourceTest t;

    t.query("CREATE RESOURCE res1 (WRITE DISK disk, READ DISK disk)");
    t.query("CREATE WORKLOAD all");
    t.query("CREATE WORKLOAD production IN all SETTINGS max_io_requests = 1");
    t.query("CREATE WORKLOAD analytics IN all SETTINGS max_io_requests = 1");

    std::barrier<std::__empty_completion> sync_leader_ready(2);
    std::barrier<std::__empty_completion> sync_worker_ready(2);
    std::barrier<std::__empty_completion> sync_after_drop(2);

    // Leader holds the only `production` slot so the worker's request can never be granted before the drop.
    t.async("production", "res1", [&] (ResourceLink link)
    {
        TestGuard g(t, link, 1);
        sync_leader_ready.arrive_and_wait();
        sync_after_drop.arrive_and_wait();
    });

    t.async("production", "res1", [&] (ResourceLink prod_link)
    {
        ClassifierPtr c_analytics = t.manager->acquire("analytics");
        ResourceLink analytics_link = c_analytics->get("res1");

        sync_worker_ready.arrive_and_wait(); // about to enqueue the failing request

        // `Lock::Default` enqueues and waits inside the constructor. The request is failed by the drop (either it is
        // queued and `wait()` throws `RESOURCE_ACCESS_DENIED`, or the queue is already gone and `enqueue()` throws
        // `INVALID_SCHEDULER_NODE`); in both cases the constructor throws and `~ResourceGuard()` does not run.
        try
        {
            ResourceGuard g(ResourceGuard::Metrics::getIOWrite(), prod_link, 1, ResourceGuard::Lock::Default);
            FAIL() << "expected the request on a dropped queue to fail";
        }
        catch (const Exception & e)
        {
            ASSERT_TRUE(e.code() == ErrorCodes::RESOURCE_ACCESS_DENIED || e.code() == ErrorCodes::INVALID_SCHEDULER_NODE);
        }

        // Reuse the thread-local `Request` for a request that is granted: it must not abort or throw.
        // NOTE: an uncaught exception in this worker thread would be swallowed, so assert explicitly.
        EXPECT_NO_THROW({
            ResourceGuard g2(ResourceGuard::Metrics::getIOWrite(), analytics_link, 1, ResourceGuard::Lock::Default);
            g2.consume(1);
            g2.unlock(1);
        });
    });

    sync_leader_ready.arrive_and_wait(); // leader is holding the `production` slot
    sync_worker_ready.arrive_and_wait(); // worker is about to enqueue its (doomed) request
    t.query("CREATE WORKLOAD child IN production"); // triggers RequestQueue destruction, failing the worker's request
    sync_after_drop.arrive_and_wait(); // release the leader

    t.wait(); // Wait for threads to finish before destructing locals
}

class ThreadMetrics
{
public:
    ThreadMetrics() = default;
    ThreadMetrics(ThreadMetrics && other) noexcept
        : last_update_ns(other.last_update_ns)
        , consumed(other.consumed.load(std::memory_order_relaxed))
    {}

    ThreadMetrics & operator=(ThreadMetrics && other) noexcept
    {
        last_update_ns = other.last_update_ns;
        consumed.store(other.consumed.load(std::memory_order_relaxed), std::memory_order_relaxed);
        return *this;
    }

    void start()
    {
        UNUSED(padding);
        last_update_ns = clock_gettime_ns(CLOCK_THREAD_CPUTIME_ID);
        consumed = 0;
    }

    // Make sure that it is called periodically from the same thread as start()
    void update()
    {
        UInt64 now = clock_gettime_ns(CLOCK_THREAD_CPUTIME_ID);
        consumed.fetch_add(now - last_update_ns, std::memory_order_relaxed);
        last_update_ns = now;
    }

    UInt64 takeConsumed()
    {
        return consumed.exchange(0, std::memory_order_relaxed);
    }

private:
    UInt64 last_update_ns = 0;
    std::atomic<UInt64> consumed{0};
    char padding[DB::CH_CACHE_LINE_SIZE] = {}; // to avoid false sharing
};

class ThreadMetricsGroup : public boost::noncopyable
{
public:
    explicit ThreadMetricsGroup(size_t size = 0)
        : metrics(size)
    {}

    void resize(size_t size)
    {
        metrics.resize(size);
    }

    void start(size_t thread_num)
    {
        metrics[thread_num].start();
    }

    void update(size_t thread_num)
    {
        metrics[thread_num].update();
    }

    UInt64 takeConsumed()
    {
        UInt64 total_consumed = 0;
        for (auto & metric : metrics)
            total_consumed += metric.takeConsumed();
        return total_consumed;
    }

private:
    std::vector<ThreadMetrics> metrics;
};

class ThreadMetricsTester
{
public:
    static double now()
    {
        return static_cast<double>(clock_gettime_ns());
    }

    struct Assertion
    {
        ThreadMetricsGroup * group;
        double share = 0.0; // share of total consumed by all groups; zero means no share assertion
        double max_speed = 0.0; // in cpus; zero means no throttling assertion
        UInt64 max_burst_ns = 0; // in nanoseconds
        bool exclude_from_total = false; // if true, this assertion will not be included in total consumed

        EventRateMeter consumed{now(), 120'000'000 /*ns*/};
        UInt64 consumed_integral_ns = 0; // Total consumed by this assertion

        void init(double now_ns)
        {
            group->takeConsumed(); // Reset consumed value before starting
            consumed.reset(now_ns);
        }

        UInt64 process(double now_ns)
        {
            UInt64 consumed_ns = group->takeConsumed();
            consumed.add(now_ns, static_cast<double>(consumed_ns));
            consumed_integral_ns += consumed_ns;
            return exclude_from_total ? 0 : consumed_ns;
        }
    };

    /// Waits for share of group to stabilize on given value
    /// WARNING: do not add the same group to both expectShare and expectThrottling
    ThreadMetricsTester & expectShare(ThreadMetricsGroup * group, double share)
    {
        assertions.emplace_back(Assertion
            {
                .group = group,
                .share = share
            });
        return *this;
    }

    [[nodiscard]] UInt64 burstUpperBound(double burst_sec, size_t max_concurrent_threads, size_t max_concurrent_queries, size_t quantum_ns) const
    {
        // It is hard to calculate tight upper bound for burst.
        // First, we take into account configured burst,
        // then we add quantum for every thread that can run concurrently (according to configure slots limit)
        // then we add quantum for every query because it is allowed to run one extra thread.
        // and finally due to report_ns period, quantum can be extended by 10%
        return static_cast<UInt64>(burst_sec * 1'000'000'000 + static_cast<double>(max_concurrent_threads + max_concurrent_queries) * (static_cast<double>(quantum_ns) * 1.1));
    }

    /// Waits for share of group to stabilize on given value
    ThreadMetricsTester & expectThrottling(
        double speed,
        double burst_sec,
        size_t max_concurrent_threads,
        size_t max_concurrent_queries,
        size_t quantum_ns)
    {
        max_speed = speed;
        max_burst_ns = burstUpperBound(burst_sec, max_concurrent_threads, max_concurrent_queries, quantum_ns);
        return *this;
    }

    /// Waits for share of group to stabilize on given value
    /// WARNING: do not add the same group to both expectShare and expectThrottling
    ThreadMetricsTester & expectThrottling(
        ThreadMetricsGroup * group,
        double speed,
        double burst_sec,
        size_t max_concurrent_threads,
        size_t max_concurrent_queries,
        size_t quantum_ns,
        bool exclude_from_total = false)
    {
        assertions.emplace_back(Assertion
            {
                .group = group,
                .max_speed = speed,
                .max_burst_ns = burstUpperBound(burst_sec, max_concurrent_threads, max_concurrent_queries, quantum_ns),
                .exclude_from_total = exclude_from_total
            });
        return *this;
    }

    ThreadMetricsTester & runAtLeast(double seconds)
    {
        runtime_ns = seconds * 1'000'000'000;
        return *this;
    }

    /// Makes sure that checks are done only when total CPUs is not less than given value.
    /// If there is not enough CPUs, we skip assertions.
    /// This is useful for CI environment where number of CPUs can be very low.
    ThreadMetricsTester & assumeCPUs(double cpus)
    {
        assume_cpus = cpus;
        return *this;
    }

    void check()
    {
        std::this_thread::sleep_for(std::chrono::milliseconds(12)); // Skip to avoid measurements during transition period

        double start_ns = now();
        for (auto & assertion : assertions)
            assertion.init(start_ns);

        // We check infinite time to avoid flakiness.
        // CI environment is very unstable and it can take a lot of time to reach the expected shares.
        bool passed = false;
        EventRateMeter total_consumed(now(), 120'000'000 /*ns*/);
        UInt64 cpu_assumption_fail_count = 0;
        UInt64 total_consumed_integral_ns = 0;
        while (!passed && now() < start_ns + runtime_ns)
        {
            std::this_thread::sleep_for(std::chrono::milliseconds(24)); // Sleep to allow threads to consume resources
            double now_ns = now();
            UInt64 total_consumed_delta = 0;
            for (auto & assertion : assertions)
                total_consumed_delta += assertion.process(now_ns);
            double measured_ns = now(); // This timestamp should be done after all measurements for token bucket assertions
            total_consumed.add(now_ns, static_cast<double>(total_consumed_delta));
            total_consumed_integral_ns += total_consumed_delta;
            double consumed_cpus = total_consumed.rate(now_ns);
            DBG_PRINT("[{}] Total consumed delta: {} ns, CPU usage: {:.2f} cpus", now_ns - start_ns, total_consumed_delta, consumed_cpus);
            if (consumed_cpus < assume_cpus * 0.9) // Allow some margin of error
            {
                cpu_assumption_fail_count++;
                if (cpu_assumption_fail_count > 10)
                {
                    DBG_PRINT("CPUs ({}/{}) is not enough for assertions, skipping checks", consumed_cpus, assume_cpus);
                    return; // Skip checks if we do not have enough CPUs
                }
            }
            else
            {
                passed = true;
                for (auto & assertion : assertions)
                {
                    if (assertion.share > 0.0)
                    {
                        double actual_share = assertion.consumed.rate(now_ns) / consumed_cpus;
                        if (std::abs(actual_share - assertion.share) / assertion.share > 0.1)
                        {
                            passed = false;
                            DBG_PRINT("Assertion failed: expected share {:.2f}, actual share {:.2f}, total cpus {:.2f}", assertion.share, actual_share, consumed_cpus);
                        }
                        else
                        {
                            DBG_PRINT("Assertion passed: expected share {:.2f}, actual share {:.2f}, total cpus {:.2f}", assertion.share, actual_share, consumed_cpus);
                        }
                    }
                    if (assertion.max_speed > 0.0)
                    {
                        double allowed_consumption_ns = assertion.max_speed * (measured_ns - start_ns) + static_cast<double>(assertion.max_burst_ns);
                        if (static_cast<double>(assertion.consumed_integral_ns) > allowed_consumption_ns)
                        {
                            DBG_PRINT("Assertion failed: expected less than {:.2f} ms, actual {:.2f} ms", allowed_consumption_ns / 1'000'000.0, static_cast<double>(assertion.consumed_integral_ns) / 1'000'000.0);
                            GTEST_FAIL();
                        }
                        else
                        {
                            DBG_PRINT("Assertion passed: expected less than {:.2f} ms, actual {:.2f} ms", allowed_consumption_ns / 1'000'000.0, static_cast<double>(assertion.consumed_integral_ns) / 1'000'000.0);
                        }
                    }
                }

                if (max_speed > 0.0)
                {
                    double allowed_consumption_ns = max_speed * (measured_ns - start_ns) + static_cast<double>(max_burst_ns);
                    if (static_cast<double>(total_consumed_integral_ns) > allowed_consumption_ns)
                    {
                        DBG_PRINT("Assertion failed: expected less than {:.2f} ms, actual {:.2f} ms", allowed_consumption_ns / 1'000'000.0, static_cast<double>(total_consumed_integral_ns) / 1'000'000.0);
                        GTEST_FAIL();
                    }
                    else
                    {
                        DBG_PRINT("Assertion passed: expected less than {:.2f} ms, actual {:.2f} ms", allowed_consumption_ns / 1'000'000.0, static_cast<double>(total_consumed_integral_ns) / 1'000'000.0);
                    }
                }
            }
        }
    }

private:
    std::vector<Assertion> assertions;
    double assume_cpus = 0.0;
    double max_speed = 0.0;
    UInt64 max_burst_ns = 0;
    double runtime_ns = 0.0;
};

// It emulates how PipelineExecutor interacts with CPU scheduler
struct TestQuery {
    ResourceTest & t;

    std::mutex slots_mutex;
    SlotAllocationPtr slots;

    std::mutex mutex;
    std::condition_variable cv;
    size_t max_threads = 1;
    size_t threads_finished = 0;
    size_t active_threads = 0;
    size_t started_threads = 0;
    bool query_is_finished = false;
    UInt64 work_left = UInt64(-1);
    String name;

    // Park control (to emulate worker threads entering a non-CPU wait, e.g. blocking I/O).
    bool park_requested = false;
    size_t parked_threads = 0;

    struct ThreadStatus
    {
        bool is_active = false;
    };
    std::vector<ThreadStatus> threads;

    ThreadFromGlobalPool * master_thread = nullptr;
    std::unique_ptr<ThreadPool> pool;

    ThreadMetricsGroup metrics;

    static constexpr int us_per_work = 10;

    explicit TestQuery(ResourceTest & t_)
        : t(t_)
    {}

    ~TestQuery()
    {
        finish();
        if (master_thread && master_thread->joinable())
            master_thread->join();
    }

    AcquiredSlotPtr trySpawn()
    {
        {
            std::unique_lock lock{mutex};
            if (query_is_finished)
                return {};
        }
        return slots->tryAcquire();
    }

    bool controlConcurrency(ISlotLease * cpu_lease)
    {
        // upscale if possible
        while (auto slot = trySpawn())
        {
            t.async(*pool, [this, my_slot = std::move(slot)] mutable
            {
                threadFunc(std::move(my_slot));
            });
        }

        // preemption and downscaling
        return cpu_lease->renew();
    }

    void finish()
    {
        std::unique_lock lock{mutex};
        DBG_PRINT("=== FINISHED ===");
        query_is_finished = true;
        cv.notify_all();
    }

    void finishThread(size_t count = 1)
    {
        std::unique_lock lock{mutex};
        threads_finished = std::min(max_threads, threads_finished + count);
        cv.notify_all();
    }

    // Wait until number of active threads is not less than specified
    void waitActiveThreads(size_t thread_num_to_wait)
    {
        std::unique_lock lock{mutex};
        cv.wait(lock, [=, this] () { return active_threads >= thread_num_to_wait; });
    }

    // Wait until number of started threads (including already finished) is not less than specified
    void waitStartedThreads(size_t thread_num_to_wait)
    {
        std::unique_lock lock{mutex};
        cv.wait(lock, [=, this] () { return started_threads >= thread_num_to_wait; });
    }

    // Wait until resource request is enqueued
    void waitEnqueued()
    {
        while (true)
        {
            {
                std::unique_lock lock{slots_mutex};
                if (slots && slots->isRequesting())
                    return;
            }
            std::this_thread::sleep_for(std::chrono::microseconds(100));
        }
    }

    // Ask all worker threads to park their CPU lease (emulate entering a blocking-I/O wait).
    void requestPark()
    {
        std::unique_lock lock{mutex};
        park_requested = true;
        cv.notify_all();
    }

    // Let parked worker threads unpark and resume.
    void releasePark()
    {
        std::unique_lock lock{mutex};
        park_requested = false;
        cv.notify_all();
    }

    // Wait until at least `count` worker threads have parked their lease.
    void waitParkedThreads(size_t count)
    {
        std::unique_lock lock{mutex};
        cv.wait(lock, [=, this] { return parked_threads >= count || query_is_finished; });
    }

    // If a park was requested, park this worker's lease (freeing its CPU slot), block until the
    // park is released, then unpark. Master thread (0) is noncompeting and never parks here.
    void maybePark(ISlotLease * cpu_lease, size_t thread_num)
    {
        if (thread_num == 0)
            return;
        {
            std::unique_lock lock{mutex};
            if (!park_requested || query_is_finished)
                return;
        }
        if (!cpu_lease->park()) // free the CPU slot (the give-back happens here)
            return;             // no-op (e.g. shutting down) -> do not unpark
        {
            std::unique_lock lock{mutex};
            ++parked_threads;
            cv.notify_all();
            cv.wait(lock, [this] { return !park_requested || query_is_finished; });
            --parked_threads;
            cv.notify_all();
        }
        cpu_lease->unpark(); // re-acquire the slot (borrow)
    }

    // Returns unique thread number
    size_t onThreadStart()
    {
        std::unique_lock lock{mutex};

        // We cannot start more threads than max_threads
        cv.wait(lock, [=, this] { return active_threads < max_threads; });

        active_threads++;
        started_threads++;
        cv.notify_all();

        // Thread numbers are reused after downscaling: take the first free one
        size_t thread_num = 0;
        while (thread_num < max_threads && threads[thread_num].is_active)
            thread_num++;
        chassert(thread_num < max_threads);
        threads[thread_num].is_active = true;
        return thread_num;
    }

    void onThreadStop(size_t thread_num)
    {
        std::scoped_lock lock{mutex};
        active_threads--;
        cv.notify_all();
        chassert(thread_num < max_threads);
        chassert(threads[thread_num].is_active);
        threads[thread_num].is_active = false;
        DBG_PRINT("Thread {} finished", thread_num);
    }

    // Returns true iff query should continue execution
    bool doWork(size_t thread_num)
    {
        {
            // Take one piece of work to do for the next 10 us
            std::unique_lock lock{mutex};
            if (work_left > 0)
                work_left--;
        }

        auto predicate = [=, this]
        {
            return query_is_finished
                || work_left == 0
                || (thread_num < threads_finished // When finish not the last thread make sure query will have at least 1 active thread afterwards
                    && (active_threads > 1 || threads_finished == max_threads));
        };
        auto deadline = std::chrono::steady_clock::now() + std::chrono::microseconds(us_per_work);
        volatile uint64_t count = 0;
        while (std::chrono::steady_clock::now() < deadline) {
            count = count + 1; // CPU-intensive work
            metrics.update(thread_num);
            if (count % 128 == 0) {
                std::unique_lock lock2{mutex};
                if (predicate())
                    return false;
            }
        }
        std::unique_lock lock2{mutex};
        return !predicate();
    }

    void threadFunc(AcquiredSlotPtr self_slot)
    {
        chassert(self_slot);

        ISlotLease * cpu_lease = dynamic_cast<ISlotLease *>(self_slot.get());
        chassert(cpu_lease);
        const size_t thread_num = onThreadStart();
        SCOPE_EXIT({ onThreadStop(thread_num); });

        // Start consumption and metrics for this thread
        cpu_lease->startConsumption();
        metrics.start(thread_num);

        DB::setThreadName(DB::ThreadName::TEST_SCHEDULER);
        while (true)
        {
            if (!controlConcurrency(cpu_lease))
                break;
            maybePark(cpu_lease, thread_num);
            if (!doWork(thread_num))
                break;
        }
    }

    enum AllocationType
    {
        AllocateLease, // CPULeaseAllocation (cpu time fairness + preemption)
        AllocateLeaseNoDownscale, // CPULeaseAllocation (cpu time fairness + preemption w/o timeout)
        AllocateLeaseQuantumX3, // CPULeaseAllocation (cpu time fairness, preemption, x3 larger resource request cost)
    };

    SlotAllocationPtr allocateCPUSlots(AllocationType type, ResourceLink master_link, ResourceLink worker_link, const String & workload)
    {
        CPULeaseSettings settings;
        settings.workload = workload;
        settings.preemption_timeout = std::chrono::milliseconds(12); // We use smaller timeout to make tests faster
        switch (type) {
            case AllocateLease:
                return std::make_shared<CPULeaseAllocation>(max_threads, master_link, worker_link, settings);
            case AllocateLeaseNoDownscale:
                settings.preemption_timeout = std::chrono::milliseconds::max();
                return std::make_shared<CPULeaseAllocation>(max_threads, master_link, worker_link, settings);
            case AllocateLeaseQuantumX3:
                settings.quantum_ns = CPULeaseSettings::default_quantum_ns * 3;
                return std::make_shared<CPULeaseAllocation>(max_threads, master_link, worker_link, settings);
        }
    }

    void start(AllocationType type, String workload, SlotCount max_threads_, UInt64 runtime_us = UInt64(-1))
    {
        std::scoped_lock lock{mutex};
        name = workload;
        max_threads = max_threads_;
        if (runtime_us != UInt64(-1))
            work_left = runtime_us / us_per_work;
        threads.resize(max_threads);
        metrics.resize(max_threads);
        pool = std::make_unique<ThreadPool>(CurrentMetrics::QueryPipelineExecutorThreads, CurrentMetrics::QueryPipelineExecutorThreadsActive, CurrentMetrics::QueryPipelineExecutorThreadsScheduled, max_threads);
        master_thread = t.async(workload, t.storage.getMasterThreadResourceName(), t.storage.getWorkerThreadResourceName(),
            [&, type, workload] (ResourceLink master_link, ResourceLink worker_link)
            {
                setThreadName(ThreadName::TEST_SCHEDULER);
                {
                    std::unique_lock in_thread_lock{slots_mutex};
                    slots = allocateCPUSlots(type, master_link, worker_link, workload);
                }
                threadFunc(slots->acquire());

                // TODO(serxa): this is not needed any longer. we do pool->wait(). Remove and check tests.
                // We have to keep this thread alive even when threadFunc() is finished
                // because `slots` keep references to ProfileEvent stored in thread-local storage.
                // PipelineExecutor master thread does similar thing by joining all additional threads during finalize.
                {
                    std::unique_lock lock3{mutex};
                    cv.wait(lock3, [this] () { return query_is_finished; });
                }

                // Acquired slot holds a reference to the allocation, we need to wait for release of all acquired slots
                if (pool)
                    pool->wait();

                std::unique_lock lock4{slots_mutex};
                chassert(slots.use_count() == 1); // We need to destroy slots here, before thread exit
                slots.reset();
            });
    }
};

using TestQueryPtr = std::shared_ptr<TestQuery>;

TEST(SchedulerWorkloadResourceManager, CPULeaseParkDoesNotOverAcquireOwnSlots)
{
    // Regression: a single query occupies all its slots and parks its workers all at once (a long
    // sequential phase). Parking must not push `granted` positive while every slot_id is leased —
    // that would make the executor acquire an out-of-range slot (OOB in its per-slot arrays). The
    // query must finish cleanly.
    ResourceTest t;

    // Target mode (master and worker share one resource), the only mode where parking is enabled.
    t.query("CREATE RESOURCE cpu (MASTER THREAD, WORKER THREAD)");
    t.query("CREATE WORKLOAD all SETTINGS max_concurrent_threads = 4");

    auto q = std::make_shared<TestQuery>(t);
    q->start(TestQuery::AllocateLease, "all", 4); // master + 3 workers (all competing)
    q->waitStartedThreads(4);

    // All three worker threads park simultaneously. With the old accounting this made `granted > 0`
    // while every slot_id was leased -> over-acquire -> out-of-range slot_id.
    q->requestPark();
    q->waitParkedThreads(3);

    q->releasePark();
    q.reset();

    t.wait();
}

/// The wait for a CPU slot is accounted to the query even when the allocation outlives the thread that created it
/// (here: destroyed on another thread while its request is still queued, like a `KILL QUERY` of a waiting query).
TEST(SchedulerWorkloadResourceManager, CPULeaseWaitTimerOutlivesCreatingThread)
{
    ResourceTest t;
    t.query("CREATE RESOURCE cpu (MASTER THREAD, WORKER THREAD)");
    t.query("CREATE WORKLOAD all SETTINGS max_concurrent_threads = 1");
    ClassifierPtr c = t.manager->acquire("all");
    ResourceLink link = c->get("cpu");

    /// Takes the only slot, so the next allocation keeps its request queued.
    auto blocker = std::make_shared<CPULeaseAllocation>(1, link, link);
    auto blocker_slot = blocker->acquire();

    std::weak_ptr<ThreadGroup> weak_group;
    SlotAllocationPtr allocation;
    std::thread([&]
    {
        DB::ThreadStatus thread_status;
        auto group = std::make_shared<ThreadGroup>(Context::getGlobalContextInstance(), 0);
        weak_group = group;
        CurrentThread::attachToGroupIfDetached(group);
        allocation = std::make_shared<CPULeaseAllocation>(1, link, link);
        CurrentThread::detachFromGroupIfNotDetached();
    }).join();

    ASSERT_TRUE(allocation->isRequesting());
    /// The creating thread is gone, so only the allocation can still own the group.
    ThreadGroupPtr group = weak_group.lock();
    ASSERT_NE(group, nullptr);
    std::this_thread::sleep_for(std::chrono::milliseconds(10));
    allocation.reset();
    EXPECT_GE(group->performance_counters[ProfileEvents::ConcurrencyControlWaitMicroseconds], 10'000);
}

TEST(SchedulerWorkloadResourceManager, MaxCPUsDerivedFromShare)
{
    ResourceTest t;

    t.query("CREATE RESOURCE cpu (MASTER THREAD, WORKER THREAD)");
    // Only max_cpu_share is set, max_cpus is unset
    t.query("CREATE WORKLOAD all SETTINGS max_cpu_share = 0.5");
    ClassifierPtr c = t.manager->acquire("all");

    // The expected hard cap is max_cpu_share * getNumberOfCPUCoresToUse()
    WorkloadSettings settings = c->getWorkloadSettings("cpu");
    double expected_cap = 0.5 * getNumberOfCPUCoresToUse();
    double actual_cap = settings.max_cpus;

    EXPECT_DOUBLE_EQ(actual_cap, expected_cap);
}

static auto getAcquired()
{
    return CurrentMetrics::get(CurrentMetrics::ConcurrencyControlAcquired);
}

static auto getPreempted()
{
    return CurrentMetrics::get(CurrentMetrics::ConcurrencyControlPreempted);
}

struct ProfileEventCounter
{
    ProfileEvents::Event event;
    size_t initial_value;

    explicit ProfileEventCounter(ProfileEvents::Event event_)
        : event(event_)
    {
        initial_value = getValue();
    }

    [[nodiscard]] size_t count() const
    {
        return getValue() - initial_value;
    }

private:
    [[nodiscard]] size_t getValue() const
    {
        return ProfileEvents::global_counters[event];
    }
};

TEST(SchedulerWorkloadResourceManager, PreemptiveCPUSchedulingPreemption)
{
    ResourceTest t;

    t.query("CREATE RESOURCE cpu (MASTER THREAD, WORKER THREAD)");
    t.query("CREATE WORKLOAD all SETTINGS max_concurrent_threads = 8");
    t.query("CREATE WORKLOAD A IN all");
    t.query("CREATE WORKLOAD B IN all");

    // Do multiple iterations to check that:
    // (a) scheduling is memoryless
    // (b) resource request canceling works as expected
    for (int iteration = 0; iteration < 4; ++iteration)
    {
        DBG_PRINT("--- Start #{} ---", iteration);
        std::vector<TestQueryPtr> queries;
        for (int query = 0; query < 2; query++)
            queries.push_back(std::make_shared<TestQuery>(t));

        DBG_PRINT("--- Q0 ---");
        queries[0]->start(TestQuery::AllocateLeaseNoDownscale, "A", 8);
        queries[0]->waitStartedThreads(8);
        while (getAcquired() < 8) std::this_thread::yield(); // Wait Q0 to upscale to all 8 threads
        DBG_PRINT("--- Q1 ---");
        queries[1]->start(TestQuery::AllocateLeaseNoDownscale, "B", 8);
        DBG_PRINT("--- Wait preemption ---");
        while (getAcquired() < 8 || getPreempted() < 4) std::this_thread::yield(); // Wait 4 threads of Q0 to became preempted
        DBG_PRINT("--- Stop ---");
    }

    t.wait();
}

TEST(SchedulerWorkloadResourceManager, PreemptiveCPUSchedulingFairness)
{
    ResourceTest t;

    t.query("CREATE RESOURCE cpu (MASTER THREAD, WORKER THREAD)");
    t.query("CREATE WORKLOAD all SETTINGS max_concurrent_threads = 8");
    t.query("CREATE WORKLOAD A IN all");
    t.query("CREATE WORKLOAD B IN all");

    DBG_PRINT("--- Start ---");
    std::vector<TestQueryPtr> queries;
    for (int query = 0; query < 2; query++)
        queries.push_back(std::make_shared<TestQuery>(t));

    queries[0]->start(TestQuery::AllocateLeaseNoDownscale, "A", 8);
    queries[1]->start(TestQuery::AllocateLeaseNoDownscale, "B", 8);
    ThreadMetricsTester()
        .expectShare(&queries[0]->metrics, 0.5)
        .expectShare(&queries[1]->metrics, 0.5)
        .check();
    DBG_PRINT("--- Stop ---");

    queries.clear();

    t.wait();
}

TEST(SchedulerWorkloadResourceManager, PreemptiveCPUSchedulingFairnessIsQuantumIndependent)
{
    ResourceTest t;

    t.query("CREATE RESOURCE cpu (MASTER THREAD, WORKER THREAD)");
    t.query("CREATE WORKLOAD all SETTINGS max_concurrent_threads = 8");
    t.query("CREATE WORKLOAD A IN all");
    t.query("CREATE WORKLOAD B IN all");

    DBG_PRINT("--- Start ---");
    std::vector<TestQueryPtr> queries;
    for (int query = 0; query < 2; query++)
        queries.push_back(std::make_shared<TestQuery>(t));

    queries[0]->start(TestQuery::AllocateLease, "A", 8);
    queries[1]->start(TestQuery::AllocateLeaseQuantumX3, "B", 8);
    ThreadMetricsTester()
        .expectShare(&queries[0]->metrics, 0.5)
        .expectShare(&queries[1]->metrics, 0.5)
        .check();
    DBG_PRINT("--- Stop ---");

    queries.clear();

    t.wait();
}

TEST(SchedulerWorkloadResourceManager, PreemptiveCPUSchedulingFairnessIsQueryNumberIndependent)
{
    ResourceTest t;

    t.query("CREATE RESOURCE cpu (MASTER THREAD, WORKER THREAD)");
    t.query("CREATE WORKLOAD all SETTINGS max_concurrent_threads = 8");
    t.query("CREATE WORKLOAD A IN all");
    t.query("CREATE WORKLOAD B IN all");

    DBG_PRINT("--- 1xA vs 5xB ---");
    std::vector<TestQueryPtr> queries;
    for (int query = 0; query < 6; query++)
        queries.push_back(std::make_shared<TestQuery>(t));
    queries[0]->start(TestQuery::AllocateLease, "A", 8);
    queries[1]->start(TestQuery::AllocateLease, "B", 8);
    queries[2]->start(TestQuery::AllocateLease, "B", 8);
    queries[3]->start(TestQuery::AllocateLease, "B", 8);
    queries[4]->start(TestQuery::AllocateLease, "B", 8);
    queries[5]->start(TestQuery::AllocateLease, "B", 8);
    ThreadMetricsTester()
        .expectShare(&queries[0]->metrics, 0.5)
        .expectShare(&queries[1]->metrics, 0.1)
        .expectShare(&queries[2]->metrics, 0.1)
        .expectShare(&queries[3]->metrics, 0.1)
        .expectShare(&queries[4]->metrics, 0.1)
        .expectShare(&queries[5]->metrics, 0.1)
        .check();
    DBG_PRINT("--- Stop ---");
    queries.clear();

    DBG_PRINT("--- 4xA vs 2xB ---");
    for (int query = 0; query < 6; query++)
        queries.push_back(std::make_shared<TestQuery>(t));
    queries[0]->start(TestQuery::AllocateLease, "A", 8);
    queries[1]->start(TestQuery::AllocateLease, "A", 8);
    queries[2]->start(TestQuery::AllocateLease, "A", 8);
    queries[3]->start(TestQuery::AllocateLease, "A", 8);
    queries[4]->start(TestQuery::AllocateLease, "B", 8);
    queries[5]->start(TestQuery::AllocateLease, "B", 8);
    ThreadMetricsTester()
        .expectShare(&queries[0]->metrics, 0.125)
        .expectShare(&queries[1]->metrics, 0.125)
        .expectShare(&queries[2]->metrics, 0.125)
        .expectShare(&queries[3]->metrics, 0.125)
        .expectShare(&queries[4]->metrics, 0.25)
        .expectShare(&queries[5]->metrics, 0.25)
        .check();
    DBG_PRINT("--- Stop ---");
    queries.clear();

    t.wait();
}

TEST(SchedulerWorkloadResourceManager, PreemptiveCPUSchedulingWeights)
{
    ResourceTest t;

    t.query("CREATE RESOURCE cpu (MASTER THREAD, WORKER THREAD)");
    t.query("CREATE WORKLOAD all SETTINGS max_concurrent_threads = 8");
    t.query("CREATE WORKLOAD A IN all");
    t.query("CREATE WORKLOAD B IN all SETTINGS weight = 3");

    DBG_PRINT("--- Start ---");
    std::vector<TestQueryPtr> queries;
    for (int query = 0; query < 2; query++)
        queries.push_back(std::make_shared<TestQuery>(t));

    queries[0]->start(TestQuery::AllocateLeaseNoDownscale, "A", 8);
    queries[1]->start(TestQuery::AllocateLeaseNoDownscale, "B", 8);
    ThreadMetricsTester()
        .expectShare(&queries[0]->metrics, 0.25)
        .expectShare(&queries[1]->metrics, 0.75)
        .check();
    DBG_PRINT("--- Stop ---");

    queries.clear();

    t.wait();
}

TEST(SchedulerWorkloadResourceManager, PreemptiveCPUSchedulingMaxMinFairness)
{
    ResourceTest t;

    t.query("CREATE RESOURCE cpu (MASTER THREAD, WORKER THREAD)");
    t.query("CREATE WORKLOAD all SETTINGS max_concurrent_threads = 10");
    t.query("CREATE WORKLOAD A IN all SETTINGS weight = 6");
    t.query("CREATE WORKLOAD B IN all");
    t.query("CREATE WORKLOAD C IN all");
    t.query("CREATE WORKLOAD D IN all SETTINGS weight = 2");

    DBG_PRINT("--- Start ---");
    std::vector<TestQueryPtr> queries;
    for (int query = 0; query < 4; query++)
        queries.push_back(std::make_shared<TestQuery>(t));

    queries[0]->start(TestQuery::AllocateLeaseNoDownscale, "A", 2);
    queries[1]->start(TestQuery::AllocateLeaseNoDownscale, "B", 8);
    queries[2]->start(TestQuery::AllocateLeaseNoDownscale, "C", 8);
    queries[3]->start(TestQuery::AllocateLeaseNoDownscale, "D", 8);

    // Check max-min fair allocation
    // A: guaranteed share is 6/10, but it uses only 2/10 threads, so 8 threads left for others
    // B: fair share is 2/10
    // C: fair share is 2/10
    // D: fair share is 4/10
    ThreadMetricsTester()
        .expectShare(&queries[0]->metrics, 2.0 / 10.0)
        .expectShare(&queries[1]->metrics, 2.0 / 10.0)
        .expectShare(&queries[2]->metrics, 2.0 / 10.0)
        .expectShare(&queries[3]->metrics, 4.0 / 10.0)
        .assumeCPUs(10.0) // in CI environment we can have less CPU in total and A workload will have greater share
        .check();
    DBG_PRINT("--- Stop ---");

    queries.clear();

    t.wait();
}

TEST(SchedulerWorkloadResourceManager, PreemptiveCPUSchedulingDownscaling)
{
    ResourceTest t;

    t.query("CREATE RESOURCE cpu (MASTER THREAD, WORKER THREAD)");
    t.query("CREATE WORKLOAD all SETTINGS max_concurrent_threads = 8");
    t.query("CREATE WORKLOAD A IN all");
    t.query("CREATE WORKLOAD B IN all");

    // Do multiple iterations to check that:
    // (a) scheduling is memoryless
    // (b) resource request canceling works as expected
    for (int iteration = 0; iteration < 4; ++iteration)
    {
        DBG_PRINT("--- Start #{} ---", iteration);
        std::vector<TestQueryPtr> queries;
        for (int query = 0; query < 2; query++)
            queries.push_back(std::make_shared<TestQuery>(t));

        DBG_PRINT("--- Q0 ---");
        queries[0]->start(TestQuery::AllocateLease, "A", 8);
        queries[0]->waitStartedThreads(8);
        while (getAcquired() < 8) std::this_thread::yield(); // Wait Q0 to upscale to all 8 threads
        DBG_PRINT("--- Q1 ---");
        ProfileEventCounter downscales(ProfileEvents::ConcurrencyControlDownscales);
        queries[1]->start(TestQuery::AllocateLease, "B", 8);
        DBG_PRINT("--- Wait downscaling ---");
        // Wait 3 threads of Q0 to became preempted and downscaled.
        // Note that we do not check all 4 thread to be downscaled, due to the fact cpu lease allows
        // to run one more thread than slots allocated as long as this thread does not consume too much resources.
        while (downscales.count() < 3) std::this_thread::yield();
        DBG_PRINT("--- Stop ---");
    }

    t.wait();
}

TEST(SchedulerWorkloadResourceManager, PreemptiveCPUSchedulingUpscaling)
{
    ResourceTest t;

    t.query("CREATE RESOURCE cpu (MASTER THREAD, WORKER THREAD)");
    t.query("CREATE WORKLOAD all SETTINGS max_concurrent_threads = 8");
    t.query("CREATE WORKLOAD A IN all");
    t.query("CREATE WORKLOAD B IN all");

    std::vector<TestQueryPtr> queries;
    for (int query = 0; query < 2; query++)
        queries.push_back(std::make_shared<TestQuery>(t));

    DBG_PRINT("--- Q0 ---");
    queries[0]->start(TestQuery::AllocateLease, "A", 8);
    queries[0]->waitStartedThreads(8);

    for (int iteration = 0; iteration < 4; ++iteration)
    {
        while (getAcquired() < 8) std::this_thread::yield(); // Wait Q0 to upscale to all 8 threads
        DBG_PRINT("--- Q1 ---");
        ProfileEventCounter downscales(ProfileEvents::ConcurrencyControlDownscales);
        queries[1]->start(TestQuery::AllocateLease, "B", 8);
        DBG_PRINT("--- Wait downscaling ---");
        // Wait 3 threads of Q0 to became preempted and downscaled.
        // Note that we do not check all 4 thread to be downscaled, due to the fact cpu lease allows
        // to run one more thread than slots allocated as long as this thread does not consume too much resources.
        while (downscales.count() < 3) std::this_thread::yield();
        DBG_PRINT("--- Wait upscaling ---");
        ProfileEventCounter upscales(ProfileEvents::ConcurrencyControlUpscales);
        queries[1].reset(); // Release all slots of Q1 to allow Q0 to upscale
        while (upscales.count() < 3) std::this_thread::yield();
        queries[1] = std::make_shared<TestQuery>(t); // Recreate Q1 for the next iteration
    }

    queries.clear();

    t.wait();
}

TEST(SchedulerWorkloadResourceManager, PreemptiveCPUSchedulingThrottlingHalfCore)
{
    ResourceTest t;

    t.query("CREATE RESOURCE cpu (MASTER THREAD, WORKER THREAD)");
    t.query("CREATE WORKLOAD all SETTINGS max_concurrent_threads = 8, max_cpus = 0.5, max_burst_cpu_seconds = 0.05");
    t.query("CREATE WORKLOAD A IN all");
    t.query("CREATE WORKLOAD B IN all");

    // Make two iterations to check different initial bursts:
    // First iteration starts with full token bucket and the following iterations start with unknown number of tokens in bucket.
    // (Bucket should be empty, but in CI it may be again full, so the test is the same)
    for (int iteration = 0; iteration < 3; ++iteration)
    {
        DBG_PRINT("--- Start #{} ---", iteration);
        std::vector<TestQueryPtr> queries;
        for (int query = 0; query < 2; query++)
            queries.push_back(std::make_shared<TestQuery>(t));

        queries[0]->start(TestQuery::AllocateLease, "A", 8);
        queries[1]->start(TestQuery::AllocateLease, "B", 8);
        DBG_PRINT("--- Check throttling ---");
        ThreadMetricsTester()
            .expectShare(&queries[0]->metrics, 0.5)
            .expectShare(&queries[1]->metrics, 0.5)
            .expectThrottling(0.5, 0.05, 8, 2, CPULeaseSettings::default_quantum_ns)
            .runAtLeast(0.1)
            .check();
        DBG_PRINT("--- Stop ---");
    }

    t.wait();
}

TEST(SchedulerWorkloadResourceManager, PreemptiveCPUSchedulingThrottlingTwoCore)
{
    ResourceTest t;

    t.query("CREATE RESOURCE cpu (MASTER THREAD, WORKER THREAD)");
    t.query("CREATE WORKLOAD all SETTINGS max_concurrent_threads = 8, max_cpus = 2, max_burst_cpu_seconds = 0.2");
    t.query("CREATE WORKLOAD A IN all");
    t.query("CREATE WORKLOAD B IN all");

    // Make two iterations to check different initial bursts:
    // First iteration starts with full token bucket and the following iterations start with unknown number of tokens in bucket.
    // (Bucket should be empty, but in CI it may be again full, so the test is the same)
    for (int iteration = 0; iteration < 3; ++iteration)
    {
        DBG_PRINT("--- Start #{} ---", iteration);
        std::vector<TestQueryPtr> queries;
        for (int query = 0; query < 2; query++)
            queries.push_back(std::make_shared<TestQuery>(t));

        queries[0]->start(TestQuery::AllocateLease, "A", 8);
        queries[1]->start(TestQuery::AllocateLease, "B", 8);
        DBG_PRINT("--- Check throttling ---");
        ThreadMetricsTester()
            .expectShare(&queries[0]->metrics, 0.5)
            .expectShare(&queries[1]->metrics, 0.5)
            .expectThrottling(2, 0.2, 8, 2, CPULeaseSettings::default_quantum_ns)
            .runAtLeast(0.1)
            .check();
        DBG_PRINT("--- Stop ---");
    }

    t.wait();
}

TEST(SchedulerWorkloadResourceManager, PreemptiveCPUSchedulingThrottlingAndFairness)
{
    ResourceTest t;

    t.query("CREATE RESOURCE cpu (MASTER THREAD, WORKER THREAD)");
    t.query("CREATE WORKLOAD all SETTINGS max_concurrent_threads = 8");
    t.query("CREATE WORKLOAD A IN all SETTINGS max_cpus = 2");
    t.query("CREATE WORKLOAD B IN all");
    t.query("CREATE WORKLOAD C IN all");

    // Make two iterations to check different initial bursts:
    // First iteration starts with full token bucket and the following iterations start with unknown number of tokens in bucket.
    // (Bucket should be empty, but in CI it may be again full, so the test is the same)
    for (int iteration = 0; iteration < 3; ++iteration)
    {
        DBG_PRINT("--- Start #{} ---", iteration);
        std::vector<TestQueryPtr> queries;
        for (int query = 0; query < 3; query++)
            queries.push_back(std::make_shared<TestQuery>(t));

        queries[0]->start(TestQuery::AllocateLease, "A", 8);
        queries[1]->start(TestQuery::AllocateLease, "B", 8);
        queries[2]->start(TestQuery::AllocateLease, "C", 8);
        DBG_PRINT("--- Check throttling and shares ---");
        ThreadMetricsTester()
            .expectThrottling(&queries[0]->metrics, 2, 0.01, 8, 1, CPULeaseSettings::default_quantum_ns, true)
            .expectShare(&queries[1]->metrics, 0.5)
            .expectShare(&queries[2]->metrics, 0.5)
            .runAtLeast(0.1)
            .check();
        DBG_PRINT("--- Stop ---");
    }

    t.wait();
}

struct TestAllocation : public ResourceAllocation
{
public:
    TestAllocation(ResourceLink link, const String & name_, ResourceCost initial_size, std::function<void()> approved_callback_ = {})
        : ResourceAllocation(*link.allocation_queue, name_)
    {
        chassert(link.allocation_queue);
        DBG_PRINT("{}: New allocation, initial size = {}", id, initial_size);
        // Set fields before making the allocation visible to the scheduler thread.
        // No lock needed because the object is not yet visible to other threads.
        real_size = initial_size;
        approved_callback = approved_callback_;
        if (initial_size > 0)
            increase_enqueued = true;
        // After this call, the scheduler thread may call increaseApproved() at any time.
        // Do not hold `mutex` here to respect lock ordering (queue.mutex before allocation.mutex).
        queue.insertAllocation(*this, initial_size);
    }

    ~TestAllocation() override
    {
        {
            std::unique_lock lock(mutex);
            if (removed)
            {
                chassert(allocated_size == 0);
                DBG_PRINT("{}: Destroying removed allocation", id);
                return;
            }
            if (fail_reason)
            {
                DBG_PRINT("{}: Destroying failed allocation", id);
                return;
            }
            real_size = 0;
            DBG_PRINT("{}: Removing allocation... killed = {}", id, kill_reason ? "1" : "0");
        }

        // removeAllocation handles everything on the scheduler thread:
        // cancels any pending increase, prepares decrease to zero.
        queue.removeAllocation(*this);

        {
            std::unique_lock lock(mutex);
            cv.wait(lock, [this]() { return removed || fail_reason; });
            DBG_PRINT("{}: Allocation removed", id);
        }
    }

    void setSize(ResourceCost new_real_size, std::function<void()> approved_callback_ = {})
    {
        ResourceCost pending_increase = 0;
        ResourceCost pending_decrease = 0;
        {
            std::unique_lock lock(mutex);
            DBG_PRINT("{}: Set size from {} to {}", id, real_size, new_real_size);
            real_size = new_real_size;
            approved_callback = approved_callback_;
            if (!fail_reason && real_size > allocated_size && !increase_enqueued)
            {
                DBG_PRINT("{}: Increase allocation by {}", id, real_size - allocated_size);
                chassert(!removed);
                pending_increase = real_size - allocated_size;
                increase_enqueued = true;
            }
            else if (!fail_reason && real_size < allocated_size && !decrease_enqueued)
            {
                DBG_PRINT("{}: Decrease allocation by {}", id, allocated_size - real_size);
                chassert(!removed);
                pending_decrease = allocated_size - real_size;
                decrease_enqueued = true;
            }
            else if (real_size == allocated_size)
            {
                DBG_PRINT("{}: Synced at size {}", id, real_size);
                cv.notify_all();
            }
        }

        // Called outside mutex to avoid lock-order-inversion with AllocationQueue::mutex.
        if (pending_increase > 0)
            queue.increaseAllocation(*this, pending_increase, /*non_evicting=*/false);
        else if (pending_decrease > 0)
            queue.decreaseAllocation(*this, pending_decrease);
    }

    void waitSync()
    {
        while (true)
        {
            ResourceCost pending_increase = 0;
            ResourceCost pending_decrease = 0;
            {
                std::unique_lock lock(mutex);
                cv.wait(lock, [this] { return fail_reason || (!increase_enqueued && !decrease_enqueued); });
                if (fail_reason)
                    std::rethrow_exception(fail_reason);
                if (real_size == allocated_size)
                {
                    DBG_PRINT("{}: Waiting done. size = {}", id, allocated_size);
                    return;
                }
                // Re-enqueue to converge real_size and allocated_size
                if (real_size > allocated_size)
                {
                    pending_increase = real_size - allocated_size;
                    increase_enqueued = true;
                }
                else
                {
                    pending_decrease = allocated_size - real_size;
                    decrease_enqueued = true;
                }
            }

            if (pending_increase > 0)
                queue.increaseAllocation(*this, pending_increase, /*non_evicting=*/false);
            else if (pending_decrease > 0)
                queue.decreaseAllocation(*this, pending_decrease);
        }
    }

    void waitKilled()
    {
        std::unique_lock lock(mutex);
        cv.wait(lock, [this] { return kill_reason; });
        DBG_PRINT("{}: Waiting killed done. size = {}. failed = {}. killed = {}", id, allocated_size, fail_reason ? "1" : "0", kill_reason ? "1" : "0");
        ASSERT_EQ(kill_reason != nullptr, true);
    }

    void throwReason()
    {
        std::unique_lock lock(mutex);
        if (fail_reason)
            std::rethrow_exception(fail_reason);
        if (kill_reason)
            std::rethrow_exception(kill_reason);
    }

    void assertIncreaseEnqueued()
    {
        std::unique_lock lock(mutex);
        ASSERT_EQ(increase_enqueued, true);
    }

    /// Reports the absolute reclaimable total to the scheduler (advisory). Called outside `mutex` to
    /// respect lock ordering with AllocationQueue::mutex.
    void reportReclaimable(ResourceCost total)
    {
        queue.setReclaimable(*this, total);
    }

    void finishSpill(ResourceCost settled_bytes, ResourceCost total)
    {
        queue.finishSpill(*this, settled_bytes, total);
    }

    void waitSpilled(size_t n = 1)
    {
        std::unique_lock lock(mutex);
        cv.wait(lock, [&] { return spills >= n; });
    }

    size_t spillCount()
    {
        std::unique_lock lock(mutex);
        return spills;
    }

    ResourceCost lastSpillAtLeast()
    {
        std::unique_lock lock(mutex);
        return last_spill_at_least;
    }

private: // interaction with the scheduler thread
    void killAllocation(const std::exception_ptr & reason) override
    {
        std::unique_lock lock(mutex);
        DBG_PRINT("{}: Kill allocation at size = {}", id, allocated_size);
        kill_reason = reason;
        cv.notify_all();
    }

    void spillAllocation(ResourceCost additional_bytes) override
    {
        std::unique_lock lock(mutex);
        EXPECT_GT(additional_bytes, 0);
        ++spills;
        last_spill_at_least = additional_bytes;
        cv.notify_all();
    }

    void increaseApproved(const IncreaseRequest & increase) override
    {
        std::unique_lock lock(mutex);
        allocated_size += increase.size;
        increase_enqueued = false;
        DBG_PRINT("{}: Approved increase by {}. size = {}", id, increase.size, allocated_size);
        cv.notify_all();
        if (auto callback = std::exchange(approved_callback, {}))
            callback();
    }

    void decreaseApproved(const DecreaseRequest & decrease) override
    {
        std::unique_lock lock(mutex);
        chassert(allocated_size >= decrease.size);
        allocated_size -= decrease.size;
        decrease_enqueued = false;
        if (decrease.removing_allocation)
            removed = true;
        DBG_PRINT("{}: Approved decrease by {}. size = {}", id, decrease.size, allocated_size);
        cv.notify_all();
        if (auto callback = std::exchange(approved_callback, {}))
            callback();
    }

    void allocationFailed(const std::exception_ptr & reason) override
    {
        std::unique_lock lock(mutex);
        DBG_PRINT("{}: Allocation failed", id);
        fail_reason = reason;
        removed = true;
        allocated_size = 0;
        cv.notify_all(); // notify dtor (e.g. for removal of pending allocation or queue purge)
    }

    /// Protects all the fields in this allocation that may be accessed from the scheduler thread.
    /// Lock ordering: AllocationQueue::mutex -> TestAllocation::mutex.
    std::mutex mutex;
    std::condition_variable cv;

    std::function<void()> approved_callback;

    std::exception_ptr kill_reason;
    std::exception_ptr fail_reason;
    bool increase_enqueued = false;
    bool decrease_enqueued = false;
    bool removed = false;
    size_t spills = 0; // number of spillAllocation() signals received
    ResourceCost last_spill_at_least = 0; // argument of the last spillAllocation() signal
    ResourceCost allocated_size = 0; // equals ResourceAllocation::allocated, which is private and controlled by the scheduler
    ResourceCost real_size = 0; // real size of the resource used by the allocation
};

static constexpr ResourceCost SKIP = -1;

template <size_t count>
struct TestAllocationArray
{
    ResourceTest & t;
    String resource = "memory";

    std::array<std::optional<TestAllocation>, count> allocations;
    std::array<ResourceLink, count> links;
    std::array<String, count> ids;
    std::vector<ClassifierPtr> classifiers;

    std::mutex mutex;
    String approve_order;
    bool save_ids = false;
    bool save_mem = true;

    explicit TestAllocationArray(ResourceTest & t_)
        : t(t_)
    {}

    TestAllocationArray & saveIds(bool value = true)
    {
        std::unique_lock lock(mutex);
        save_ids = value;
        return *this;
    }

    TestAllocationArray & saveMem(bool value = true)
    {
        std::unique_lock lock(mutex);
        save_mem = value;
        return *this;
    }

    void onApprove(size_t i, ResourceCost mem)
    {
        std::unique_lock lock(mutex);
        if (!approve_order.empty())
            approve_order += " ";
        if (save_ids)
            approve_order += ids[i];
        if (save_mem)
            approve_order += std::to_string(mem);
    }

    TestAllocationArray & setWorkload(const String & workload, const std::vector<size_t> & indexes)
    {
        ClassifierPtr c = t.manager->acquire(workload);
        ResourceLink link = c->get(resource);
        for (size_t idx : indexes)
        {
            chassert(!links[idx]);
            links[idx] = link;
            ids[idx] = fmt::format("{}{}", static_cast<char>(std::toupper(workload[0])), idx);
        }
        classifiers.push_back(c);
        return *this;
    }

    TestAllocationArray & setWorkloads(const std::array<String, count> & workloads)
    {
        for (size_t i = 0; i < count; i++)
        {
            const String & workload = workloads[i];
            ClassifierPtr c = t.manager->acquire(workload);
            ResourceLink link = c->get(resource);
            classifiers.push_back(c);
            chassert(!links[i]);
            links[i] = link;
            ids[i] = fmt::format("{}{}", static_cast<char>(std::toupper(workload[0])), i);
        }
        return *this;
    }

    void insert(ResourceLink & link, const std::array<ResourceCost, count> & sizes)
    {
        // We run in the scheduler thread to emulate requests coming in specific order while delaying their processing
        t.executeFromScheduler(resource, [&]
        {
            for (size_t i = 0; i < count; i++)
            {
                ResourceCost mem = sizes[i];
                if (mem == SKIP)
                    continue;
                chassert(!links[i]);
                links[i] = link;
                ids[i] = fmt::format("A{}", i);
                allocations[i].emplace(links[i], ids[i], mem, [this, i, mem] { onApprove(i, mem); });
            }
        });
    }

    void insert(const std::array<ResourceCost, count> & sizes)
    {
        // We run in the scheduler thread to emulate requests coming in specific order while delaying their processing
        t.executeFromScheduler(resource, [&]
        {
            for (size_t i = 0; i < count; i++)
            {
                ResourceCost mem = sizes[i];
                if (mem == SKIP)
                    continue;
                chassert(links[i]);
                allocations[i].emplace(links[i], ids[i], mem, [this, i, mem] { onApprove(i, mem); });
            }
        });
    }

    void insertSequential(ResourceLink & link, const std::array<ResourceCost, count> & sizes)
    {
        for (size_t i = 0; i < count; i++)
        {
            ResourceCost mem = sizes[i];
            if (mem == SKIP)
                continue;
            chassert(!links[i]);
            links[i] = link;
            ids[i] = fmt::format("A{}", i);
            allocations[i].emplace(links[i], ids[i], mem);
            allocations[i]->waitSync();
        }
    }

    void insertSequential(const std::array<ResourceCost, count> & sizes)
    {
        for (size_t i = 0; i < count; i++)
        {
            ResourceCost mem = sizes[i];
            if (mem == SKIP)
                continue;
            chassert(links[i]);
            allocations[i].emplace(links[i], ids[i], mem);
            allocations[i]->waitSync();
        }
    }

    void setSize(const std::array<ResourceCost, count> & sizes)
    {
        // We run in the scheduler thread to emulate requests coming in specific order while delaying their processing
        t.executeFromScheduler("memory", [&]
        {
            for (size_t i = 0; i < count; i++)
            {
                ResourceCost mem = sizes[i];
                if (mem == SKIP)
                    continue;
                if (allocations[i])
                    allocations[i]->setSize(mem, [this, i, mem] { onApprove(i, mem); });
                else
                {
                    chassert(links[i]);
                    allocations[i].emplace(links[i], ids[i], mem, [this, i, mem] { onApprove(i, mem); });
                }
            }
        });
    }

    void assertApproveOrder(const String & expected_order)
    {
        for (auto & alloc : allocations)
            alloc->waitSync();

        std::unique_lock lock(mutex);
        ASSERT_EQ(approve_order, expected_order);
        approve_order.clear();
    }
};

// ---------- AllocationQueue ---------- //

TEST(SchedulerWorkloadResourceManager, MemoryReservationIncreaseDecrease)
{
    ResourceTest t;

    t.query("CREATE RESOURCE memory (MEMORY RESERVATION)");
    t.query("CREATE WORKLOAD all SETTINGS max_memory = '1Ti'");

    ClassifierPtr c = t.manager->acquire("all");

    for (int i = 0; i < 3; i++)
    {
        ResourceLink link = c->get("memory");
        TestAllocation a1(link, "A1", 10);
        TestAllocation a2(link, "A2", 20);
        TestAllocation a3(link, "A3", 30);

        a1.waitSync();
        a2.waitSync();
        a3.waitSync();

        a1.setSize(20);
        a2.setSize(30);
        a3.setSize(10);

        a1.waitSync();
        a2.waitSync();
        a3.waitSync();
    }
}

// Same as `WorkloadNamedLikeInternalNode` for a space-shared resource: siblings with equal precedence are joined by `p<precedence>_fair`
TEST(SchedulerWorkloadResourceManager, WorkloadNamedLikeInternalNodeMemoryReservation)
{
    ResourceTest t;

    t.query("CREATE RESOURCE memory (MEMORY RESERVATION)");

    // The internal fair node is created after the workload with the same name
    t.query("CREATE WORKLOAD x SETTINGS max_memory = '1Ti'");
    t.query("CREATE WORKLOAD p1_fair IN x");
    t.query("CREATE WORKLOAD a IN x SETTINGS precedence = 1");
    t.query("CREATE WORKLOAD b IN x SETTINGS precedence = 1");

    // The internal fair node is created before the workload with the same name
    t.query("CREATE WORKLOAD y SETTINGS max_memory = '1Ti'");
    t.query("CREATE WORKLOAD c IN y SETTINGS precedence = 2");
    t.query("CREATE WORKLOAD d IN y SETTINGS precedence = 2");
    t.query("CREATE WORKLOAD p2_fair IN y");

    auto allocate = [&] (const String & workload)
    {
        ClassifierPtr classifier = t.manager->acquire(workload);
        TestAllocation allocation(classifier->get("memory"), workload, 10);
        allocation.waitSync();
    };

    for (const String & workload : {"p1_fair", "a", "b", "c", "d", "p2_fair"})
        allocate(workload);

    t.query("DROP WORKLOAD a");
    t.query("DROP WORKLOAD p2_fair");
    for (const String & workload : {"p1_fair", "b", "c", "d"})
        allocate(workload);
}

// A query keeps its classifier while a resource it uses is dropped and recreated with another cost unit.
// The classifier must not hand out the old link: the consumers of the new resource expect the new unit.
TEST(SchedulerWorkloadResourceManager, RecreateResourceMemoryToIO)
{
    ResourceTest t;

    t.query("CREATE RESOURCE r (MEMORY RESERVATION)");
    t.query("CREATE WORKLOAD all SETTINGS max_memory = '1Ti'");

    ClassifierPtr c = t.manager->acquire("all");
    EXPECT_NE(c->get("r").allocation_queue, nullptr);
    EXPECT_EQ(c->get("r").unit, CostUnit::MemoryByte);

    t.query("DROP RESOURCE r");
    t.query("CREATE RESOURCE r (READ DISK d, WRITE DISK d)");

    EXPECT_FALSE(c->has("r"));
    ResourceLink link = c->get("r");
    EXPECT_FALSE(link);
    {
        ResourceGuard guard(ResourceGuard::Metrics::getIORead(), link);
        guard.consume(1);
    }

    ClassifierPtr c_new = t.manager->acquire("all");
    EXPECT_NE(c_new->get("r").queue, nullptr);
    EXPECT_EQ(c_new->get("r").unit, CostUnit::IOByte);
    ResourceGuard guard(ResourceGuard::Metrics::getIORead(), c_new->get("r"));
}

// Consumers check the cost unit of a link: a time-shared link of another unit (e.g. `QUERY` used for IO) must not be scheduled
TEST(SchedulerWorkloadResourceManager, LinkCarriesCostUnit)
{
    ResourceTest t;

    t.query("CREATE RESOURCE io (READ DISK d, WRITE DISK d)");
    t.query("CREATE RESOURCE cpu (MASTER THREAD, WORKER THREAD)");
    t.query("CREATE RESOURCE query (QUERY)");
    t.query("CREATE RESOURCE memory (MEMORY RESERVATION)");
    t.query("CREATE WORKLOAD all");

    ClassifierPtr c = t.manager->acquire("all");
    EXPECT_EQ(c->get("io").unit, CostUnit::IOByte);
    EXPECT_EQ(c->get("cpu").unit, CostUnit::CPUNanosecond);
    EXPECT_EQ(c->get("query").unit, CostUnit::QuerySlot);
    EXPECT_EQ(c->get("memory").unit, CostUnit::MemoryByte);
    EXPECT_FALSE(c->get("unknown").unit.has_value());
}

TEST(SchedulerWorkloadResourceManager, RecreateResourceIOToMemory)
{
    ResourceTest t;

    t.query("CREATE RESOURCE r (READ DISK d, WRITE DISK d)");
    t.query("CREATE WORKLOAD all SETTINGS max_io_requests = 1");

    ClassifierSettings settings;
    settings.throw_on_unknown_workload = true;
    ClassifierPtr c = t.manager->acquire("all", settings);
    EXPECT_NE(c->get("r").queue, nullptr);

    // A request granted before the drop is finished on the old resource
    std::optional<ResourceGuard> in_flight;
    in_flight.emplace(ResourceGuard::Metrics::getIORead(), c->get("r"));

    t.query("DROP RESOURCE r");
    t.query("CREATE RESOURCE r (MEMORY RESERVATION)");

    // Unlimited, not an error: the workload existed when the classifier was acquired
    ResourceLink link;
    EXPECT_NO_THROW(link = c->get("r"));
    EXPECT_FALSE(link);
    in_flight.reset();

    ClassifierPtr c_new = t.manager->acquire("all", settings);
    EXPECT_NE(c_new->get("r").allocation_queue, nullptr);
}

// A link to a space-shared resource is not scheduled by `ResourceGuard`, which needs a time-shared queue
TEST(SchedulerWorkloadResourceManager, ResourceGuardIgnoresSpaceSharedLink)
{
    ResourceTest t;

    t.query("CREATE RESOURCE memory (MEMORY RESERVATION)");
    t.query("CREATE WORKLOAD all SETTINGS max_memory = '1Ti'");

    ClassifierPtr c = t.manager->acquire("all");
    ResourceGuard guard(ResourceGuard::Metrics::getIORead(), c->get("memory"));
    EXPECT_FALSE(guard.link);
}

// Multiple root workloads on a space-shared resource (MEMORY RESERVATION). Each parentless workload
// becomes a child of the resource's implicit anonymous root workload (the scheduler's single child)
// and enforces its own limit independently.
TEST(SchedulerWorkloadResourceManager, MultipleRootsMemoryReservation)
{
    ResourceTest t;

    t.query("CREATE RESOURCE memory (MEMORY RESERVATION)");
    t.query("CREATE WORKLOAD root_a SETTINGS max_memory = 100");
    t.query("CREATE WORKLOAD root_b SETTINGS max_memory = 100");

    ClassifierPtr c_a = t.manager->acquire("root_a");
    ClassifierPtr c_b = t.manager->acquire("root_b");

    for (int i = 0; i < 3; i++)
    {
        ResourceLink link_a = c_a->get("memory");
        ResourceLink link_b = c_b->get("memory");

        // Both trees allocate and resize concurrently within their own per-root limits.
        TestAllocation a(link_a, "A", 80);
        TestAllocation b(link_b, "B", 80);
        a.waitSync();
        b.waitSync();

        a.setSize(20);
        b.setSize(60);
        a.waitSync();
        b.waitSync();
    }
}

static bool hasSchedulerNode(ResourceTest & t, const String & resource, const String & path)
{
    bool seen = false;
    t.manager->forEachNode([&](const String & r, const String & p, ISchedulerNode *)
    {
        if (r == resource && p == path)
            seen = true;
    });
    return seen;
}

// A configuration resource shadows a SQL resource claiming the same role: the whole SQL resource is
// hidden in one transaction, and it becomes visible again when the configuration drops its resource.
TEST(SchedulerWorkloadResourceManager, ShadowingByRole)
{
    ResourceTest t;
    std::vector<std::vector<IWorkloadEntityStorage::Event>> transactions;
    scope_guard subscription = t.storage.getAllEntitiesAndSubscribe(
        [&] (const std::vector<IWorkloadEntityStorage::Event> & tx) { transactions.push_back(tx); });

    t.query("CREATE RESOURCE sql_cpu (MASTER THREAD, WORKER THREAD)");

    size_t count = transactions.size();
    t.loadConfig("CREATE RESOURCE cfg_cpu (MASTER THREAD)");
    ASSERT_EQ(transactions.size(), count + 1);
    EXPECT_EQ(transactions.back().size(), 2); // drop `sql_cpu` and create `cfg_cpu`

    EXPECT_FALSE(t.storage.has(RESOURCE, "sql_cpu"));
    EXPECT_FALSE(t.manager->hasResource("sql_cpu"));
    EXPECT_TRUE(t.manager->hasResource("cfg_cpu"));
    EXPECT_EQ(t.storage.getEntitySource(RESOURCE, "cfg_cpu"), "configuration");
    EXPECT_EQ(t.storage.getEntitySource(RESOURCE, "sql_cpu"), "");
    // Shadowing hides the whole entity: WORKER THREAD is not served by `sql_cpu` either
    EXPECT_EQ(t.storage.getMasterThreadResourceName(), "cfg_cpu");
    EXPECT_EQ(t.storage.getWorkerThreadResourceName(), "");

    // The shadowed entity stays stored and returns once the configuration drops its resource
    count = transactions.size();
    t.loadConfig("");
    ASSERT_EQ(transactions.size(), count + 1);
    EXPECT_TRUE(t.manager->hasResource("sql_cpu"));
    EXPECT_FALSE(t.manager->hasResource("cfg_cpu"));
    EXPECT_EQ(t.storage.getMasterThreadResourceName(), "sql_cpu");
    EXPECT_EQ(t.storage.getWorkerThreadResourceName(), "sql_cpu");

    // A shadowed entity can be dropped
    t.loadConfig("CREATE RESOURCE cfg_cpu (MASTER THREAD)");
    t.query("DROP RESOURCE sql_cpu");
    t.loadConfig("");
    EXPECT_FALSE(t.storage.has(RESOURCE, "sql_cpu"));
    EXPECT_EQ(t.storage.getMasterThreadResourceName(), "");

    // An unchanged reload produces no transaction
    count = transactions.size();
    t.loadConfig("");
    EXPECT_EQ(transactions.size(), count);
}

// A configuration entity shadows a SQL entity of the same kind and name, even of another cost unit.
TEST(SchedulerWorkloadResourceManager, ShadowingByName)
{
    ResourceTest t;

    t.query("CREATE RESOURCE res (READ DISK d1)");
    t.query("CREATE RESOURCE slots (QUERY)");
    t.loadConfig("CREATE RESOURCE res (WRITE DISK d2); CREATE RESOURCE slots (MEMORY RESERVATION)");

    EXPECT_EQ(t.storage.getEntitySource(RESOURCE, "res"), "configuration");
    EXPECT_EQ(typeid_cast<ASTCreateResourceQuery *>(t.storage.get(RESOURCE, "res").get())->operations.front().mode, ResourceAccessMode::DiskWrite);
    EXPECT_TRUE(t.manager->hasResource("slots"));
    EXPECT_EQ(t.storage.getQueryResourceName(), "");
    EXPECT_EQ(t.storage.getMemoryReservationResourceName(), "slots");

    t.loadConfig("");
    EXPECT_EQ(t.storage.getEntitySource(RESOURCE, "res"), "sql");
    EXPECT_EQ(typeid_cast<ASTCreateResourceQuery *>(t.storage.get(RESOURCE, "res").get())->operations.front().mode, ResourceAccessMode::DiskRead);
    EXPECT_TRUE(t.manager->hasResource("slots"));
    EXPECT_EQ(t.storage.getQueryResourceName(), "slots");
    EXPECT_EQ(t.storage.getMemoryReservationResourceName(), "");

    // An entity shadowed by name can be dropped, even while a configuration workload references the shadowing one
    t.loadConfig("CREATE RESOURCE res (WRITE DISK d2); CREATE WORKLOAD cfg SETTINGS max_io_requests = 1 FOR res");
    t.query("DROP RESOURCE res");
    EXPECT_EQ(t.storage.getEntitySource(RESOURCE, "res"), "configuration");
    EXPECT_THROW(t.query("DROP RESOURCE res"), DB::Exception); // only the configuration resource is left
    t.loadConfig("");
    EXPECT_FALSE(t.storage.has(RESOURCE, "res"));
}

// The children of a shadowed workload attach to the inherited workload of the same name. The configuration may drop
// it: the children attach to the own workload again.
TEST(SchedulerWorkloadResourceManager, ShadowedParentKeepsChildren)
{
    ResourceTest t;

    t.query("CREATE RESOURCE io (WRITE DISK d, READ DISK d)");
    t.query("CREATE WORKLOAD p");
    t.query("CREATE WORKLOAD c IN p");

    t.loadConfig("CREATE WORKLOAD p SETTINGS weight = 2");
    EXPECT_EQ(t.storage.getEntitySource(WORKLOAD, "p"), "configuration");
    EXPECT_EQ(t.storage.getEntitySource(WORKLOAD, "c"), "sql");
    EXPECT_TRUE(t.manager->acquire("c")->has("io"));

    EXPECT_NO_THROW(t.loadConfig(""));
    EXPECT_EQ(t.storage.getEntitySource(WORKLOAD, "p"), "sql");
    EXPECT_TRUE(t.manager->acquire("c")->has("io"));

    // The cycle check walks the shadowed workload too, as it becomes visible again once the inherited one goes away
    t.query("CREATE WORKLOAD a");
    t.query("CREATE WORKLOAD b IN a");
    t.loadConfig("CREATE WORKLOAD b");
    EXPECT_THROW(t.query("CREATE OR REPLACE WORKLOAD a IN b"), DB::Exception);
    t.loadConfig("");
    EXPECT_EQ(t.storage.getEntitySource(WORKLOAD, "b"), "sql");
}

// A workload and a resource may have the same name, in one layer and across layers.
TEST(SchedulerWorkloadResourceManager, WorkloadAndResourceWithSameName)
{
    ResourceTest t;
    t.setImplicitEntities({.implicit_default_workload = true});

    t.query("CREATE RESOURCE x (WRITE DISK d, READ DISK d)");
    t.query("CREATE WORKLOAD x SETTINGS max_io_requests = 1 FOR x");
    t.loadConfig("CREATE WORKLOAD io; CREATE RESOURCE all (READ DISK d2)");
    t.query("CREATE RESOURCE io (READ DISK d3)");
    t.query("CREATE WORKLOAD all IN io SETTINGS max_io_requests = 2 FOR all");
    t.query("CREATE RESOURCE default (READ DISK d4)");

    // As `system.workloads` and `system.resources` see them
    std::map<WorkloadEntityKey, String> sources;
    for (const auto & [key, entity] : t.storage.getAllEntities())
        sources[key] = t.storage.getEntitySource(key.type, key.name);
    std::map<WorkloadEntityKey, String> expected{
        {{WORKLOAD, "x"}, "sql"}, {{RESOURCE, "x"}, "sql"},
        {{WORKLOAD, "io"}, "configuration"}, {{RESOURCE, "io"}, "sql"},
        {{WORKLOAD, "all"}, "sql"}, {{RESOURCE, "all"}, "configuration"},
        {{WORKLOAD, "default"}, "implicit"}, {{RESOURCE, "default"}, "sql"},
        {{WORKLOAD, ""}, "implicit"}};
    EXPECT_EQ(sources, expected);

    for (const char * name : {"x", "io", "all", "default"})
        EXPECT_TRUE(t.manager->hasResource(name)) << name;
    EXPECT_TRUE(t.manager->acquire("x")->has("x"));
    EXPECT_TRUE(t.manager->acquire("all")->has("all"));
    EXPECT_TRUE(t.manager->acquire("default")->has("default"));

    // Statements address one kind only
    EXPECT_THROW(t.query("CREATE RESOURCE x (READ DISK d)"), DB::Exception);
    EXPECT_THROW(t.query("DROP RESOURCE x"), DB::Exception); // referenced by the workload `x`
    t.query("DROP WORKLOAD x");
    EXPECT_TRUE(t.storage.has(RESOURCE, "x"));
    t.query("DROP RESOURCE x");
    t.query("DROP RESOURCE io");
    EXPECT_TRUE(t.storage.has(WORKLOAD, "io"));
    EXPECT_FALSE(t.storage.has(RESOURCE, "io"));

    // The configuration may define both kinds with one name as well
    t.loadConfig("CREATE WORKLOAD io; CREATE RESOURCE all (READ DISK d2); CREATE WORKLOAD z; CREATE RESOURCE z (QUERY)");
    EXPECT_TRUE(t.storage.has(WORKLOAD, "z"));
    EXPECT_TRUE(t.storage.has(RESOURCE, "z"));
}

// Conflicts are rejected: two entities of one layer claiming one role, and a SQL statement claiming a
// role or the key of an inherited entity.
TEST(SchedulerWorkloadResourceManager, ShadowingConflictsThrow)
{
    ResourceTest t;

    t.loadConfig("CREATE RESOURCE cfg_memory (MEMORY RESERVATION)");
    EXPECT_THROW(t.query("CREATE RESOURCE memory (MEMORY RESERVATION)"), DB::Exception);
    EXPECT_THROW(t.query("CREATE RESOURCE cfg_memory (QUERY)"), DB::Exception);
    EXPECT_THROW(t.query("CREATE OR REPLACE RESOURCE cfg_memory (MEMORY RESERVATION)"), DB::Exception);
    EXPECT_EQ(t.storage.getEntitySource(RESOURCE, "cfg_memory"), "configuration");

    t.query("CREATE RESOURCE sql_query (QUERY)");
    EXPECT_THROW(t.query("CREATE RESOURCE other_query (QUERY)"), DB::Exception);
}

// User entities cannot take reserved names: statements and loads reject the names of implicit resources, and SQL
// cannot produce the empty name of the root workload, as an empty identifier is not parsed.
TEST(SchedulerWorkloadResourceManager, ReservedEntityNamesRejected)
{
    ResourceTest t;
    EXPECT_ANY_THROW(t.query("CREATE RESOURCE __server_cpu__ (MASTER THREAD, WORKER THREAD)"));
    EXPECT_ANY_THROW(t.query("CREATE WORKLOAD __server_memory__"));
    EXPECT_THROW(t.sql_storage->loadFromString("CREATE RESOURCE __server_memory__ (MEMORY RESERVATION); CREATE RESOURCE io (READ DISK d)"), DB::Exception);
    EXPECT_FALSE(t.storage.has(RESOURCE, "io"));

    for (const char * query : {"CREATE WORKLOAD ``", "CREATE WORKLOAD \"\"", "CREATE WORKLOAD x IN ``", "DROP WORKLOAD ``",
        "CREATE WORKLOAD x SETTINGS max_io_requests = 1 FOR ``", "CREATE RESOURCE `` (READ DISK d)", "DROP RESOURCE ``"})
    {
        try
        {
            t.query(query);
            ADD_FAILURE() << "No exception for: " << query;
        }
        catch (const DB::Exception & e)
        {
            // `executeWorkloadEntityQuery` throws it when no parser accepts the query
            EXPECT_EQ(e.code(), ErrorCodes::SYNTAX_ERROR) << query << ": " << e.message();
        }
    }

    // The storage rejects the empty name as well
    EXPECT_THROW(t.storage.storeEntity(nullptr, WORKLOAD, "", make_intrusive<ASTCreateWorkloadQuery>(), true, false, {}), DB::Exception);
    EXPECT_EQ(t.storage.getEntitySource(WORKLOAD, ""), "implicit");
}

// Persisted entities cannot reference implicit entities: they live in an outer layer. Implicit entities cannot be
// dropped, even while shadowed.
TEST(SchedulerWorkloadResourceManager, ImplicitEntitiesCannotBeReferenced)
{
    ResourceTest t;
    t.setImplicitEntities({.respect_cpu_limit = true, .implicit_default_workload = true, .cpu_slots = 4});
    ASSERT_TRUE(t.storage.has(WORKLOAD, "default"));
    ASSERT_TRUE(t.storage.has(RESOURCE, String(IMPLICIT_CPU_RESOURCE_NAME)));

    EXPECT_ANY_THROW(t.query("CREATE WORKLOAD x IN default"));
    EXPECT_ANY_THROW(t.query("CREATE WORKLOAD x SETTINGS max_concurrent_threads = 1 FOR __server_cpu__"));

    // Implicit entities cannot be dropped, the error names the server setting
    auto expect_drop_error = [&](const String & query, const String & setting)
    {
        try
        {
            t.query(query);
            ADD_FAILURE() << "No exception for: " << query;
        }
        catch (const DB::Exception & e)
        {
            EXPECT_NE(e.message().find(setting), String::npos) << e.message();
        }
    };
    expect_drop_error("DROP WORKLOAD default", "implicit_default_workload");
    expect_drop_error("DROP RESOURCE __server_cpu__", "workloads_respect_server_cpu_limit");
    EXPECT_TRUE(t.storage.has(WORKLOAD, "default"));

    // A shadowed implicit resource cannot be dropped either
    t.query("CREATE RESOURCE cpu (MASTER THREAD, WORKER THREAD)");
    ASSERT_FALSE(t.storage.has(RESOURCE, String(IMPLICIT_CPU_RESOURCE_NAME)));
    expect_drop_error("DROP RESOURCE __server_cpu__", "workloads_respect_server_cpu_limit");
    t.query("DROP RESOURCE cpu");
    EXPECT_EQ(t.storage.getEntitySource(RESOURCE, String(IMPLICIT_CPU_RESOURCE_NAME)), "implicit");

    // A resource `default` is not the implicit workload
    t.query("CREATE RESOURCE default (READ DISK d)");
    expect_drop_error("DROP WORKLOAD default", "implicit_default_workload");
    t.query("DROP RESOURCE default");

    // Once the setting is off, the name is just absent
    t.setImplicitEntities({});
    EXPECT_THROW(t.query("DROP RESOURCE __server_cpu__"), DB::Exception);
    t.query("DROP RESOURCE IF EXISTS __server_cpu__");
}

/// Whether the manager has a scheduler node of workload `child` below a node of workload `parent`
static bool hasWorkloadNodeUnder(ResourceTest & t, const String & resource, const String & parent, const String & child)
{
    bool seen = false;
    t.manager->forEachNode([&](const String & r, const String & path, ISchedulerNode *)
    {
        auto parent_pos = path.find("/" + parent + "/");
        if (r == resource && parent_pos != String::npos && path.find("/" + child, parent_pos + parent.size() + 1) != String::npos)
            seen = true;
    });
    return seen;
}

// Moving workloads so that a parent becomes a child is applied in an order that keeps the hierarchy acyclic, both
// within one layer and when the configuration shadows a SQL hierarchy.
TEST(SchedulerWorkloadResourceManager, ReversedHierarchyIsApplied)
{
    ResourceTest t;
    t.query("CREATE RESOURCE memory (MEMORY RESERVATION)");
    t.query("CREATE WORKLOAD a");
    t.query("CREATE WORKLOAD b IN a");

    t.loadConfig("CREATE WORKLOAD b; CREATE WORKLOAD a IN b");
    EXPECT_TRUE(hasWorkloadNodeUnder(t, "memory", "b", "a"));

    t.loadConfig("CREATE WORKLOAD a; CREATE WORKLOAD b IN a");
    EXPECT_TRUE(hasWorkloadNodeUnder(t, "memory", "a", "b"));
    t.loadConfig("CREATE WORKLOAD b; CREATE WORKLOAD a IN b");
    EXPECT_TRUE(hasWorkloadNodeUnder(t, "memory", "b", "a"));

    // An unchanged workload between the moved ones
    t.loadConfig("CREATE WORKLOAD a; CREATE WORKLOAD b IN a; CREATE WORKLOAD c IN b");
    t.loadConfig("CREATE WORKLOAD b; CREATE WORKLOAD c IN b; CREATE WORKLOAD a IN c");
    EXPECT_TRUE(hasWorkloadNodeUnder(t, "memory", "c", "a"));

    // The same transaction recreates a resource referenced by the moved workloads (the cost unit changes)
    ResourceTest u;
    u.query("CREATE RESOURCE r (MEMORY RESERVATION)");
    u.query("CREATE WORKLOAD a SETTINGS weight = 1 FOR r");
    u.query("CREATE WORKLOAD c SETTINGS weight = 1 FOR r");
    u.query("CREATE WORKLOAD b IN c SETTINGS weight = 1 FOR r");
    u.loadConfig("CREATE RESOURCE r (QUERY); CREATE WORKLOAD b SETTINGS weight = 1 FOR r;"
        " CREATE WORKLOAD a IN b SETTINGS weight = 1 FOR r; CREATE WORKLOAD c IN b SETTINGS weight = 1 FOR r");
    EXPECT_TRUE(hasWorkloadNodeUnder(u, "r", "b", "a"));
    EXPECT_TRUE(hasWorkloadNodeUnder(u, "r", "b", "c"));

    // The same transaction drops a resource that the moved workloads still name in `FOR`, hidden by a role claim
    ResourceTest v;
    v.query("CREATE RESOURCE r (MEMORY RESERVATION)");
    v.query("CREATE WORKLOAD b SETTINGS weight = 1 FOR r");
    v.query("CREATE WORKLOAD c IN b SETTINGS weight = 1 FOR r");
    v.loadConfig("CREATE RESOURCE r (MEMORY RESERVATION); CREATE WORKLOAD c SETTINGS weight = 1 FOR r;"
        " CREATE WORKLOAD b IN c SETTINGS weight = 1 FOR r");
    v.loadConfig("CREATE RESOURCE s (MEMORY RESERVATION)");
    EXPECT_FALSE(v.manager->hasResource("r"));
    EXPECT_TRUE(hasWorkloadNodeUnder(v, "s", "b", "c"));
}

// A load (configuration, Keeper, disk) rejects conflicts and broken references as a whole and keeps the previous
// entities. A persisted load resolves references against its own entities and the configuration.
TEST(SchedulerWorkloadResourceManager, LoadRejectsConflictsAndBrokenReferences)
{
    ResourceTest t;
    t.loadConfig("CREATE WORKLOAD cfg_parent; CREATE RESOURCE cfg_io (READ DISK d)");
    t.sql_storage->loadFromString("CREATE RESOURCE io (READ DISK d); CREATE WORKLOAD w IN cfg_parent SETTINGS max_io_requests = 1 FOR cfg_io");
    const WorkloadEntities entities = t.storage.getAllEntities();

    for (const char * data : {
        "CREATE RESOURCE s2 (MASTER THREAD); CREATE RESOURCE s1 (MASTER THREAD, WORKER THREAD)",
        "CREATE RESOURCE y (READ DISK d); CREATE RESOURCE y (WRITE DISK d)",
        "CREATE WORKLOAD w; CREATE WORKLOAD w SETTINGS weight = 2",
        "CREATE WORKLOAD sql_child IN missing",
        "CREATE RESOURCE sql_parent (MASTER THREAD); CREATE WORKLOAD sql_child IN sql_parent",
        "CREATE WORKLOAD a IN b; CREATE WORKLOAD b IN a",
        "CREATE WORKLOAD c IN a; CREATE WORKLOAD a IN b; CREATE WORKLOAD b IN c; CREATE WORKLOAD d IN a",
        "CREATE WORKLOAD self IN self",
        "CREATE RESOURCE io (MEMORY RESERVATION)"})
    {
        EXPECT_THROW(t.sql_storage->loadFromString(data), DB::Exception) << data;
        EXPECT_TRUE(t.storage.getAllEntities() == entities) << data;
    }

    EXPECT_NO_THROW(t.sql_storage->loadFromString("CREATE WORKLOAD x IN cfg_parent; CREATE WORKLOAD y IN x"));
    EXPECT_FALSE(t.storage.has(WORKLOAD, "w"));
    EXPECT_TRUE(hasWorkloadNodeUnder(t, "cfg_io", "cfg_parent", "x"));

    // A deep chain is checked in linear time
    String chain = "CREATE WORKLOAD w0;";
    for (size_t i = 1; i < 2000; ++i)
        chain += fmt::format(" CREATE WORKLOAD w{} IN w{};", i, i - 1);
    EXPECT_NO_THROW(t.sql_storage->loadFromString(chain));
    EXPECT_TRUE(t.storage.has(WORKLOAD, "w1999"));
}

// A configuration workload references only configuration entities: neither a SQL nor an implicit workload can be its
// parent, and a `FOR` clause cannot name a SQL resource. A reload must not drop a workload it still references, but
// may drop it together with its children or after moving them.
TEST(SchedulerWorkloadResourceManager, ConfigWorkloadReferencesOnlyConfiguration)
{
    ResourceTest t;
    t.setImplicitEntities({.implicit_default_workload = true});
    t.query("CREATE RESOURCE io (READ DISK d)");
    t.query("CREATE WORKLOAD sql_parent");

    EXPECT_THROW(t.loadConfig("CREATE WORKLOAD child IN default"), DB::Exception);
    EXPECT_THROW(t.loadConfig("CREATE WORKLOAD child IN sql_parent"), DB::Exception);
    EXPECT_THROW(t.loadConfig("CREATE WORKLOAD child SETTINGS max_io_requests = 1 FOR io"), DB::Exception);
    EXPECT_FALSE(t.storage.has(WORKLOAD, "child"));

    t.loadConfig("CREATE WORKLOAD all; CREATE WORKLOAD other; CREATE WORKLOAD child IN all");
    EXPECT_THROW(t.loadConfig("CREATE WORKLOAD other; CREATE WORKLOAD child IN all"), DB::Exception);
    EXPECT_TRUE(t.storage.has(WORKLOAD, "all"));

    EXPECT_NO_THROW(t.loadConfig("CREATE WORKLOAD other; CREATE WORKLOAD child IN other"));
    EXPECT_FALSE(t.storage.has(WORKLOAD, "all"));

    EXPECT_NO_THROW(t.loadConfig(""));
    EXPECT_FALSE(t.storage.has(WORKLOAD, "child"));
}

// With the server limits enabled and no resources declared, the implicit resources `__server_cpu__` and
// `__server_memory__` are created and the root workload limits them. The limits are reloaded independently, and an
// unlimited one keeps its resource without a root limit. The root workload exists without limits as well.
TEST(SchedulerWorkloadResourceManager, ServerLimitsAutoCreateAndRemove)
{
    ResourceTest t;
    const String cpu(IMPLICIT_CPU_RESOURCE_NAME);
    const String memory(IMPLICIT_MEMORY_RESOURCE_NAME);

    t.setImplicitEntities({.respect_cpu_limit = true, .respect_memory_limit = true, .cpu_slots = 4, .memory_bytes = 1000});
    EXPECT_EQ(t.storage.getMasterThreadResourceName(), cpu);
    EXPECT_EQ(t.storage.getWorkerThreadResourceName(), cpu);
    EXPECT_EQ(t.storage.getMemoryReservationResourceName(), memory);
    EXPECT_EQ(t.storage.getEntitySource(RESOURCE, cpu), "implicit");
    EXPECT_EQ(t.storage.getEntitySource(WORKLOAD, ""), "implicit");
    EXPECT_EQ(t.storage.get(WORKLOAD, "")->formatForLogging(),
        "CREATE WORKLOAD `` SETTINGS max_concurrent_threads = 4, max_memory = 1000");
    EXPECT_TRUE(hasSchedulerNode(t, cpu, "/semaphore"));
    EXPECT_TRUE(hasSchedulerNode(t, memory, "/limit"));

    t.setImplicitEntities({.respect_cpu_limit = true, .respect_memory_limit = true});
    EXPECT_TRUE(t.manager->hasResource(cpu));
    EXPECT_TRUE(t.manager->hasResource(memory));
    EXPECT_EQ(t.storage.get(WORKLOAD, "")->formatForLogging(), "CREATE WORKLOAD ``");
    EXPECT_FALSE(hasSchedulerNode(t, cpu, "/semaphore"));
    EXPECT_FALSE(hasSchedulerNode(t, memory, "/limit"));

    t.setImplicitEntities({.respect_memory_limit = true, .memory_bytes = 1000});
    EXPECT_FALSE(t.manager->hasResource(cpu));
    EXPECT_EQ(t.storage.getMasterThreadResourceName(), "");
    EXPECT_EQ(t.storage.getWorkerThreadResourceName(), "");
    EXPECT_EQ(t.storage.get(WORKLOAD, "")->formatForLogging(), "CREATE WORKLOAD `` SETTINGS max_memory = 1000");
    EXPECT_TRUE(hasSchedulerNode(t, memory, "/limit"));

    t.setImplicitEntities({});
    EXPECT_FALSE(t.manager->hasResource(memory));
    EXPECT_EQ(t.storage.getMemoryReservationResourceName(), "");
    EXPECT_EQ(t.storage.getEntitySource(WORKLOAD, ""), "implicit");
    EXPECT_EQ(t.storage.get(WORKLOAD, "")->formatForLogging(), "CREATE WORKLOAD ``");
}

// The root limit caps the aggregate reservation of all workloads, which declare no memory limit themselves.
TEST(SchedulerWorkloadResourceManager, ServerMemoryLimitAggregateCap)
{
    ResourceTest t;
    const String implicit_resource(IMPLICIT_MEMORY_RESOURCE_NAME);

    t.query("CREATE WORKLOAD A");
    t.query("CREATE WORKLOAD B");
    t.setImplicitEntities({.respect_memory_limit = true, .memory_bytes = 100});

    ClassifierPtr c_a = t.manager->acquire("A");
    ClassifierPtr c_b = t.manager->acquire("B");
    ResourceLink link_a = c_a->get(implicit_resource);
    ResourceLink link_b = c_b->get(implicit_resource);

    // A reserves 80 out of the aggregate 100.
    TestAllocation a(link_a, "A", 80);
    a.waitSync();

    // B asks for 80 more: 80 + 80 > 100, so its increase stays pending at the root limit.
    TestAllocation b(link_b, "B", 80);
    b.assertIncreaseEnqueued();

    // Freeing most of A lets B's reservation fit under the aggregate budget.
    a.setSize(10);
    b.waitSync();
}

/// Soft limit of the `allocation_limit` node at `path`, as shown in `system.scheduler`
static std::optional<ResourceCost> getSoftLimit(ResourceTest & t, const String & resource, const String & path)
{
    std::optional<ResourceCost> result;
    t.manager->forEachNode([&](const String & r, const String & p, ISchedulerNode * node)
    {
        if (r == resource && p == path)
            if (auto * limit = dynamic_cast<AllocationLimit *>(node))
                result = limit->getSoftLimit();
    });
    return result;
}

// The spill ratio puts a soft limit on the root workload only together with a finite server memory limit,
// and a change of the ratio applies at runtime.
TEST(SchedulerWorkloadResourceManager, ServerMemorySpillRatio)
{
    ResourceTest t;
    const String memory(IMPLICIT_MEMORY_RESOURCE_NAME);

    t.setImplicitEntities({.respect_memory_limit = true, .memory_bytes = 1000, .memory_to_spill_ratio = 0.8});
    EXPECT_EQ(t.storage.get(WORKLOAD, "")->formatForLogging(),
        "CREATE WORKLOAD `` SETTINGS max_memory = 1000, max_memory_to_spill_ratio = 0.8");
    EXPECT_EQ(getSoftLimit(t, memory, "/limit"), 800);

    t.setImplicitEntities({.respect_memory_limit = true, .memory_bytes = 1000, .memory_to_spill_ratio = 0.5});
    EXPECT_EQ(getSoftLimit(t, memory, "/limit"), 500);

    // Ratio 0: no soft limit
    t.setImplicitEntities({.respect_memory_limit = true, .memory_bytes = 1000, .memory_to_spill_ratio = 0});
    EXPECT_EQ(t.storage.get(WORKLOAD, "")->formatForLogging(), "CREATE WORKLOAD `` SETTINGS max_memory = 1000");
    auto disabled = getSoftLimit(t, memory, "/limit");
    ASSERT_TRUE(disabled.has_value());
    EXPECT_GE(*disabled, 1000);

    // Unlimited server memory: no hard limit to scale
    t.setImplicitEntities({.respect_memory_limit = true, .memory_to_spill_ratio = 0.8});
    EXPECT_EQ(t.storage.get(WORKLOAD, "")->formatForLogging(), "CREATE WORKLOAD ``");
    EXPECT_FALSE(hasSchedulerNode(t, memory, "/limit"));

    // Without `workloads_respect_server_memory_limit` the ratio changes nothing
    t.setImplicitEntities({.memory_bytes = 1000, .memory_to_spill_ratio = 0.8});
    EXPECT_FALSE(t.manager->hasResource(memory));
    EXPECT_EQ(t.storage.get(WORKLOAD, "")->formatForLogging(), "CREATE WORKLOAD ``");
}

// A ratio outside [0, 1] is rejected and the implicit entities and their configuration stay as they were.
TEST(SchedulerWorkloadResourceManager, ServerMemorySpillRatioOutOfRange)
{
    ResourceTest t;

    t.setImplicitEntities({.respect_memory_limit = true, .memory_bytes = 1000, .memory_to_spill_ratio = 0.8});
    for (Float64 ratio : {1.5, -0.1, std::numeric_limits<Float64>::quiet_NaN()})
    {
        try
        {
            t.setImplicitEntities({.respect_memory_limit = true, .memory_bytes = 1000, .memory_to_spill_ratio = ratio});
            FAIL() << "ratio " << ratio << " was accepted";
        }
        catch (const Exception & e)
        {
            EXPECT_EQ(e.code(), ErrorCodes::BAD_ARGUMENTS);
        }
    }
    EXPECT_EQ(t.storage.get(WORKLOAD, "")->formatForLogging(),
        "CREATE WORKLOAD `` SETTINGS max_memory = 1000, max_memory_to_spill_ratio = 0.8");
    EXPECT_EQ(getSoftLimit(t, String(IMPLICIT_MEMORY_RESOURCE_NAME), "/limit"), 800);
    EXPECT_EQ(t.storage.getImplicitEntitiesConfig().memory_to_spill_ratio, 0.8);
}

// The root soft limit asks queries of any workload to spill once their aggregate reservation exceeds it.
TEST(SchedulerWorkloadResourceManager, ServerMemorySpillRatioSpills)
{
    ResourceTest t;

    t.query("CREATE WORKLOAD A");
    t.query("CREATE WORKLOAD B");
    t.setImplicitEntities({.respect_memory_limit = true, .memory_bytes = 1000, .memory_to_spill_ratio = 0.8});

    ClassifierPtr c_a = t.manager->acquire("A");
    ClassifierPtr c_b = t.manager->acquire("B");

    TestAllocation a(c_a->get(String(IMPLICIT_MEMORY_RESOURCE_NAME)), "A", 500);
    a.waitSync();
    a.reportReclaimable(400);

    // 500 + 400 > 800: the soft limit is crossed, below the hard limit 1000
    TestAllocation b(c_b->get(String(IMPLICIT_MEMORY_RESOURCE_NAME)), "B", 400);
    b.waitSync();
    a.waitSpilled();
    EXPECT_EQ(a.spillCount(), 1);
    EXPECT_EQ(a.lastSpillAtLeast(), 100); // need = allocated(900) - soft(800)
}

// The root limit caps the aggregate number of concurrent threads of all workloads.
TEST(SchedulerWorkloadResourceManager, ServerCPULimitAggregateCap)
{
    ResourceTest t;

    t.query("CREATE WORKLOAD A");
    t.query("CREATE WORKLOAD B");
    t.setImplicitEntities({.respect_cpu_limit = true, .cpu_slots = 4});

    // A query in workload A saturates the shared budget of 4 slots.
    auto query_a = std::make_shared<TestQuery>(t);
    query_a->start(TestQuery::AllocateLease, "A", 8);
    query_a->waitStartedThreads(4);

    // A query in workload B cannot start any thread while A holds the whole budget.
    auto query_b = std::make_shared<TestQuery>(t);
    query_b->start(TestQuery::AllocateLease, "B", 4);
    query_b->waitEnqueued();

    // Releasing A frees the shared slots so B proceeds under the same aggregate budget.
    query_a.reset();
    query_b->waitStartedThreads(4);
    query_b.reset();

    t.wait();
}

// An operator resource shadows the implicit one, whether it exists before the limit is enabled or is created later,
// and the root limit follows the visible resource. Dropping the operator resource makes the implicit one visible again.
TEST(SchedulerWorkloadResourceManager, ServerLimitsOperatorResource)
{
    ResourceTest t;
    const String implicit_cpu(IMPLICIT_CPU_RESOURCE_NAME);
    const String implicit_memory(IMPLICIT_MEMORY_RESOURCE_NAME);

    t.query("CREATE RESOURCE cpu (MASTER THREAD, WORKER THREAD)");
    t.query("CREATE WORKLOAD all");
    t.setImplicitEntities({.respect_cpu_limit = true, .respect_memory_limit = true, .cpu_slots = 4, .memory_bytes = 100});
    EXPECT_FALSE(t.manager->hasResource(implicit_cpu));
    EXPECT_EQ(t.storage.getMasterThreadResourceName(), "cpu");
    EXPECT_EQ(t.storage.getWorkerThreadResourceName(), "cpu");
    EXPECT_TRUE(hasSchedulerNode(t, "cpu", "/semaphore"));
    EXPECT_TRUE(t.manager->hasResource(implicit_memory));

    t.query("CREATE RESOURCE memory (MEMORY RESERVATION)");
    EXPECT_FALSE(t.manager->hasResource(implicit_memory));
    EXPECT_EQ(t.storage.getMemoryReservationResourceName(), "memory");
    EXPECT_TRUE(hasSchedulerNode(t, "memory", "/limit"));
    EXPECT_EQ(t.storage.get(WORKLOAD, "")->formatForLogging(),
        "CREATE WORKLOAD `` SETTINGS max_concurrent_threads = 4, max_memory = 100");

    t.query("DROP RESOURCE cpu");
    t.query("DROP RESOURCE memory");
    EXPECT_EQ(t.storage.getMasterThreadResourceName(), implicit_cpu);
    EXPECT_EQ(t.storage.getWorkerThreadResourceName(), implicit_cpu);
    EXPECT_EQ(t.storage.getMemoryReservationResourceName(), implicit_memory);
    EXPECT_TRUE(hasSchedulerNode(t, implicit_cpu, "/semaphore"));
    EXPECT_TRUE(hasSchedulerNode(t, implicit_memory, "/limit"));

    // Disabling the limit keeps the operator resource, without a root limit
    t.query("CREATE RESOURCE cpu (MASTER THREAD, WORKER THREAD)");
    EXPECT_TRUE(hasSchedulerNode(t, "cpu", "/semaphore"));
    t.setImplicitEntities({});
    EXPECT_FALSE(t.manager->hasResource(implicit_cpu));
    EXPECT_EQ(t.storage.getMasterThreadResourceName(), "cpu");
    EXPECT_FALSE(hasSchedulerNode(t, "cpu", "/semaphore"));
}

// A CPU resource holding only MASTER THREAD shadows the whole implicit resource and gets the root limit. Split CPU
// resources (separate MASTER THREAD and WORKER THREAD resources) get the root limit each.
TEST(SchedulerWorkloadResourceManager, ServerCPULimitPartialOrSplitResource)
{
    ResourceTest t;

    t.query("CREATE RESOURCE cpu_master (MASTER THREAD)");
    t.query("CREATE WORKLOAD all");
    t.setImplicitEntities({.respect_cpu_limit = true, .cpu_slots = 4});
    EXPECT_FALSE(t.manager->hasResource(String(IMPLICIT_CPU_RESOURCE_NAME)));
    EXPECT_EQ(t.storage.getMasterThreadResourceName(), "cpu_master");
    EXPECT_EQ(t.storage.getWorkerThreadResourceName(), "");
    EXPECT_EQ(t.storage.get(WORKLOAD, "")->formatForLogging(), "CREATE WORKLOAD `` SETTINGS max_concurrent_threads = 4");
    EXPECT_TRUE(hasSchedulerNode(t, "cpu_master", "/semaphore"));

    t.query("CREATE RESOURCE cpu_worker (WORKER THREAD)");
    EXPECT_EQ(t.storage.getWorkerThreadResourceName(), "cpu_worker");
    EXPECT_TRUE(hasSchedulerNode(t, "cpu_master", "/semaphore"));
    EXPECT_TRUE(hasSchedulerNode(t, "cpu_worker", "/semaphore"));
}

// The manager applies the root workload entity to resources created after it.
TEST(SchedulerWorkloadResourceManager, RootWorkloadSettingsAppliedToResourcesCreatedLater)
{
    ResourceTest t;

    auto root = make_intrusive<ASTCreateWorkloadQuery>();
    root->changes.emplace_back("max_concurrent_threads", Field(static_cast<UInt64>(3)), "cpu");
    t.sql_storage->injectOwnEntities({{{WORKLOAD, ""}, root}});
    EXPECT_TRUE(t.storage.has(WORKLOAD, ""));
    EXPECT_EQ(t.storage.getEntitySource(WORKLOAD, ""), "sql");

    t.loadConfig("CREATE RESOURCE cpu (MASTER THREAD, WORKER THREAD); CREATE WORKLOAD all");
    EXPECT_TRUE(hasSchedulerNode(t, "cpu", "/semaphore"));

    t.sql_storage->injectOwnEntities({});
    EXPECT_EQ(t.storage.getEntitySource(WORKLOAD, ""), "implicit");
    EXPECT_FALSE(hasSchedulerNode(t, "cpu", "/semaphore"));
}

// With `implicit_default_workload` a `default` workload is synthesized, so `workload='default'` resolves. An operator
// `default` shadows it and is kept when the feature is disabled; once the operator one is dropped, the implicit one is
// visible again.
TEST(SchedulerWorkloadResourceManager, ImplicitDefaultWorkload)
{
    ResourceTest t;

    t.query("CREATE RESOURCE cpu (MASTER THREAD, WORKER THREAD)");
    EXPECT_FALSE(t.manager->acquire("default")->has("cpu"));

    t.setImplicitEntities({.implicit_default_workload = true});
    EXPECT_EQ(t.storage.getEntitySource(WORKLOAD, "default"), "implicit");
    EXPECT_TRUE(t.manager->acquire("default")->has("cpu"));

    t.setImplicitEntities({});
    EXPECT_FALSE(t.manager->acquire("default")->has("cpu"));

    t.query("CREATE WORKLOAD default");
    t.setImplicitEntities({.implicit_default_workload = true});
    EXPECT_EQ(t.storage.getEntitySource(WORKLOAD, "default"), "sql");
    t.query("DROP WORKLOAD default");
    EXPECT_EQ(t.storage.getEntitySource(WORKLOAD, "default"), "implicit");
    EXPECT_TRUE(t.manager->acquire("default")->has("cpu"));

    t.query("CREATE WORKLOAD default SETTINGS max_concurrent_threads = 7");
    EXPECT_EQ(t.storage.getEntitySource(WORKLOAD, "default"), "sql");
    t.setImplicitEntities({});
    ClassifierPtr c = t.manager->acquire("default");
    EXPECT_TRUE(c->has("cpu"));
    EXPECT_EQ(c->getWorkloadSettings("cpu").max_concurrent_threads, 7);
}

TEST(SchedulerWorkloadResourceManager, MemoryReservationZeroSize)
{
    ResourceTest t;

    t.query("CREATE RESOURCE memory (MEMORY RESERVATION)");
    t.query("CREATE WORKLOAD all SETTINGS max_memory = '1Ti'");

    ClassifierPtr c = t.manager->acquire("all");

    for (int i = 0; i < 3; i++)
    {
        ResourceLink link = c->get("memory");
        TestAllocation a1(link, "A1", 0);
        TestAllocation a2(link, "A2", 10);
        TestAllocation a3(link, "A3", 0);

        a1.waitSync();
        a2.waitSync();
        a3.waitSync();

        a1.setSize(20);
        a2.setSize(30);
        a3.setSize(10);

        a1.waitSync();
        a2.waitSync();
        a3.waitSync();
    }
}

TEST(SchedulerWorkloadResourceManager, MemoryReservationPendingFifoOrder)
{
    ResourceTest t;

    t.query("CREATE RESOURCE memory (MEMORY RESERVATION)");
    t.query("CREATE WORKLOAD all");

    ClassifierPtr c = t.manager->acquire("all");

    for (int i = 0; i < 3; i++)
    {
        TestAllocationArray<9> a(t);
        ResourceLink link = c->get("memory");
        a.insert(link, { 9, 1, 8, 2, 7, 3, 6, 4, 5 });
        a.assertApproveOrder("9 1 8 2 7 3 6 4 5");
    }
}

TEST(SchedulerWorkloadResourceManager, MemoryReservationIncreaseMaxMinFairOrder)
{
    ResourceTest t;

    t.query("CREATE RESOURCE memory (MEMORY RESERVATION)");
    t.query("CREATE WORKLOAD all");

    ClassifierPtr c = t.manager->acquire("all");

    for (int i = 0; i < 3; i++)
    {
        TestAllocationArray<8> a(t);
        ResourceLink link = c->get("memory");
        a.insertSequential(link, { 1, 1, 1, 1, 1, 1, 1, 1 });
        a.setSize({ 2, 3, 4, 5, 6, 7, 8, 9 });
        a.assertApproveOrder("2 3 4 5 6 7 8 9");
    }
}

TEST(SchedulerWorkloadResourceManager, MemoryReservationSelfKilled)
{
    ResourceTest t;

    t.query("CREATE RESOURCE memory (MEMORY RESERVATION)");
    t.query("CREATE WORKLOAD all SETTINGS max_memory = 100");

    ClassifierPtr c = t.manager->acquire("all");

    for (int i = 0; i < 3; i++)
    {
        ResourceLink link = c->get("memory");
        TestAllocation a1(link, "SelfKiller", 50);
        a1.setSize(100);
        a1.waitSync();
        a1.setSize(150); // Exceeds limit
        a1.waitKilled();
        try
        {
            a1.throwReason();
            GTEST_FAIL() << "Expected RESOURCE_LIMIT_EXCEEDED exception";
        }
        catch (const DB::Exception & e)
        {
            ASSERT_EQ(e.code(), ErrorCodes::RESOURCE_LIMIT_EXCEEDED);
            ASSERT_NE(e.displayText().find("all"), std::string::npos);
            ASSERT_NE(e.displayText().find("memory"), std::string::npos);
            ASSERT_NE(e.displayText().find("to satisfy its own increase"), std::string::npos);
        }
    }
}

TEST(SchedulerWorkloadResourceManager, MemoryReservationSpillOnSoftLimit)
{
    ResourceTest t;

    t.query("CREATE RESOURCE memory (MEMORY RESERVATION)");
    // Hard limit 200, soft (spill) limit 100.
    t.query("CREATE WORKLOAD all SETTINGS max_memory = 200, max_memory_before_spill = 100");

    ClassifierPtr c = t.manager->acquire("all");
    ResourceLink link = c->get("memory");

    TestAllocation a(link, "spiller", 50);
    a.setSize(150); // above the soft limit (100), below the hard limit (200)
    a.waitSync();
    EXPECT_EQ(a.spillCount(), 0); // nothing reclaimable reported yet -> fail-close, no spill

    a.reportReclaimable(120); // now the scheduler can ask it to spill
    a.waitSpilled();
    EXPECT_EQ(a.spillCount(), 1);
    EXPECT_EQ(a.lastSpillAtLeast(), 50); // need = allocated(150) - soft(100)
}

/// A spill that the soft limit asks for runs before `syncAndSpillBeforeSeal` returns: after it, nothing accepts a spill.
TEST(SchedulerWorkloadResourceManager, MemoryReservationSpillsBeforeSeal)
{
    struct SpillableState
    {
        MemoryTracker & tracker;
        size_t spills = 0;
        SpillableAdapter<SpillableState> spillable{*this};

        ProcessorMemoryStats getMemoryStats() const { return {.spillable_memory_bytes = tracker.get()}; }
        size_t spill(size_t bytes)
        {
            ++spills;
            tracker.adjustWithUntrackedMemory(-static_cast<Int64>(bytes));
            return bytes;
        }
    };

    ResourceTest t;
    t.query("CREATE RESOURCE memory (MEMORY RESERVATION)");
    t.query("CREATE WORKLOAD all SETTINGS max_memory = 1000, max_memory_before_spill = 500");
    auto classifier = t.manager->acquire("all");

    for (size_t i = 0; i < 100; ++i)
    {
        MemoryTracker tracker;
        SpillableState state{.tracker = tracker};
        MemoryReservation reservation(classifier->get("memory"), "sealed", 0, 1);

        tracker.adjustWithUntrackedMemory(400);
        reservation.syncAndSpillBeforeSeal(&state.spillable, &tracker);
        ASSERT_EQ(state.spills, 0);
        ASSERT_EQ(reservation.getHardLimitRoom(tracker.get()), 600);

        /// The memory given back here is still being released when the call starts, and no spill is asked for before that is done.
        tracker.adjustWithUntrackedMemory(500);
        reservation.syncWithMemoryTracker(&tracker);
        tracker.adjustWithUntrackedMemory(-100);
        reservation.syncAndSpillBeforeSeal(&state.spillable, &tracker);
        ASSERT_EQ(state.spills, 1);
        ASSERT_EQ(tracker.get(), 500);
        tracker.adjustWithUntrackedMemory(-500);
    }
}

TEST(SchedulerWorkloadResourceManager, MemoryReservationRetiresUnclaimedSpill)
{
    struct SpillableState
    {
        SpillableAdapter<SpillableState> spillable{*this};

        ProcessorMemoryStats getMemoryStats() const
        {
            return {.spillable_memory_bytes = 100};
        }
        size_t spill(size_t)
        {
            ADD_FAILURE() << "The request arrives during the final work step and must remain unclaimed";
            return 0;
        }
    };

    struct FinishWithPendingSpill final : IProcessor
    {
        std::shared_ptr<SpillableState> state;
        std::function<void()> before_finish;
        bool finished = false;
        ISpillable * const spillable = &state->spillable;

        explicit FinishWithPendingSpill(std::shared_ptr<SpillableState> state_) : state(std::move(state_))
        {
        }

        String getName() const override
        {
            return "FinishWithPendingSpill";
        }
        std::span<ISpillable * const> getSpillables() override
        {
            return {&spillable, 1};
        }
        Status prepare() override
        {
            if (!finished)
                return Status::Ready;
            return Status::Finished;
        }
        void work() override
        {
            before_finish();
            finished = true;
        }
    };

    ResourceTest t;
    t.query("CREATE RESOURCE memory (MEMORY RESERVATION)");
    t.query("CREATE WORKLOAD all SETTINGS max_memory = 1000");
    auto classifier = t.manager->acquire("all");
    auto link = classifier->get("memory");
    auto status = std::make_shared<QueryStatus>(
        Context::getGlobalContextInstance(), "", 0, ClientInfo{}, std::nullopt, QueryPriorities::Handle{}, nullptr,
        std::make_unique<MemoryReservation>(link, "finishing_query", 150, 1), nullptr, IAST::QueryKind::Select, Settings{}, 0, false);
    auto * reservation = status->getMemoryReservation();

    auto state = std::make_shared<SpillableState>();
    auto processor = std::make_shared<FinishWithPendingSpill>(state);
    auto unprepared_processor = std::make_shared<FinishWithPendingSpill>(state);
    unprepared_processor->finished = true;
    processor->before_finish = [&]
    {
        // The executor already reported 100 spillable bytes and checked for requests before entering `work`.
        ASSERT_EQ(reservation->getTotalReclaimable(), 100);
        t.executeFromScheduler("memory", [&]
        {
            EXPECT_EQ(reservation->queue.requestSpill(*reservation, 50), 50);
            EXPECT_EQ(reservation->queue.reclaiming, 50);
        });
    };
    auto processors = std::make_shared<Processors>(Processors{processor});
    auto progress = std::make_unique<ReadProgressCallback>();
    progress->setProcessListElement(status);
    Runtime::V1::PipelineExecutor executor(processors, status);
    Runtime::V1::PipelineExecutor other_executor(std::make_shared<Processors>(Processors{unprepared_processor}), status);
    executor.setReadProgressCallback(std::move(progress));
    executor.execute(1, false);

    // Another registered owner has not been prepared yet, so its shared accounting must remain.
    ASSERT_EQ(processor->getNumExecutedJobs(), 1);
    t.executeFromScheduler("memory", [&]
    {
        EXPECT_EQ(reservation->queue.reclaimable, 50);
        EXPECT_EQ(reservation->queue.reclaiming, 50);
    });

    other_executor.execute(1, false);

    // The last `Finished` retires the request while the reservation survives. Repeated calls are harmless.
    EXPECT_EQ(processor->prepare(), IProcessor::Status::Finished);
    EXPECT_EQ(unprepared_processor->prepare(), IProcessor::Status::Finished);
    t.executeFromScheduler("memory", [&]
    {
        EXPECT_EQ(reservation->queue.allocated, 150);
        EXPECT_EQ(reservation->queue.reclaimable, 0);
        EXPECT_EQ(reservation->queue.reclaiming, 0);
    });
}

TEST(SchedulerWorkloadResourceManager, MemoryReservationSpillsIdleProcessors)
{
    /// Keeps an async task pending while the spillers are idle, so the executor waits instead of finishing.
    /// Its file descriptor becomes readable only after both spills, allowing the pipeline to complete.
    struct AwaitSpills final : IProcessor
    {
        WakeupFd completed;
        std::mutex mutex;
        std::condition_variable cv;
        size_t idle = 0;
        std::atomic<size_t> spills = 0;
        bool finished = false;
        bool pause_before_poll = false;

        String getName() const override { return "AwaitSpills"; }
        Status prepare() override { return finished ? Status::Finished : Status::Async; }
        int schedule() override { return completed.fd(); }
        void work() override
        {
            completed.drain();
            EXPECT_EQ(spills.load(), 2);
            finished = true;
        }
    };

    /// Runs normal `work` once, then simulates waiting for input (`NeedData`) or output space (`PortFull`).
    /// Reports 100 synthetic reclaimable bytes; only `spill` makes it ready to finish.
    struct IdleSpiller final : IProcessor
    {
        AwaitSpills & gate;
        const Status idle_status;
        SpillableAdapter<IdleSpiller> spillable{*this};
        ISpillable * const component = &spillable;
        bool worked = false;
        bool announced_idle = false;
        bool spilled = false;

        IdleSpiller(AwaitSpills & gate_, Status idle_status_) : gate(gate_), idle_status(idle_status_) {}
        String getName() const override { return "IdleSpiller"; }
        std::span<ISpillable * const> getSpillables() override { return {&component, 1}; }
        ProcessorMemoryStats getMemoryStats() const { return {.spillable_memory_bytes = spilled ? 0 : 100}; }
        Status prepare() override
        {
            if (!worked)
                return Status::Ready;
            if (spilled)
                return Status::Finished;
            if (!std::exchange(announced_idle, true))
            {
                std::lock_guard lock(gate.mutex);
                ++gate.idle;
                if (gate.idle == 2 && gate.pause_before_poll)
                    FailPointInjection::enableFailPoint("polling_queue_before_try_poll");
                gate.cv.notify_all();
            }
            return idle_status;
        }
        void work() override
        {
            EXPECT_FALSE(worked) << "A spill-only wakeup must not execute normal work";
            worked = true;
        }
        size_t spill(size_t bytes)
        {
            EXPECT_TRUE(announced_idle);
            EXPECT_FALSE(spilled);
            EXPECT_EQ(bytes, 100);
            spilled = true;
            if (++gate.spills == 2)
                gate.completed.notify();
            return 100;
        }
    };

    ResourceTest t;
    t.query("CREATE RESOURCE memory (MEMORY RESERVATION)");
    t.query("CREATE WORKLOAD all SETTINGS max_memory = 1000");
    auto classifier = t.manager->acquire("all");
    /// Cover both single-thread async polling and multi-thread worker wakeups.
    for (size_t threads : {1, 2})
    {
        std::optional<DB::ThreadStatus> thread_status;
        if (!CurrentThread::isInitialized())
            thread_status.emplace();
        auto status = std::make_shared<QueryStatus>(
            Context::getGlobalContextInstance(), "", 0, ClientInfo{}, std::nullopt, QueryPriorities::Handle{}, nullptr,
            std::make_unique<MemoryReservation>(classifier->get("memory"), "idle_spillers", 300, 100),
            std::make_shared<ThreadGroup>(Context::getGlobalContextInstance(), 0),
            IAST::QueryKind::Select, Settings{}, 0, false);
        auto * reservation = status->getMemoryReservation();
        auto gate = std::make_shared<AwaitSpills>();
        gate->pause_before_poll = threads == 1 && USE_LIBFIU;
        auto input_waiter = std::make_shared<IdleSpiller>(*gate, IProcessor::Status::NeedData);
        auto output_waiter = std::make_shared<IdleSpiller>(*gate, IProcessor::Status::PortFull);
        /// No connected ports: the idle owners must progress through spill-only tasks, without another normal `work` call.
        Runtime::V1::PipelineExecutor executor(std::make_shared<Processors>(Processors{input_waiter, output_waiter, gate}), status);
        auto run = std::async(std::launch::async, [&] { executor.execute(threads, false); });
        std::future<void> paused;
        SCOPE_EXIT({
            if (run.valid())
            {
                executor.cancel(IProcessor::CancelReason::Exception);
                if (gate->pause_before_poll)
                    FailPointInjection::disableFailPoint("polling_queue_before_try_poll");
                run.wait();
            }
            if (gate->pause_before_poll)
                FailPointInjection::disableFailPoint("polling_queue_before_try_poll");
        });

        {
            std::unique_lock lock(gate->mutex);
            ASSERT_TRUE(gate->cv.wait_for(lock, std::chrono::seconds(10), [&] { return gate->idle == 2; }));
        }
        /// Deliver the request after the task mutex is released, so the nonblocking poll consumes its wakeup.
        /// The executor must recheck the spill notification before entering a blocking poll, or it can block with a request pending.
        if (gate->pause_before_poll)
        {
            paused = std::async(std::launch::async, [] { FailPointInjection::waitForPause("polling_queue_before_try_poll"); });
            ASSERT_EQ(paused.wait_for(std::chrono::seconds(10)), std::future_status::ready);
            paused.get();
        }
        t.executeFromScheduler("memory", [&]
        {
            /// The second spill must target 100 bytes but settle only the remaining 50-byte claim.
            EXPECT_EQ(reservation->queue.requestSpill(*reservation, 150), 150);
        });
        if (gate->pause_before_poll)
            FailPointInjection::disableFailPoint("polling_queue_before_try_poll");
        ASSERT_EQ(run.wait_for(std::chrono::seconds(10)), std::future_status::ready);
        ASSERT_NO_THROW(run.get());
        EXPECT_EQ(input_waiter->getNumExecutedJobs(), 1);
        EXPECT_EQ(output_waiter->getNumExecutedJobs(), 1);
        t.executeFromScheduler("memory", [&]
        {
            EXPECT_EQ(reservation->queue.reclaimable, 0);
            EXPECT_EQ(reservation->queue.reclaiming, 0);
        });
        /// A finalized pipeline can release its reservation while the executor object still exists.
        status->releaseMemoryReservation();
    }
}

TEST(SchedulerWorkloadResourceManager, MemoryReservationSpillRatioSetting)
{
    ResourceTest t;

    t.query("CREATE RESOURCE memory (MEMORY RESERVATION)");
    // Soft limit derived as a fraction of the hard limit: 0.5 * 200 = 100.
    t.query("CREATE WORKLOAD all SETTINGS max_memory = 200, max_memory_to_spill_ratio = 0.5");

    ClassifierPtr c = t.manager->acquire("all");
    ResourceLink link = c->get("memory");

    TestAllocation a(link, "spiller", 50);
    a.setSize(160); // above soft (100), below hard (200)
    a.waitSync();
    a.reportReclaimable(100);
    a.waitSpilled();
    EXPECT_EQ(a.spillCount(), 1);
    EXPECT_EQ(a.lastSpillAtLeast(), 60); // need = allocated(160) - soft(100)
}

TEST(SchedulerWorkloadResourceManager, MemoryReservationSpillSmallerSettingWins)
{
    ResourceTest t;

    t.query("CREATE RESOURCE memory (MEMORY RESERVATION)");
    // Both soft-limit settings set: the smaller resulting threshold wins.
    // Effective soft limit = min(max_memory_before_spill = 150, 0.5 * max_memory = 100) = 100.
    t.query("CREATE WORKLOAD all SETTINGS max_memory = 200, max_memory_before_spill = 150, max_memory_to_spill_ratio = 0.5");

    ClassifierPtr c = t.manager->acquire("all");
    ResourceLink link = c->get("memory");

    TestAllocation a(link, "spiller", 50);
    a.setSize(120); // above the smaller threshold (100), below the larger one (150)
    a.waitSync();
    a.reportReclaimable(100);
    a.waitSpilled();
    EXPECT_EQ(a.spillCount(), 1);
    EXPECT_EQ(a.lastSpillAtLeast(), 20); // need = allocated(120) - min(150, 100)
}

TEST(SchedulerWorkloadResourceManager, MemoryReservationSpillOnSoftLimitEnableTransition)
{
    ResourceTest t;

    t.query("CREATE RESOURCE memory (MEMORY RESERVATION)");
    t.query("CREATE WORKLOAD all"); // no limits: the workload has no `AllocationLimit` node at all

    ClassifierPtr c = t.manager->acquire("all");
    ResourceLink link = c->get("memory");

    TestAllocation a(link, "spiller", 150);
    a.waitSync();
    a.reportReclaimable(120); // reported before any soft limit exists — nothing can spill yet
    EXPECT_EQ(a.spillCount(), 0);

    // Enable transition: this inserts a fresh soft-only `AllocationLimit` above the existing branch
    // (the Add path of `updateSchedulingSettings`, not the Update path taken when a limit already
    // exists). The subtree is already over the new threshold with reclaimable memory, so the spill
    // must fire right away — no later resize or `setReclaimable` happens in this test to trigger it.
    t.query("CREATE OR REPLACE WORKLOAD all SETTINGS max_memory_before_spill = 100");

    a.waitSpilled();
    EXPECT_EQ(a.spillCount(), 1);
    EXPECT_EQ(a.lastSpillAtLeast(), 50); // need = allocated(150) - soft(100)
}

TEST(SchedulerWorkloadResourceManager, MemoryReservationSpillAvailableWorkloadOrder)
{
    for (bool precedence : {false, true})
    {
        SCOPED_TRACE(precedence);
        ResourceTest t;
        t.query("CREATE RESOURCE memory (MEMORY RESERVATION)");
        t.query("CREATE WORKLOAD all SETTINGS max_memory = 1000");
        t.query(fmt::format("CREATE WORKLOAD A IN all SETTINGS weight = {}, precedence = 1", precedence ? 1 : 4));
        t.query(fmt::format("CREATE WORKLOAD B IN all SETTINGS precedence = {}", precedence ? 2 : 1));

        auto ca = t.manager->acquire("A");
        auto cb = t.manager->acquire("B");
        TestAllocation a(ca->get("memory"), "a", 300);
        TestAllocation b(cb->get("memory"), "b", 200);
        a.waitSync();
        b.waitSync();
        a.reportReclaimable(200);
        b.reportReclaimable(50);
        t.executeFromScheduler("memory", [] {});

        t.query("CREATE OR REPLACE WORKLOAD all SETTINGS max_memory = 1000, max_memory_before_spill = 475");
        EXPECT_EQ(a.spillCount(), 0);
        EXPECT_EQ(b.spillCount(), 1);
        EXPECT_EQ(b.lastSpillAtLeast(), 25);

        t.query("CREATE OR REPLACE WORKLOAD all SETTINGS max_memory = 1000, max_memory_before_spill = 400");
        EXPECT_EQ(a.spillCount(), 1);
        EXPECT_EQ(a.lastSpillAtLeast(), 50);
        EXPECT_EQ(b.spillCount(), 2);
        EXPECT_EQ(b.lastSpillAtLeast(), 25);
        t.executeFromScheduler("memory", [&]
        {
            EXPECT_EQ(a.queue.reclaimable, 150);
            EXPECT_EQ(a.queue.reclaiming, 50);
            EXPECT_EQ(b.queue.reclaimable, 0);
            EXPECT_EQ(b.queue.reclaiming, 50);
        });
    }
}

TEST(SchedulerWorkloadResourceManager, MemoryReservationSpillCreditsSurviveRestructuring)
{
    for (bool precedence : {false, true})
    {
        SCOPED_TRACE(precedence);
        ResourceTest t;
        t.query("CREATE RESOURCE memory (MEMORY RESERVATION)");
        t.query("CREATE WORKLOAD all SETTINGS max_memory = 1000");
        t.query("CREATE WORKLOAD parent_a IN all");
        t.query("CREATE WORKLOAD parent_b IN all");
        t.query("CREATE WORKLOAD leaf1 IN parent_a SETTINGS precedence = 1");
        t.query(fmt::format("CREATE WORKLOAD leaf2 IN parent_a SETTINGS precedence = {}", precedence ? 2 : 1));
        t.query(fmt::format("CREATE WORKLOAD leaf3 IN parent_b SETTINGS precedence = {}", precedence ? 2 : 1));

        auto expect_state = [&](ResourceCost reclaimable, ResourceCost reclaiming)
        {
            t.manager->forEachNode([&](const String &, const String & path, ISchedulerNode * node)
            {
                if (auto * ss = dynamic_cast<ISpaceSharedNode *>(node))
                {
                    SCOPED_TRACE(path);
                    EXPECT_EQ(ss->reclaimable, ss->allocated ? reclaimable : 0);
                    EXPECT_EQ(ss->reclaiming, ss->allocated ? reclaiming : 0);
                }
            });
        };

        auto c = t.manager->acquire("leaf1");
        {
            TestAllocation a(c->get("memory"), "a", 150);
            a.waitSync();
            a.reportReclaimable(120);
            t.executeFromScheduler("memory", [] {});
            t.query("CREATE OR REPLACE WORKLOAD parent_a IN all SETTINGS max_memory_before_spill = 100");
            EXPECT_EQ(a.spillCount(), 1);
            EXPECT_EQ(a.lastSpillAtLeast(), 50);
            expect_state(70, 50);

            t.query("CREATE OR REPLACE WORKLOAD leaf1 IN parent_b SETTINGS precedence = 1");
            expect_state(70, 50);
            t.query("CREATE OR REPLACE WORKLOAD parent_b IN all SETTINGS max_memory_before_spill = 100");
            expect_state(70, 50);
            t.query("CREATE OR REPLACE WORKLOAD leaf1 IN parent_b SETTINGS precedence = 3, weight = 2");
            expect_state(70, 50);
            EXPECT_EQ(a.spillCount(), 1);

            a.setSize(100);
            a.waitSync();
            a.finishSpill(50, 100);
            expect_state(100, 0);
            EXPECT_EQ(a.spillCount(), 1);
        }
        expect_state(0, 0);
    }
}

TEST(SchedulerWorkloadResourceManager, MemoryReservationKillsOther)
{
    ResourceTest t;

    t.query("CREATE RESOURCE memory (MEMORY RESERVATION)");
    t.query("CREATE WORKLOAD all SETTINGS max_memory = 100");

    ClassifierPtr c = t.manager->acquire("all");

    for (int i = 0; i < 3; i++)
    {
        ResourceLink link = c->get("memory");
        std::optional<TestAllocation> a1;
        a1.emplace(link, "ToBeKilled", 80);
        TestAllocation a2(link, "Killer", 10);
        a1->waitSync();
        a2.waitSync();
        a2.setSize(50); // Exceeds limit
        a1->waitKilled();
        try {
            a1->throwReason();
            GTEST_FAIL() << "Expected RESOURCE_LIMIT_EXCEEDED exception";
        }
        catch (const DB::Exception & e)
        {
            ASSERT_EQ(e.code(), ErrorCodes::RESOURCE_LIMIT_EXCEEDED);
            ASSERT_NE(e.displayText().find("all"), std::string::npos);
            ASSERT_NE(e.displayText().find("memory"), std::string::npos);
            ASSERT_NE(e.displayText().find("to satisfy increase of a smaller allocation"), std::string::npos);
        }
        a1.reset(); // Destroy killed allocation to free resources
        a2.waitSync();
    }
}

TEST(SchedulerWorkloadResourceManager, MemoryReservationHugeIncreaseDoesNotKillOthers)
{
    ResourceTest t;

    t.query("CREATE RESOURCE memory (MEMORY RESERVATION)");
    t.query("CREATE WORKLOAD all SETTINGS max_memory = 100");

    ClassifierPtr c = t.manager->acquire("all");

    for (int i = 0; i < 3; i++)
    {
        ResourceLink link = c->get("memory");
        TestAllocation a1(link, "NotToBeKilled", 80);
        TestAllocation a2(link, "SelfKiller", 10);
        a1.waitSync();
        a2.waitSync();
        a2.setSize(100500); // Exceeds limit, and new size is the largest among all allocations, while old size was not
        a2.waitKilled();
    }
}

TEST(SchedulerWorkloadResourceManager, MemoryReservationPendingAllocationWaits)
{
    ResourceTest t;

    t.query("CREATE RESOURCE memory (MEMORY RESERVATION)");
    t.query("CREATE WORKLOAD all SETTINGS max_memory = 100");

    ClassifierPtr c = t.manager->acquire("all");

    for (int i = 0; i < 3; i++)
    {
        ResourceLink link = c->get("memory");
        TestAllocation a1(link, "Running1", 80);
        std::optional<TestAllocation> a2;
        a2.emplace(link, "Running2", 10);
        a1.waitSync();
        a2->waitSync();

        // Make pending allocation that hit the limit
        TestAllocation a3(link, "Pending3", 30);
        TestAllocation a4(link, "Pending4", 30);

        // Make sure running allocations could use memory as expected, while pending allocations are waiting
        for (int mem : {20, 30, 40, 50, 60, 70, 80, 70, 60, 50, 40, 30, 20, 10 })
        {
            a1.setSize(90 - mem);
            a1.waitSync();
            a2->setSize(mem);
            a2->waitSync();
        }

        // Release memory to allow pending allocation to proceed
        a3.assertIncreaseEnqueued();
        a1.setSize(60);
        a1.waitSync();
        a3.waitSync();
        // --- a1:60, a2:10, a3:30 ---
        a3.setSize(20); // to avoid kills first decrease
        a3.waitSync();
        a2->setSize(20); // only then increase
        a2->waitSync();

        // Make sure running allocations could use memory as expected, while pending allocation is waiting
        for (int mem : { 60, 80 })
        {
            a1.setSize(100 - mem);
            a1.waitSync();
            a2->setSize(mem / 2);
            a3.setSize(mem / 2);
            a2->waitSync();
            a3.waitSync();
        }

        // --- a1:20, a2:40, a3:40 ---
        // Release memory by killing allocation to free space for pending allocation
        a4.assertIncreaseEnqueued();
        a2->setSize(50); // hits the limit (110) with running and pending allocations: self-kill expected
        a2->waitKilled();
        a2.reset(); // Destroy killed allocation to free resources
        a4.waitSync();
    }
}

TEST(SchedulerWorkloadResourceManager, MemoryReservationIncreaseOfRunningHasPriorityOverPending)
{
    ResourceTest t;

    t.query("CREATE RESOURCE memory (MEMORY RESERVATION)");
    t.query("CREATE WORKLOAD all SETTINGS max_memory = 100");

    ClassifierPtr c = t.manager->acquire("all");

    for (int i = 0; i < 3; i++)
    {
        ResourceLink link = c->get("memory");
        std::optional<TestAllocation> a1;
        a1.emplace(link, "Running1", 80);
        TestAllocation a2(link, "Running2", 10);
        a1->waitSync();
        a2.waitSync();

        // Make pending allocation that hit the limit
        TestAllocation a3(link, "Pending3", 40);

        // Increase running allocation to hit the limit
        a2.setSize(70); // this is lower than 80, so a1 should be killed
        a1->waitKilled();
        a1.reset(); // Destroy killed allocation to free resources
        a2.waitSync();

        // Resource released by killing a1 should NOT allow a3 to proceed, but should be used to satisfy a2 increase
        a3.assertIncreaseEnqueued();

        // Clean up
        a2.setSize(10);
        a2.waitSync();
        a3.waitSync();
    }
}

TEST(SchedulerWorkloadResourceManager, MemoryReservationCancelPendingAllocation)
{
    ResourceTest t;

    t.query("CREATE RESOURCE memory (MEMORY RESERVATION)");
    t.query("CREATE WORKLOAD all SETTINGS max_memory = 100");

    ClassifierPtr c = t.manager->acquire("all");

    for (int i = 0; i < 3; i++)
    {
        ResourceLink link = c->get("memory");
        TestAllocation a1(link, "Running1", 80);
        a1.waitSync();

        // Make pending allocations that hit the limit
        TestAllocation a2(link, "Pending2", 80);

        // These are smaller but blocked by the first pending allocation
        TestAllocation a3(link, "Pending2", 10);
        TestAllocation a4(link, "Pending2", 10);

        // Assert that allocations are pending
        a2.assertIncreaseEnqueued();
        a3.assertIncreaseEnqueued();
        a4.assertIncreaseEnqueued();

        // Cancel pending allocation by dtor
    }
}

// Regression: `AllocationQueue::purgeQueue` must unlink each allocation from intrusive
// containers before calling `allocationFailed`. Otherwise a `MemoryReservation` blocked
// inside its constructor on `cv.wait` is synchronously destroyed when allocationFailed
// wakes it, and the queue's iteration over now-freed hook bytes is a use-after-free; in
// debug builds `~ResourceAllocation` also chasserts on still-linked hooks.
TEST(SchedulerWorkloadResourceManager, MemoryReservationDropQueueWhilePending)
{
    ResourceTest t;

    t.query("CREATE RESOURCE memory (MEMORY RESERVATION)");
    t.query("CREATE WORKLOAD all SETTINGS max_memory = 100");
    t.query("CREATE WORKLOAD blocker_wl IN all");
    t.query("CREATE WORKLOAD victim IN all");

    ClassifierPtr c_blocker = t.manager->acquire("blocker_wl");
    TestAllocation blocker(c_blocker->get("memory"), "blocker", 100);
    blocker.waitSync();

    ClassifierPtr c_victim = t.manager->acquire("victim");
    ResourceLink link_victim = c_victim->get("memory");

    // `all`'s budget is fully held by `blocker_wl`, so any reservation made through
    // `victim` stays pending forever — `MemoryReservation` constructor blocks in `cv.wait`.
    constexpr int waiter_count = 4;
    std::atomic<int> threw{0};
    std::vector<std::thread> waiters;
    waiters.reserve(waiter_count);
    for (int i = 0; i < waiter_count; ++i)
    {
        waiters.emplace_back([link_victim, &threw]
        {
            try
            {
                MemoryReservation r(link_victim, "pending", 50, 1);
                ADD_FAILURE() << "MemoryReservation should have failed";
            }
            catch (const Exception &)
            {
                threw.fetch_add(1, std::memory_order_relaxed);
            }
        });
    }

    // Wait until every waiter's reservation is enqueued as pending in victim's queue.
    while (true)
    {
        UInt64 pending = 0;
        t.manager->forEachNode([&](const String &, const String &, ISchedulerNode * node)
        {
            if (auto * q = dynamic_cast<AllocationQueue *>(node))
                pending += q->getPending();
        });
        if (pending >= waiter_count)
            break;
        std::this_thread::yield();
    }

    // Adding a child to `victim` turns it from leaf into non-leaf, which detaches
    // victim's `AllocationQueue` and calls `purgeQueue` on it explicitly (via
    // `WorkloadNode::QueueOrChildrenBranch::removeQueue`). At this moment the queue
    // still has `waiter_count` allocations linked in pending_allocations.
    t.query("CREATE WORKLOAD leaf IN victim");

    for (auto & th : waiters)
        th.join();
    EXPECT_EQ(threw.load(), waiter_count);
}

TEST(SchedulerWorkloadResourceManager, RetiredAllocationQueueOutlivesWorkload)
{
    ResourceTest t;

    t.query("CREATE RESOURCE memory (MEMORY RESERVATION)");
    t.query("CREATE WORKLOAD A SETTINGS max_memory = 100");
    t.query("CREATE WORKLOAD B SETTINGS max_memory = 100");

    // Only `B`'s classifier retains the old hierarchy version after the temporary classifier for `A` is released.
    ClassifierPtr classifier_b = t.manager->acquire("B");
    auto * retired_queue = t.manager->acquire("A")->get("memory").allocation_queue;
    ASSERT_NE(retired_queue, nullptr);
    t.executeFromScheduler("memory", [&]
    {
        EXPECT_EQ(retired_queue->getWorkloadName(), "A");
    });

    t.query("CREATE WORKLOAD child IN A");
    t.executeFromScheduler("memory", [&]
    {
        // Check retirement while `A` is still alive: this fails deterministically without relying on
        // ASan or on the contents of freed memory when the retired queue is eventually destroyed.
        EXPECT_TRUE(retired_queue->getWorkloadName().empty());
    });

    t.query("DROP WORKLOAD child");
    EXPECT_NE(retired_queue, t.manager->acquire("A")->get("memory").allocation_queue);
    t.query("DROP WORKLOAD A");

    // Destroy the original queue after its workload, through the classifier for a different workload.
    classifier_b.reset();
}

TEST(SchedulerWorkloadResourceManager, MemoryReservationDropWorkloadFailsRunningAllocation)
{
    ResourceTest t;

    t.query("CREATE RESOURCE memory (MEMORY RESERVATION)");
    t.query("CREATE WORKLOAD all SETTINGS max_memory = 100");
    t.query("CREATE WORKLOAD A IN all");
    t.query("CREATE WORKLOAD B IN all");

    ClassifierPtr c_a = t.manager->acquire("A");
    TestAllocation a(c_a->get("memory"), "a", 60);
    a.waitSync();

    // The classifier keeps `A`'s queue alive, but the allocation must not keep running outside the limits of `all`.
    t.query("DROP WORKLOAD A");
    EXPECT_THROW(a.waitSync(), Exception);
    a.setSize(80);
    EXPECT_THROW(a.waitSync(), Exception);

    // The memory of the failed allocation is available to the rest of the hierarchy.
    ClassifierPtr c_b = t.manager->acquire("B");
    TestAllocation b(c_b->get("memory"), "b", 100);
    b.waitSync();
}

TEST(SchedulerWorkloadResourceManager, MemoryReservationDropWorkloadWhileAllocating)
{
    ResourceTest t;

    t.query("CREATE RESOURCE memory (MEMORY RESERVATION)");
    t.query("CREATE WORKLOAD A SETTINGS max_memory = 100, max_waiting_queries = 0");

    ClassifierPtr c_a = t.manager->acquire("A");
    ResourceLink link = c_a->get("memory");

    // Keep inserting allocations into `A`'s queue while `A` is dropped. Every one is rejected and the rejection reads
    // the workload's name: by `max_waiting_queries` before the purge, as an unusable queue after it. This lets TSan
    // check those reads against the drop and the destruction of the workload node.
    std::atomic<bool> dropped{false};
    std::atomic<size_t> rejected{0};
    std::thread allocator([&]
    {
        while (!dropped.load() || rejected.load() < 100)
        {
            try
            {
                TestAllocation allocation(link, "racer", 10);
            }
            catch (const Exception &)
            {
                rejected.fetch_add(1);
            }
        }
    });

    t.query("DROP WORKLOAD A");
    dropped.store(true);
    allocator.join();
    EXPECT_GE(rejected.load(), 100);
}

// Regression: simulate the race where the owner's destructor reaches `queue.removeAllocation`
// AFTER `updateMinMaxAllocated`/`updateQueueLimit` has already rejected the allocation. The
// guard in `removeAllocation` must keep an already-failed allocation out of
// `removing_allocations`, otherwise `~ResourceAllocation` would chassert on a linked
// `removing_hook` (and `processActivation` would later dereference freed memory).
TEST(SchedulerWorkloadResourceManager, MemoryReservationRemoveAllocationOnFailedIsNoOp)
{
    ResourceTest t;

    t.query("CREATE RESOURCE memory (MEMORY RESERVATION)");
    t.query("CREATE WORKLOAD all SETTINGS max_memory = 100");

    ClassifierPtr c = t.manager->acquire("all");
    ResourceLink link = c->get("memory");

    TestAllocation blocker(link, "blocker", 80);
    blocker.waitSync();

    auto pending = std::make_unique<TestAllocation>(link, "pending", 50);
    pending->assertIncreaseEnqueued();

    // Lower max_memory so `updateMinMaxAllocated` rejects the pending allocation.
    t.query("CREATE OR REPLACE WORKLOAD all SETTINGS max_memory = 30");

    // Simulate the lost-race destructor path: the owner's `fail_reason` check happened before
    // ALTER fired `allocationFailed`, so the destructor proceeds to call `removeAllocation`
    // even though the allocation is now failed and unlinked. Without the guard,
    // `removing_hook` would end up linked and trip the chassert below in `~TestAllocation`.
    link.allocation_queue->removeAllocation(*pending);

    pending.reset();
}

TEST(SchedulerWorkloadResourceManager, MemoryReservationMaxWaitingQueries)
{
    ResourceTest t;

    t.query("CREATE RESOURCE memory (MEMORY RESERVATION)");
    t.query("CREATE WORKLOAD all SETTINGS max_memory = 100, max_waiting_queries = 2");

    ClassifierPtr c = t.manager->acquire("all");

    for (int i = 0; i < 3; i++)
    {
        ResourceLink link = c->get("memory");
        TestAllocation a1(link, "Running", 100);
        a1.waitSync();
        TestAllocation a2(link, "Waiting1", 10);
        TestAllocation a3(link, "Waiting2", 10);
        a2.assertIncreaseEnqueued();
        a3.assertIncreaseEnqueued();
        EXPECT_THROW(TestAllocation rejected1(link, "Rejected1", 10), DB::Exception);
        EXPECT_THROW(TestAllocation rejected2(link, "Rejected2", 10), DB::Exception);
        try {
            TestAllocation rejected3(link, "Rejected3", 10);
            GTEST_FAIL() << "Expected SERVER_OVERLOADED exception";
        }
        catch (const DB::Exception & e)
        {
            ASSERT_EQ(e.code(), ErrorCodes::SERVER_OVERLOADED);
            ASSERT_NE(e.displayText().find("all"), std::string::npos);
        }
    }
}

TEST(SchedulerWorkloadResourceManager, MemoryReservationUpdateMaxWaitingQueries)
{
    ResourceTest t;

    t.query("CREATE RESOURCE memory (MEMORY RESERVATION)");

    for (int i = 0; i < 3; i++)
    {
        t.query("CREATE OR REPLACE WORKLOAD all SETTINGS max_memory = 100, max_waiting_queries = 4");
        ClassifierPtr c = t.manager->acquire("all");
        ResourceLink link = c->get("memory");

        TestAllocation a1(link, "Running", 100);
        a1.waitSync();
        TestAllocation a2(link, "Waiting1", 10);
        TestAllocation a3(link, "Waiting2", 10);
        TestAllocation a4(link, "Waiting3", 10);
        TestAllocation a5(link, "Waiting4", 10);
        a2.assertIncreaseEnqueued();
        a3.assertIncreaseEnqueued();
        a4.assertIncreaseEnqueued();
        a5.assertIncreaseEnqueued();
        EXPECT_THROW(TestAllocation rejected5(link, "Rejected5", 10), DB::Exception);

        // This should reject the two last waiting allocations
        t.query("CREATE OR REPLACE WORKLOAD all SETTINGS max_memory = 100, max_waiting_queries = 2");
        EXPECT_THROW(a4.waitSync(), DB::Exception);
        try {
            a5.waitSync();
            GTEST_FAIL() << "Expected SERVER_OVERLOADED exception";
        }
        catch (const DB::Exception & e)
        {
            ASSERT_EQ(e.code(), ErrorCodes::SERVER_OVERLOADED);
            ASSERT_NE(e.displayText().find("all"), std::string::npos);
        }

        // Make sure other waiting allocations are not affected
        a1.setSize(0);
        a2.waitSync();
        a3.waitSync();
    }
}

// ---------- AllocationLimit ---------- //

TEST(SchedulerWorkloadResourceManager, MemoryReservationUpdateMaxMemory)
{
    ResourceTest t;

    t.query("CREATE RESOURCE memory (MEMORY RESERVATION)");

    for (int i = 0; i < 3; i++)
    {
        t.query("CREATE OR REPLACE WORKLOAD all SETTINGS max_memory = 100");
        ClassifierPtr c = t.manager->acquire("all");
        ResourceLink link = c->get("memory");

        std::optional<TestAllocation> a1;
        a1.emplace(link, "A1", 80);
        a1->waitSync();
        std::optional<TestAllocation> a2;
        a2.emplace(link, "A2", 30);
        TestAllocation a3(link, "A3", 20);
        TestAllocation a4(link, "A4", 10);
        a2->assertIncreaseEnqueued();
        a3.assertIncreaseEnqueued();
        a4.assertIncreaseEnqueued();

        // Increase limit: this should allow the two last waiting allocations to proceed
        t.query("CREATE OR REPLACE WORKLOAD all SETTINGS max_memory = 135");
        a2->waitSync();
        a3.waitSync();
        a4.assertIncreaseEnqueued();

        // Decrease limit: this should kill some queries to respect the new limit
        t.query("CREATE OR REPLACE WORKLOAD all SETTINGS max_memory = 40");

        // For now to trigger eviction we need a memory pressure event, so we try increase size of running allocation.
        // The limit kills one allocation at a time (the largest). Each killed allocation must be
        // destroyed to free resources before the limit can kill the next one.
        a3.setSize(21); // it should kill both a1 and a2
        a1->waitKilled();
        a1.reset(); // Free a1's resources so the limit can re-evaluate and kill a2
        a2->waitKilled();
        a2.reset();
        a3.waitSync();

        // There should be enough memory for the last waiting allocation after eviction
        a4.waitSync();
    }
}

// ---------- FairAllocation ---------- //

TEST(SchedulerWorkloadResourceManager, MemoryReservationIncreaseFairnessBetweenWorkloads)
{
    ResourceTest t;

    t.query("CREATE RESOURCE memory (MEMORY RESERVATION)");
    t.query("CREATE WORKLOAD all");
    t.query("CREATE WORKLOAD dev IN all");
    t.query("CREATE WORKLOAD prd IN all");

    for (int i = 0; i < 3; i++)
    {
        TestAllocationArray<8> a(t);
        a.setWorkload("dev", {0, 2, 4, 6});
        a.setWorkload("prd", {1, 3, 5, 7});
        a.insertSequential({1, 1, 1, 1, 1, 1, 1, 1});
        a.setSize({ 50, 40, 20, 20, 50, 30, 10, 15 });


        // Workloads `dev` and `prd` orders their running allocation increases by fair_key (resulting allocation size).
        // Note that all allocations start from size 1 in this test, so total initial size is 4 both for dev and prd.
        // Workload `all` orders its children by usage_key (resulting total size of all allocations in child workload)
        // dev: 10 20 50 50            ~ fair_key
        //      10 30 80 130 <-- (sum) ~ usage_key
        // prd: 15 20 30 40            ~ fair_key
        //      15 35 65 105 <-- (sum) ~ usage_key
        // We also check that parent key is based on target size = `allocated + increase.size`, not current size = `allocated`:
        // * After: 10 15 20 20, we would have dev demanding 30 -> 80, and prd demanding 35 -> 65
        // * so prd wins (65 < 80) while based on current size dev would win (30 < 35)
        // This way of ordering approximates max-min fairness between workloads better.
        a.assertApproveOrder("10 15 20 20 30 50 40 50");
    }
}

TEST(SchedulerWorkloadResourceManager, MemoryReservationIncreaseFairnessBetweenWorkloadsForPendingAllocations)
{
    ResourceTest t;

    t.query("CREATE RESOURCE memory (MEMORY RESERVATION)");
    t.query("CREATE WORKLOAD all");
    t.query("CREATE WORKLOAD dev IN all");
    t.query("CREATE WORKLOAD prd IN all");

    for (int i = 0; i < 3; i++)
    {
        TestAllocationArray<8> a(t);
        a.setWorkload("dev", {0, 2, 4, 6});
        a.setWorkload("prd", {1, 3, 5, 7});
        a.insert({ 50, 40, 20, 20, 50, 30, 10, 15 });

        // Workloads `dev` and `prd` orders their pending allocation by arrival order (FIFO).
        // Workload `all` orders its children by usage_key (resulting total size of all allocations in child workload).
        // dev: 50 20 50  10         FIFO order
        //       0 50 70 120 130 <-- (sum) ~ usage_key
        // prd: 40 20 30  15         FIFO order
        //       0 40 60  90 105 <-- (sum) ~ usage_key
        a.assertApproveOrder("40 50 20 20 30 50 15 10");
    }
}

TEST(SchedulerWorkloadResourceManager, MemoryReservationIncreaseFairnessBetweenWorkloadsForMixedAllocations)
{
    ResourceTest t;

    t.query("CREATE RESOURCE memory (MEMORY RESERVATION)");
    t.query("CREATE WORKLOAD all");
    t.query("CREATE WORKLOAD dev IN all");
    t.query("CREATE WORKLOAD prd IN all");

    for (int i = 0; i < 3; i++)
    {
        TestAllocationArray<8> a(t);
        a.setWorkload("dev", {0, 2, 4, 6});
        a.setWorkload("prd", {1, 3, 5, 7});
        a.insertSequential({ SKIP, SKIP, 1, 1, SKIP, SKIP, 1, 1 });
        a.setSize({ 50, 40, 20, 20, 50, 30, 10, 15 }); // Half of allocations are running, half are pending

        // Workloads `dev` and `prd` orders their pending allocation by arrival order (FIFO) and running allocations by fair_key (resulting allocation size).
        // Pending allocations are considered after all running allocations.
        // Workload `all` orders its children by usage_key (resulting total size of all allocations in child workload)
        // Pending allocations are considered after all running allocations as well.
        //
        // dev: 10r 20r 50p 50p
        //      10  30  30  80   <-- (sum) ~ usage_key (pending size is not included)
        // prd: 15r 20r 40p 30p
        //      15  35  35  75   <-- (sum) ~ usage_key (pending size is not included)
        a.assertApproveOrder("10 15 20 20 50 40 30 50");
    }
}

TEST(SchedulerWorkloadResourceManager, MemoryReservationIncreaseFairnessBetweenWorkloadsWithWeights)
{
    ResourceTest t;

    t.query("CREATE RESOURCE memory (MEMORY RESERVATION)");
    t.query("CREATE WORKLOAD all");
    t.query("CREATE WORKLOAD dev IN all");
    t.query("CREATE WORKLOAD prd IN all SETTINGS weight = 3");

    for (int i = 0; i < 3; i++)
    {
        TestAllocationArray<8> a(t);
        a.setWorkload("dev", {0, 2, 4, 6});
        a.setWorkload("prd", {1, 3, 5, 7});
        a.insertSequential({1, 1, 1, 1, 1, 1, 1, 1});
        a.setSize({ 50, 40, 20, 20, 50, 30, 10, 15 });

        // Workloads `dev` and `prd` orders their running allocation increases by fair_key (resulting allocation size).
        // Note that all allocations start from size 1 in this test, so total initial size is 4 both for dev and prd.
        // Workload `all` orders its children by usage_key (resulting total size of all allocations in child workload)
        // dev: 4 10 20 50 50             ~ fair_key
        //        14 34 84 134 <-- (sum)  ~ usage_key
        // prd: 4 15 20 30 40             ~ fair_key
        //        19 39 69 109 <-- (sum) ~ usage_key
        //        6  13 23 36 <-- (sum/3) ~ usage_key
        a.assertApproveOrder("15 20 10 30 20 40 50 50");
    }
}

TEST(SchedulerWorkloadResourceManager, MemoryReservationKillOrderFairnessBetweenWorkloads)
{
    ResourceTest t;

    t.query("CREATE RESOURCE memory (MEMORY RESERVATION)");
    t.query("CREATE WORKLOAD all SETTINGS max_memory = 213");
    t.query("CREATE WORKLOAD dev IN all");
    t.query("CREATE WORKLOAD prd IN all");
    t.query("CREATE WORKLOAD vip IN all SETTINGS precedence = -1");

    for (int i = 0; i < 3; i++)
    {
        TestAllocationArray<8> a(t);
        a.setWorkload("dev", {0, 1, 2, 3});
        a.setWorkload("prd", {4, 5, 6, 7});
        std::array<ResourceCost, 8> sizes = { 10, 30, 31, 32, 15, 20, 30, 40 };
        a.insertSequential(sizes);

        ClassifierPtr c_vip = t.manager->acquire("vip");
        TestAllocation vip(c_vip->get("memory"), "VIP", 5);
        vip.waitSync();

        // Workload `all` kills its children by usage_key DESC, while `prd` and `dev` kill their allocations by fair_key DESC
        // dev:  32 31 30 10            ~ fair_key
        //      103 71 40 10 <-- (sum) ~ usage_key
        //        3  2  1  0 <-- (idx)
        // prd:  40 30 20 15            ~ fair_key
        //      105 65 35 15 <-- (sum) ~ usage_key
        //        7  6  5  4 <-- (idx)
        ResourceCost vip_size = 5;
        for (size_t idx_to_be_killed : {7, 3, 2, 6, 1, 5, 4, 0})
        {
            vip_size += sizes[idx_to_be_killed];
            vip.setSize(vip_size);
            a.allocations[idx_to_be_killed]->waitKilled();
            a.allocations[idx_to_be_killed].reset(); // Destroy to free resources for vip
            vip.waitSync();
        }
    }
}

TEST(SchedulerWorkloadResourceManager, MemoryReservationPendingDoesNotKillRunningDueToWorkloadFairness)
{
    ResourceTest t;

    t.query("CREATE RESOURCE memory (MEMORY RESERVATION)");
    t.query("CREATE WORKLOAD all SETTINGS max_memory = 100");
    t.query("CREATE WORKLOAD dev IN all");
    t.query("CREATE WORKLOAD prd IN all");

    ClassifierPtr c_dev = t.manager->acquire("dev");
    ClassifierPtr c_prd = t.manager->acquire("prd");
    ResourceLink l_dev = c_dev->get("memory");
    ResourceLink l_prd = c_prd->get("memory");

    for (int i = 0; i < 3; i++)
    {
        TestAllocation a1(l_dev, "D1-running", 60);
        TestAllocation a2(l_dev, "D2-running", 10);
        TestAllocation a3(l_prd, "P3-running", 20);
        a1.waitSync();
        a2.waitSync();
        a3.waitSync();

        // Workload `dev` has 70, which is more than fair 50, so D4 is pending and should not kill others
        TestAllocation a4(l_dev, "D4-pending", 40);

        // Workload `prd` has 20, which is less than fair 50, so P5 should kill `dev` allocations, but it is pending an it CANNOT kill.
        // NOTE: Otherwise, if D1 were to be killed first, then `dev` will have 10 and `prd` has 60, so D4 hits the limit and will kill P5
        // NOTE: This is thrashing: P5 started only to be killed right away. Kill chain: D4 -> P5 -> D1.
        TestAllocation a5(l_prd, "P5-pending", 40);

        a4.assertIncreaseEnqueued();
        a5.assertIncreaseEnqueued();
    }
}

TEST(SchedulerWorkloadResourceManager, MemoryReservationPendingDoesNotKillHigherPrecedence)
{
    ResourceTest t;

    t.query("CREATE RESOURCE memory (MEMORY RESERVATION)");
    t.query("CREATE WORKLOAD all SETTINGS max_memory = 100");
    t.query("CREATE WORKLOAD prd IN all SETTINGS precedence = 1"); // higher precedence (lower value)
    t.query("CREATE WORKLOAD dev IN all SETTINGS precedence = 2"); // lower precedence

    ClassifierPtr c_prd = t.manager->acquire("prd");
    ClassifierPtr c_dev = t.manager->acquire("dev");

    for (int i = 0; i < 3; i++)
    {
        ResourceLink l_prd = c_prd->get("memory");
        ResourceLink l_dev = c_dev->get("memory");

        // Higher-precedence `prd` is running and holds 80.
        TestAllocation prd(l_prd, "PRD-running", 80);
        prd.waitSync();

        // Lower-precedence `dev` wants to start with 30. Admitting it would push the workload over
        // `max_memory` (80 + 30 > 100), but a pending allocation must never evict a higher-precedence
        // running allocation — `dev` must stay pending instead of killing `prd`.
        TestAllocation dev(l_dev, "DEV-pending", 30);

        // Drive an unrelated round-trip through the single-threaded scheduler. Because events are
        // processed in order, by the time this `prd` increase is approved the scheduler has already
        // made its kill-or-not decision for `dev`'s pending increase enqueued above.
        prd.setSize(81);
        prd.waitSync();

        dev.assertIncreaseEnqueued();         // `dev` is still waiting for memory
        EXPECT_NO_THROW(prd.throwReason());   // `prd` was not evicted by the lower-precedence `dev`
    }
}

TEST(SchedulerWorkloadResourceManager, MemoryReservationChangeWorkloadWeight)
{
    ResourceTest t;

    t.query("CREATE RESOURCE memory (MEMORY RESERVATION)");
    t.query("CREATE WORKLOAD all SETTINGS max_memory = 104");
    t.query("CREATE WORKLOAD w0 IN all");
    t.query("CREATE WORKLOAD w1 IN all");
    t.query("CREATE WORKLOAD w2 IN all");
    t.query("CREATE WORKLOAD w3 IN all");
    t.query("CREATE WORKLOAD blocker IN all SETTINGS precedence = -1");

    ClassifierPtr c_blocker = t.manager->acquire("blocker");
    ResourceLink l_blocker = c_blocker->get("memory");

    for (int i = 0; i < 3; i++)
    {
        // For pending allocation (w/o change)
        {
            TestAllocationArray<4> a(t);
            a.setWorkloads({"w0", "w1", "w2", "w3"});
            a.insertSequential({ 10, 40, 20, 30 });
            TestAllocation blocker(l_blocker, "blocker", 4);
            blocker.waitSync();

            TestAllocationArray<4> b(t);
            b.setWorkloads({"w0", "w1", "w2", "w3"}).saveIds().saveMem(false);
            b.insert({ 1, 1, 1, 1 });

            blocker.setSize(0); // Release all memory to allow other allocations to proceed
            b.assertApproveOrder("W0 W2 W3 W1"); // order of initial sizes
        }

        // For pending allocation (w/change)
        {
            TestAllocationArray<4> a(t);
            a.setWorkloads({"w0", "w1", "w2", "w3"});
            a.insertSequential({ 10, 40, 20, 30 });
            TestAllocation blocker(l_blocker, "blocker", 4);
            blocker.waitSync();

            TestAllocationArray<4> b(t);
            b.setWorkloads({"w0", "w1", "w2", "w3"}).saveIds().saveMem(false);
            b.insert({ 1, 1, 1, 1 });

            // Change weight and reorder allocations
            t.query("CREATE OR REPLACE WORKLOAD w0 IN all SETTINGS weight = 2");
            t.query("CREATE OR REPLACE WORKLOAD w1 IN all SETTINGS weight = 10");
            t.query("CREATE OR REPLACE WORKLOAD w2 IN all SETTINGS weight = 0.1");
            t.query("CREATE OR REPLACE WORKLOAD w3 IN all SETTINGS weight = 2");

            blocker.setSize(0); // Release all memory to allow other allocations to proceed
            b.assertApproveOrder("W1 W0 W3 W2"); // order of initial sizes divided by weights: 5, 4, 200, 15
        }

        // Update the weights back for next iteration
        t.query("CREATE OR REPLACE WORKLOAD w0 IN all");
        t.query("CREATE OR REPLACE WORKLOAD w1 IN all");
        t.query("CREATE OR REPLACE WORKLOAD w2 IN all");
        t.query("CREATE OR REPLACE WORKLOAD w3 IN all");
    }
}

// Reparent a workload that still has an active reservation through a FairAllocation level.
// FairAllocation is created internally only when 2+ siblings exist at the same priority, so
// `parent_a` must have multiple children for its internal scheduler to instantiate one.
// The detach path inside `FairAllocation::removeChild` must unlink the moving child from
// all intrusive sets regardless of `allocations > 0`; otherwise `setUsageKey(-1, 0)` would
// chassert on a still-linked node.
TEST(SchedulerWorkloadResourceManager, MemoryReservationReparentFairWithActiveAllocation)
{
    ResourceTest t;

    t.query("CREATE RESOURCE memory (MEMORY RESERVATION)");
    t.query("CREATE WORKLOAD all SETTINGS max_memory = 200");
    t.query("CREATE WORKLOAD parent_a IN all");
    t.query("CREATE WORKLOAD parent_b IN all");
    t.query("CREATE WORKLOAD leaf1 IN parent_a");
    t.query("CREATE WORKLOAD leaf2 IN parent_a"); // forces FairAllocation inside parent_a

    for (int i = 0; i < 3; i++)
    {
        ClassifierPtr c1 = t.manager->acquire("leaf1");
        ClassifierPtr c2 = t.manager->acquire("leaf2");
        ResourceLink link1 = c1->get("memory");
        ResourceLink link2 = c2->get("memory");

        TestAllocation a1(link1, "leaf1-active", 50);
        TestAllocation a2(link2, "leaf2-active", 30);
        a1.waitSync();
        a2.waitSync();

        // Move leaf1 to a different parent while it still holds 50 bytes — this calls
        // FairAllocation::removeChild on parent_a's internal FairAllocation node.
        t.query("CREATE OR REPLACE WORKLOAD leaf1 IN parent_b");

        // The reservation should still be functional under the new parent.
        a1.setSize(20);
        a1.waitSync();

        // Move it back.
        t.query("CREATE OR REPLACE WORKLOAD leaf1 IN parent_a");
        a1.setSize(0);
        a1.waitSync();
        a2.setSize(0);
        a2.waitSync();
    }
}

// ---------- PrecedenceAllocation ---------- //

TEST(SchedulerWorkloadResourceManager, MemoryReservationIncreasePrecedenceBetweenWorkloadsForPendingAllocations)
{
    ResourceTest t;

    t.query("CREATE RESOURCE memory (MEMORY RESERVATION)");
    t.query("CREATE WORKLOAD all");
    t.query("CREATE WORKLOAD dev IN all SETTINGS precedence = 2");
    t.query("CREATE WORKLOAD prd IN all SETTINGS precedence = 1");

    for (int i = 0; i < 3; i++)
    {
        TestAllocationArray<8> a(t);
        a.setWorkload("dev", {0, 2, 4, 6});
        a.setWorkload("prd", {1, 3, 5, 7});
        a.insert({ 50, 40, 20, 20, 50, 30, 10, 15 });

        // Workloads `dev` and `prd` orders their pending allocation by arrival order (FIFO).
        // Workload `all` orders its children by their precedence
        // dev: 50 20 50 10         FIFO order
        // prd: 40 20 30 15         FIFO order
        a.assertApproveOrder("40 20 30 15 50 20 50 10");
    }
}

TEST(SchedulerWorkloadResourceManager, MemoryReservationIncreasePrecedenceBetweenWorkloads)
{
    ResourceTest t;

    t.query("CREATE RESOURCE memory (MEMORY RESERVATION)");
    t.query("CREATE WORKLOAD all");
    t.query("CREATE WORKLOAD dev IN all SETTINGS precedence = 2");
    t.query("CREATE WORKLOAD prd IN all SETTINGS precedence = 1");

    for (int i = 0; i < 3; i++)
    {
        TestAllocationArray<8> a(t);
        a.setWorkload("dev", {0, 2, 4, 6});
        a.setWorkload("prd", {1, 3, 5, 7});
        a.insertSequential({1, 1, 1, 1, 1, 1, 1, 1});
        a.setSize({ 50, 40, 20, 20, 50, 30, 10, 15 });


        // Workloads `dev` and `prd` orders their running allocation increases by fair_key (resulting allocation size).
        // Workload `all` orders its children by their precedence
        // dev: 10 20 50 50            ~ fair_key
        // prd: 15 20 30 40            ~ fair_key
        a.assertApproveOrder("15 20 30 40 10 20 50 50");
    }
}

TEST(SchedulerWorkloadResourceManager, MemoryReservationKillOrderPrecedenceBetweenWorkloads)
{
    ResourceTest t;

    t.query("CREATE RESOURCE memory (MEMORY RESERVATION)");
    t.query("CREATE WORKLOAD all SETTINGS max_memory = 213");
    t.query("CREATE WORKLOAD dev IN all SETTINGS precedence = 2");
    t.query("CREATE WORKLOAD prd IN all SETTINGS precedence = 1");
    t.query("CREATE WORKLOAD vip IN all SETTINGS precedence = -1");

    for (int i = 0; i < 3; i++)
    {
        TestAllocationArray<8> a(t);
        a.setWorkload("dev", {0, 1, 2, 3});
        a.setWorkload("prd", {4, 5, 6, 7});
        std::array<ResourceCost, 8> sizes = { 10, 30, 31, 32, 40, 30, 20, 15 };
        a.insertSequential(sizes);

        ClassifierPtr c_vip = t.manager->acquire("vip");
        TestAllocation vip(c_vip->get("memory"), "VIP", 5);
        vip.waitSync();

        // Workload `all` kills its children based on their priorities, while `prd` and `dev` kill their allocations by fair_key DESC
        // dev:  32 31 30 10            ~ fair_key
        //        3  2  1  0 <-- (idx)
        // prd:  40 30 20 15            ~ fair_key
        //        4  5  6  7 <-- (idx)
        ResourceCost vip_size = 5;
        for (size_t idx_to_be_killed : {3, 2, 1, 0, 4, 5, 6, 7})
        {
            vip_size += sizes[idx_to_be_killed];
            vip.setSize(vip_size);
            a.allocations[idx_to_be_killed]->waitKilled();
            a.allocations[idx_to_be_killed].reset(); // Destroy to free resources for vip
            vip.waitSync();
        }
    }
}

TEST(SchedulerWorkloadResourceManager, MemoryReservationPendingKillRunningDueToWorkloadPrecedence)
{
    ResourceTest t;

    t.query("CREATE RESOURCE memory (MEMORY RESERVATION)");
    t.query("CREATE WORKLOAD all SETTINGS max_memory = 100");
    t.query("CREATE WORKLOAD dev IN all SETTINGS precedence = 2");
    t.query("CREATE WORKLOAD prd IN all SETTINGS precedence = 1");

    ClassifierPtr c_dev = t.manager->acquire("dev");
    ClassifierPtr c_prd = t.manager->acquire("prd");
    ResourceLink l_dev = c_dev->get("memory");
    ResourceLink l_prd = c_prd->get("memory");

    for (int i = 0; i < 3; i++)
    {
        std::optional<TestAllocation> a1;
        a1.emplace(l_dev, "D1-running", 60);
        TestAllocation a2(l_dev, "D2-running", 10);
        TestAllocation a3(l_prd, "P3-running", 20);
        a1->waitSync();
        a2.waitSync();
        a3.waitSync();

        // Workload `dev` has lower precedence and should not kill `prd` allocations
        TestAllocation a4(l_dev, "D4-pending", 40);

        // Workload `prd` has higher precedence, so P5 kills allocation in dev.
        TestAllocation a5(l_prd, "P5-pending", 40);

        a1->waitKilled();
        a1.reset(); // Destroy killed allocation to free resources
        a5.waitSync();
        a4.assertIncreaseEnqueued();

        // Release memory and allow pending allocation to proceed
        a2.setSize(0);
        a4.waitSync();
    }
}

// Reparent a workload through a PrecedenceAllocation level (siblings have different
// precedences in parent_a, forcing a PrecedenceAllocation node) while it still holds an
// active reservation. Without the fix, detach with `allocations > 0` would leave the moving
// child linked in the old parent's `running_children`, blocking the new parent's insertion.
TEST(SchedulerWorkloadResourceManager, MemoryReservationReparentPrecedenceWithActiveAllocation)
{
    ResourceTest t;

    t.query("CREATE RESOURCE memory (MEMORY RESERVATION)");
    t.query("CREATE WORKLOAD all SETTINGS max_memory = 200");
    t.query("CREATE WORKLOAD parent_a IN all");
    t.query("CREATE WORKLOAD parent_b IN all");
    t.query("CREATE WORKLOAD leaf1 IN parent_a SETTINGS precedence = 1");
    t.query("CREATE WORKLOAD leaf2 IN parent_a SETTINGS precedence = 2"); // forces PrecedenceAllocation inside parent_a

    for (int i = 0; i < 3; i++)
    {
        ClassifierPtr c1 = t.manager->acquire("leaf1");
        ClassifierPtr c2 = t.manager->acquire("leaf2");
        ResourceLink link1 = c1->get("memory");
        ResourceLink link2 = c2->get("memory");

        TestAllocation a1(link1, "leaf1-active", 50);
        TestAllocation a2(link2, "leaf2-active", 30);
        a1.waitSync();
        a2.waitSync();

        // Move leaf1 to a different parent while it still holds 50 bytes of memory.
        t.query("CREATE OR REPLACE WORKLOAD leaf1 IN parent_b SETTINGS precedence = 1");

        a1.setSize(20);
        a1.waitSync();

        // Move back.
        t.query("CREATE OR REPLACE WORKLOAD leaf1 IN parent_a SETTINGS precedence = 1");
        a1.setSize(0);
        a1.waitSync();
        a2.setSize(0);
        a2.waitSync();
    }
}

// Change precedence (without changing parent) of a workload with an active reservation.
// For space-shared resources `updateRequiresDetach` returns true on precedence change, so
// this exercises the detach/reattach path through PrecedenceAllocation within the same
// parent node.
TEST(SchedulerWorkloadResourceManager, MemoryReservationChangePrecedenceWithActiveAllocation)
{
    ResourceTest t;

    t.query("CREATE RESOURCE memory (MEMORY RESERVATION)");
    t.query("CREATE WORKLOAD all SETTINGS max_memory = 100");
    t.query("CREATE WORKLOAD A IN all SETTINGS precedence = 1");
    t.query("CREATE WORKLOAD B IN all SETTINGS precedence = 2");

    for (int i = 0; i < 3; i++)
    {
        ClassifierPtr cA = t.manager->acquire("A");
        ClassifierPtr cB = t.manager->acquire("B");
        ResourceLink linkA = cA->get("memory");
        ResourceLink linkB = cB->get("memory");

        TestAllocation a(linkA, "A-active", 50);
        TestAllocation b(linkB, "B-active", 30);
        a.waitSync();
        b.waitSync();

        // Change A's precedence — detach + reattach inside `all`'s PrecedenceAllocation.
        t.query("CREATE OR REPLACE WORKLOAD A IN all SETTINGS precedence = 3");

        a.setSize(20);
        a.waitSync();

        // Restore precedence for the next iteration.
        t.query("CREATE OR REPLACE WORKLOAD A IN all SETTINGS precedence = 1");
        a.setSize(0);
        a.waitSync();
        b.setSize(0);
        b.waitSync();
    }
}

// Regression: a `TestAllocation` (or `MemoryReservation`) created with `initial_size == 0`
// goes directly into `running_allocations` and is never counted in the hierarchy's
// `allocations` counter (no `apply(IncreaseRequest)` ever runs for it). Removing it must not
// propagate a `removing_allocation` decrease — that would underflow `allocations` in this
// queue and every ancestor via `apply(DecreaseRequest)`. With the `chassert(allocations > 0)`
// guard, the bug aborts the process without the fix.
TEST(SchedulerWorkloadResourceManager, MemoryReservationZeroSizeNoCounterUnderflow)
{
    ResourceTest t;

    t.query("CREATE RESOURCE memory (MEMORY RESERVATION)");
    t.query("CREATE WORKLOAD all SETTINGS max_memory = 100");

    ClassifierPtr c = t.manager->acquire("all");
    ResourceLink link = c->get("memory");

    // Repeating exercises the path: each cycle inserts a never-admitted zero-cost allocation
    // and then removes it. Without the fix the underflow accumulates and the chassert in
    // `apply(DecreaseRequest)` fires on the first iteration.
    for (int i = 0; i < 4; ++i)
    {
        TestAllocation a(link, "zero", 0);
        a.waitSync();
    }
}

// Regression: a zero-reserve allocation that grew, shrank back to 0, then grew again must not
// re-fire `Kind::Initial`. The previous predicate `allocation.allocated == 0` would do so and
// double-increment `allocations` in the queue and parents, silently leaking the counter.
TEST(SchedulerWorkloadResourceManager, MemoryReservationShrinkThenGrowDoesNotReadmit)
{
    ResourceTest t;
    t.query("CREATE RESOURCE memory (MEMORY RESERVATION)");
    t.query("CREATE WORKLOAD all SETTINGS max_memory = 100");

    ClassifierPtr c = t.manager->acquire("all");
    ResourceLink link = c->get("memory");

    {
        TestAllocation a(link, "z", 0);
        a.setSize(10);
        a.waitSync();
        a.setSize(0);
        a.waitSync();
        a.setSize(5);
        a.waitSync();
        a.setSize(0);
        a.waitSync();
        // Destructor below removes the allocation. With the bug, the queue's `allocations`
        // counter would be left at `1` (incremented twice, decremented once).
    }

    // Verify no leak: every space-shared node in the tree must report `allocations == 0`.
    t.manager->forEachNode([&](const String &, const String & path, ISchedulerNode * node)
    {
        if (auto * ss = dynamic_cast<ISpaceSharedNode *>(node))
            EXPECT_EQ(ss->allocations, 0u) << "leaked counter in node '" << path << "'";
    });
}

// Regression: `CREATE OR REPLACE RESOURCE` must clear role-name fields that the previous
// definition owned, and must reject changes to the resource's cost unit.
TEST(SchedulerWorkloadResourceManager, CreateOrReplaceResourceChangesRoleAndRejectsUnitChange)
{
    ResourceTest t;

    // Initial: r1 owns MASTER THREAD (CostUnit::CPUNanosecond).
    t.query("CREATE RESOURCE r1 (MASTER THREAD)");

    // Replace within the same unit. The fix must drop r1's MASTER THREAD ownership; without it
    // `master_thread_resource` would still point to "r1" and r2 below could not claim the role.
    t.query("CREATE OR REPLACE RESOURCE r1 (WORKER THREAD)");

    t.query("CREATE RESOURCE r2 (MASTER THREAD)");

    t.query("DROP RESOURCE r1");
    t.query("DROP RESOURCE r2");

    // Cost-unit change must be rejected — the scheduler hierarchy is built per unit and would
    // silently end up with mismatched scheduler/link types in release builds.
    t.query("CREATE RESOURCE r3 (QUERY)");
    EXPECT_THROW(t.query("CREATE OR REPLACE RESOURCE r3 (MEMORY RESERVATION)"), DB::Exception);
    t.query("DROP RESOURCE r3");
}

TEST(SchedulerWorkloadResourceManager, WorkloadSettingsMaxMemoryRatio)
{
    // `max_memory_ratio` alone — sets `max_memory` to `ratio * host_RAM`.
    {
        WorkloadSettings ws;
        ASTCreateWorkloadQuery::SettingsChanges changes;
        changes.emplace_back("max_memory_ratio", Field(Float64(0.001)), "");
        ws.initFromChanges(changes);

        Int64 host_ram = static_cast<Int64>(getMemoryAmountOrZero());
        ASSERT_GT(host_ram, 0) << "Test host must report a non-zero memory amount";
        Int64 expected = static_cast<Int64>(0.001 * static_cast<Float64>(host_ram));
        EXPECT_GT(expected, 0);
        EXPECT_EQ(ws.max_memory, expected);
    }

    // `max_memory` exact + small `max_memory_ratio` — the smaller one wins (the exact, here).
    {
        WorkloadSettings ws;
        ASTCreateWorkloadQuery::SettingsChanges changes;
        changes.emplace_back("max_memory", Field(Int64(1024)), "");
        changes.emplace_back("max_memory_ratio", Field(Float64(0.5)), "");
        ws.initFromChanges(changes);
        // `0.5 * host_RAM` is overwhelmingly larger than 1024, so the exact value wins.
        EXPECT_EQ(ws.max_memory, 1024);
    }

    // No memory settings — stays unlimited.
    {
        WorkloadSettings ws;
        ASTCreateWorkloadQuery::SettingsChanges changes;
        ws.initFromChanges(changes);
        EXPECT_EQ(ws.max_memory, WorkloadSettings::unlimited);
    }

    // `max_memory_ratio = 0` — does not constrain.
    {
        WorkloadSettings ws;
        ASTCreateWorkloadQuery::SettingsChanges changes;
        changes.emplace_back("max_memory_ratio", Field(Float64(0)), "");
        ws.initFromChanges(changes);
        EXPECT_EQ(ws.max_memory, WorkloadSettings::unlimited);
    }

    // Huge ratio — float result is outside `Int64` range. Must clamp to `unlimited` instead of
    // triggering UB on conversion (which previously could produce a negative/garbage limit).
    {
        WorkloadSettings ws;
        ASTCreateWorkloadQuery::SettingsChanges changes;
        changes.emplace_back("max_memory_ratio", Field(Float64(1e100)), "");
        ws.initFromChanges(changes);
        EXPECT_EQ(ws.max_memory, WorkloadSettings::unlimited);
    }
}

TEST(SchedulerWorkloadResourceManager, WorkloadSettingsAdmissionThreshold)
{
    auto parse = [](std::initializer_list<std::pair<String, Field>> settings)
    {
        WorkloadSettings ws;
        ASTCreateWorkloadQuery::SettingsChanges changes;
        for (const auto & [name, value] : settings)
            changes.emplace_back(name, value, "");
        ws.initFromChanges(changes);
        return ws;
    };

    EXPECT_EQ(parse({}).max_memory_before_queue, WorkloadSettings::unlimited);
    EXPECT_FALSE(parse({}).hasAllocationLimit(CostUnit::MemoryByte));

    // The threshold alone needs an `AllocationLimit` node
    auto exact = parse({{"max_memory_before_queue", Field(Int64(300))}});
    EXPECT_EQ(exact.max_memory_before_queue, 300);
    EXPECT_TRUE(exact.hasAllocationLimit(CostUnit::MemoryByte));
    EXPECT_EQ(exact.getAdmissionAllocationLimit(CostUnit::MemoryByte), 300);

    // The ratio is a fraction of `max_memory` and the smaller value wins
    EXPECT_EQ(parse({{"max_memory", Field(Int64(1000))}, {"max_memory_to_queue_ratio", Field(Float64(0.4))}}).max_memory_before_queue, 400);
    EXPECT_EQ(parse({{"max_memory", Field(Int64(1000))}, {"max_memory_before_queue", Field(Int64(300))},
        {"max_memory_to_queue_ratio", Field(Float64(0.4))}}).max_memory_before_queue, 300);

    // Without `max_memory` the ratio has no base
    EXPECT_EQ(parse({{"max_memory_to_queue_ratio", Field(Float64(0.4))}}).max_memory_before_queue, WorkloadSettings::unlimited);

    EXPECT_THROW(parse({{"max_memory_to_queue_ratio", Field(Float64(1.5))}}), DB::Exception);
}

TEST(SchedulerWorkloadResourceManager, WorkloadSettingsPerResourceScheduler)
{
    // `scheduler` can be chosen per resource via the `FOR <resource>` clause (e.g. a different
    // algorithm for CPU and IO). A resource-specific value wins for that resource; a resource with
    // no specific value falls back to the workload-wide (regular) value, otherwise the `fifo`
    // default. This resolution is what lets `WorkloadResourceManager` build each resource's leaf
    // with its own algorithm.
    ASTCreateWorkloadQuery::SettingsChanges changes;
    changes.emplace_back("scheduler", Field(String("fair")), "cpu");
    changes.emplace_back("scheduler", Field(String("las")), "io");
    changes.emplace_back("scheduler", Field(String("priority")), ""); // workload-wide value

    {
        WorkloadSettings ws;
        ws.initFromChanges(changes, "cpu");
        EXPECT_EQ(ws.scheduler, "fair");
    }
    {
        WorkloadSettings ws;
        ws.initFromChanges(changes, "io");
        EXPECT_EQ(ws.scheduler, "las");
    }
    {
        WorkloadSettings ws;
        ws.initFromChanges(changes, "other"); // no FOR-specific value → workload-wide value
        EXPECT_EQ(ws.scheduler, "priority");
    }
    {
        WorkloadSettings ws;
        ASTCreateWorkloadQuery::SettingsChanges none;
        ws.initFromChanges(none);
        EXPECT_EQ(ws.scheduler, "fifo"); // default when unset
    }
}

TEST(SchedulerWorkloadResourceManager, CpuLeafUsesConfiguredSchedulerLikeIO)
{
    // The `scheduler` setting applies to a CPU leaf exactly as to an IO leaf. Other units always run fifo.
    using Traits = WorkloadNodeTraits<ITimeSharedNode>;

    WorkloadSettings ws;
    ws.scheduler = "fair";
    EXPECT_EQ(Traits::schedulerFor(ws, CostUnit::CPUNanosecond), SchedulerAlgorithm::Fair);
    EXPECT_EQ(Traits::schedulerFor(ws, CostUnit::IOByte), SchedulerAlgorithm::Fair);
    EXPECT_EQ(Traits::schedulerFor(ws, CostUnit::QuerySlot), SchedulerAlgorithm::Fifo);
}

TEST(SchedulerWorkloadResourceManager, WorkloadSettingsMaxConcurrentThreadsRatioToCores)
{
    const Int64 cores = static_cast<Int64>(getNumberOfCPUCoresToUse());
    ASSERT_GT(cores, 0) << "Test host must report a non-zero core count";

    // In-range ratio — resolves to `ratio * cores`, unaffected by the clamp.
    {
        WorkloadSettings ws;
        ASTCreateWorkloadQuery::SettingsChanges changes;
        changes.emplace_back("max_concurrent_threads_ratio_to_cores", Field(Float64(2.5)), "");
        ws.initFromChanges(changes);
        EXPECT_EQ(ws.max_concurrent_threads, static_cast<Int64>(2.5 * static_cast<Float64>(cores)));
    }

    // Ratios whose product with the core count exceeds `Int64` range must clamp to `unlimited`
    // instead of narrowing a float outside the destination range, which is undefined behaviour and
    // could yield a negative or garbage limit.
    for (Float64 ratio : {9223372036854775807.0, 1e19, 1e100, std::numeric_limits<Float64>::max()})
    {
        WorkloadSettings ws;
        ASTCreateWorkloadQuery::SettingsChanges changes;
        changes.emplace_back("max_concurrent_threads_ratio_to_cores", Field(ratio), "");
        ws.initFromChanges(changes);
        EXPECT_EQ(ws.max_concurrent_threads, WorkloadSettings::unlimited) << "ratio = " << ratio;
    }

    // The reported input arrived as an integer literal, which takes the `UInt64` branch of
    // `getFloat64` and so bypasses its finiteness check entirely.
    {
        WorkloadSettings ws;
        ASTCreateWorkloadQuery::SettingsChanges changes;
        changes.emplace_back("max_concurrent_threads_ratio_to_cores", Field(UInt64(9223372036854775807ULL)), "");
        ws.initFromChanges(changes);
        EXPECT_EQ(ws.max_concurrent_threads, WorkloadSettings::unlimited);
    }

    // A smaller exact limit still wins over the saturated ratio limit.
    {
        WorkloadSettings ws;
        ASTCreateWorkloadQuery::SettingsChanges changes;
        changes.emplace_back("max_concurrent_threads", Field(Int64(4)), "");
        changes.emplace_back("max_concurrent_threads_ratio_to_cores", Field(Float64(1e100)), "");
        ws.initFromChanges(changes);
        EXPECT_EQ(ws.max_concurrent_threads, 4);
    }

    // Zero ratio does not constrain.
    {
        WorkloadSettings ws;
        ASTCreateWorkloadQuery::SettingsChanges changes;
        changes.emplace_back("max_concurrent_threads_ratio_to_cores", Field(Float64(0)), "");
        ws.initFromChanges(changes);
        EXPECT_EQ(ws.max_concurrent_threads, WorkloadSettings::unlimited);
    }
}

// The config/Keeper load path (setOwnEntities) must enforce the same setting-value contract as the
// SQL path (storeEntity). Regression: it previously ran only the `FOR <resource>` unit check, so an
// invalid value loaded from config/Keeper was accepted and only surfaced later, when the scheduler
// node was built.
TEST(SchedulerWorkloadResourceManager, ConfigLoadValidatesWorkloadSettings)
{
    {
        ResourceTest t;
        // Bad value in a `... FOR <resource>` clause (the reported case).
        EXPECT_THROW(
            t.loadConfig(
                "CREATE RESOURCE cpu (MASTER THREAD, WORKER THREAD);\n"
                "CREATE WORKLOAD all SETTINGS scheduler = 'bogus' FOR cpu"),
            DB::Exception);
    }
    {
        ResourceTest t;
        // Bad value in the base settings.
        EXPECT_THROW(
            t.loadConfig("CREATE WORKLOAD all SETTINGS scheduler = 'nope'"),
            DB::Exception);
    }
    {
        ResourceTest t;
        // A valid config loads without error.
        EXPECT_NO_THROW(
            t.loadConfig(
                "CREATE RESOURCE cpu (MASTER THREAD, WORKER THREAD);\n"
                "CREATE WORKLOAD all SETTINGS scheduler = 'fair' FOR cpu"));
    }
    {
        ResourceTest t;
        // Forward-compat: an unknown setting NAME loaded from config/Keeper/disk is tolerated (the
        // load path passes throw_on_unknown_setting=false, matching the runtime NodeInfo parser), so
        // a newer node's entity does not make an older node reject the whole workload.
        EXPECT_NO_THROW(
            t.loadConfig("CREATE WORKLOAD all SETTINGS some_future_setting = 5"));
    }
    {
        ResourceTest t;
        // A `FOR <resource>` clause must target an existing RESOURCE, not a workload (parity with
        // storeEntity's forEachReference check).
        EXPECT_THROW(
            t.loadConfig(
                "CREATE WORKLOAD all;\n"
                "CREATE WORKLOAD bad IN all SETTINGS scheduler = 'fair' FOR all"),
            DB::Exception);
    }
    {
        ResourceTest t;
        // A `FOR <resource>` clause targeting a missing entity is rejected.
        EXPECT_THROW(
            t.loadConfig("CREATE WORKLOAD all SETTINGS scheduler = 'fair' FOR missing_resource"),
            DB::Exception);
    }
}

// A workload and a resource of the same name swapped in one load: the workload is dropped after its children leave it
TEST(SchedulerWorkloadResourceManager, WorkloadReplacedByResourceOutlivesItsChildren)
{
    ResourceTest t;
    t.sql_storage->loadFromString("CREATE RESOURCE io (READ DISK d); CREATE WORKLOAD a; CREATE WORKLOAD b IN a");
    t.sql_storage->loadFromString("CREATE RESOURCE io (READ DISK d); CREATE RESOURCE a (WRITE DISK d); CREATE WORKLOAD b SETTINGS weight = 2 FOR a");

    bool has_b_in_a = false;
    t.manager->forEachNode([&](const String & resource, const String & path, ISchedulerNode *)
    {
        if (resource == "a" && path.ends_with("/b"))
            has_b_in_a = true;
    });
    EXPECT_TRUE(has_b_in_a);
}

// A resource and a workload of the same name swapped in one load: the workload is created before its new children
TEST(SchedulerWorkloadResourceManager, ResourceReplacedByWorkloadPrecedesItsChildren)
{
    ResourceTest t;
    t.sql_storage->loadFromString("CREATE RESOURCE io (READ DISK d); CREATE RESOURCE a (WRITE DISK d); CREATE WORKLOAD b SETTINGS weight = 2 FOR a");
    t.sql_storage->loadFromString("CREATE RESOURCE io (READ DISK d); CREATE WORKLOAD a; CREATE WORKLOAD b IN a");
    EXPECT_FALSE(t.manager->hasResource("a"));
    EXPECT_TRUE(hasWorkloadNodeUnder(t, "io", "a", "b"));
}

// Unit-test coverage for the lazy-allocation path in CPULeaseAllocation
// (current_max_slots gated schedule + setMax growth). Higher-level fairness /
// preemption behaviour is exercised by the PreemptiveCPUScheduling* tests above;
// these are focused on the new `initial_max_slots` constructor argument and the
// `setMax` override added by PR #102928.
namespace
{
    // Poll until predicate returns true or the timeout elapses. Returns the
    // final predicate value so the caller can assert on it. Used to let the
    // scheduler's event-queue thread make progress (grants arrive asynchronously).
    template <typename Pred>
    bool waitFor(Pred pred, std::chrono::milliseconds timeout = std::chrono::seconds(5))
    {
        auto deadline = std::chrono::steady_clock::now() + timeout;
        while (std::chrono::steady_clock::now() < deadline)
        {
            if (pred())
                return true;
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        return pred();
    }

    CPULeaseSettings makeLeaseSettings(const String & workload)
    {
        CPULeaseSettings settings;
        settings.workload = workload;
        // No preemption timeout — these tests never let a lease run out of credit, so
        // we don't want a wall-clock timer kicking in and failing the test on slow CI.
        settings.preemption_timeout = std::chrono::milliseconds::max();
        return settings;
    }
}

TEST(SchedulerWorkloadResourceManager, PreemptiveCPUSchedulingLazyStartsAtInitialMax)
{
    ResourceTest t;
    t.query("CREATE RESOURCE cpu (MASTER THREAD, WORKER THREAD)");
    t.query("CREATE WORKLOAD all");

    t.async("all", "cpu", "cpu", [&](ResourceLink master_link, ResourceLink worker_link)
    {
        // max_threads=5 caps the request chain; initial_max_slots=1 says
        // "only request one slot up front — caller will grow via setMax".
        auto lease = std::make_shared<CPULeaseAllocation>(
            /*max_threads=*/5, master_link, worker_link, makeLeaseSettings("all"), /*initial_max_slots=*/1);

        // The initial schedule() enqueued one request — wait for the grant.
        auto first = lease->acquire();
        ASSERT_TRUE(first);

        // No more slots should be granted, since current_max_slots == 1 and we
        // never consume / call setMax. Holding `first` keeps `granted` at 0 and
        // `allocated` at 1 (== current_max_slots), so schedule() bails on every
        // chance. Verify by busy-trying for a short window — none should succeed.
        bool extra_granted = false;
        waitFor([&] {
            if (auto extra = lease->tryAcquire())
            {
                extra_granted = true;
                return true;
            }
            return false;
        }, std::chrono::milliseconds(50));
        EXPECT_FALSE(extra_granted) << "Lazy lease handed out a slot beyond initial_max_slots=1";

        // No pending request either — the chain stopped after the first grant.
        EXPECT_FALSE(lease->isRequesting());
    });

    t.wait();
}

TEST(SchedulerWorkloadResourceManager, PreemptiveCPUSchedulingLazySetMaxGrows)
{
    ResourceTest t;
    t.query("CREATE RESOURCE cpu (MASTER THREAD, WORKER THREAD)");
    t.query("CREATE WORKLOAD all");

    t.async("all", "cpu", "cpu", [&](ResourceLink master_link, ResourceLink worker_link)
    {
        auto lease = std::make_shared<CPULeaseAllocation>(
            /*max_threads=*/5, master_link, worker_link, makeLeaseSettings("all"), /*initial_max_slots=*/1);

        // Acquire the master slot first (consuming the initial grant).
        auto master = lease->acquire();
        ASSERT_TRUE(master);

        // Grow the ceiling to 4. setMax should kick off scheduling for the
        // additional capacity; the grant chain in grantImpl then fills up to
        // current_max_slots=4 one request at a time.
        lease->setMax(4);

        // Wait for three more slots to land (one per additional grant). We
        // accumulate them so they don't trigger consume() during teardown.
        std::vector<AcquiredSlotPtr> workers;
        bool got_all = waitFor([&] {
            while (auto slot = lease->tryAcquire())
                workers.push_back(std::move(slot));
            return workers.size() >= 3;
        });
        ASSERT_TRUE(got_all) << "Got only " << workers.size() << " of 3 expected worker slots after setMax(4)";
        EXPECT_EQ(workers.size(), 3u);

        // current_max_slots reached — no more grants should appear.
        EXPECT_FALSE(lease->isRequesting());
    });

    t.wait();
}

TEST(SchedulerWorkloadResourceManager, PreemptiveCPUSchedulingLazySetMaxClampedByMaxThreads)
{
    ResourceTest t;
    t.query("CREATE RESOURCE cpu (MASTER THREAD, WORKER THREAD)");
    t.query("CREATE WORKLOAD all");

    t.async("all", "cpu", "cpu", [&](ResourceLink master_link, ResourceLink worker_link)
    {
        // max_threads=2 is the hard cap (sizes the internal `requests` ring buffer
        // and `threads` bitsets). setMax must never let the working set exceed it.
        auto lease = std::make_shared<CPULeaseAllocation>(
            /*max_threads=*/2, master_link, worker_link, makeLeaseSettings("all"), /*initial_max_slots=*/1);

        auto master = lease->acquire();
        ASSERT_TRUE(master);

        // Ask for more than max_threads. Implementation clamps to max_threads.
        lease->setMax(100);

        // We should be able to acquire one more slot (total 2 = max_threads), no more.
        std::vector<AcquiredSlotPtr> workers;
        bool got_one_more = waitFor([&] {
            while (auto slot = lease->tryAcquire())
                workers.push_back(std::move(slot));
            return !workers.empty();
        });
        ASSERT_TRUE(got_one_more);

        // Verify the chain has stopped — we shouldn't see additional requests
        // even with a wide setMax target.
        bool extra_granted = false;
        waitFor([&] {
            if (auto extra = lease->tryAcquire())
            {
                extra_granted = true;
                workers.push_back(std::move(extra));
                return true;
            }
            return false;
        }, std::chrono::milliseconds(50));
        EXPECT_FALSE(extra_granted) << "Clamp ignored — got more than max_threads=2 slots";
        EXPECT_EQ(workers.size(), 1u);
        EXPECT_FALSE(lease->isRequesting());
    });

    t.wait();
}

TEST(SchedulerWorkloadResourceManager, PreemptiveCPUSchedulingLazySetMaxShrinkDoesNotReclaim)
{
    ResourceTest t;
    t.query("CREATE RESOURCE cpu (MASTER THREAD, WORKER THREAD)");
    t.query("CREATE WORKLOAD all");

    t.async("all", "cpu", "cpu", [&](ResourceLink master_link, ResourceLink worker_link)
    {
        auto lease = std::make_shared<CPULeaseAllocation>(
            /*max_threads=*/5, master_link, worker_link, makeLeaseSettings("all"), /*initial_max_slots=*/1);

        auto master = lease->acquire();
        ASSERT_TRUE(master);

        // Grow to 3 and collect both extra slots.
        lease->setMax(3);
        std::vector<AcquiredSlotPtr> workers;
        bool got_two_more = waitFor([&] {
            while (auto slot = lease->tryAcquire())
                workers.push_back(std::move(slot));
            return workers.size() >= 2;
        });
        ASSERT_TRUE(got_two_more);

        // Shrink to 1. Already-acquired slots remain valid (we hold three).
        // The shrink only caps future grants — no in-flight request was enqueued
        // here (chain ended when allocated reached current_max_slots), so nothing
        // to cancel.
        lease->setMax(1);
        EXPECT_TRUE(master);
        EXPECT_EQ(workers.size(), 2u);
        EXPECT_FALSE(lease->isRequesting());

        // Trying for more should still fail — nothing got granted because
        // allocated >= current_max_slots(=1) immediately on entry to schedule().
        bool extra_granted = false;
        waitFor([&] {
            if (auto extra = lease->tryAcquire())
            {
                extra_granted = true;
                workers.push_back(std::move(extra));
                return true;
            }
            return false;
        }, std::chrono::milliseconds(50));
        EXPECT_FALSE(extra_granted);
    });

    t.wait();
}

TEST(SchedulerWorkloadResourceManager, PreemptiveCPUSchedulingEagerDefaultIsUnchanged)
{
    ResourceTest t;
    t.query("CREATE RESOURCE cpu (MASTER THREAD, WORKER THREAD)");
    t.query("CREATE WORKLOAD all");

    t.async("all", "cpu", "cpu", [&](ResourceLink master_link, ResourceLink worker_link)
    {
        // No `initial_max_slots` argument: existing callers (and the pre-this-PR
        // codepath via use_concurrency_control eager rollback) must continue to
        // request all `max_threads` slots up front.
        auto lease = std::make_shared<CPULeaseAllocation>(
            /*max_threads=*/3, master_link, worker_link, makeLeaseSettings("all"));

        // We should be able to drain all max_threads slots without ever calling setMax.
        std::vector<AcquiredSlotPtr> slots;
        if (auto first = lease->acquire())
            slots.push_back(std::move(first));
        bool got_all = waitFor([&] {
            while (auto slot = lease->tryAcquire())
                slots.push_back(std::move(slot));
            return slots.size() >= 3;
        });
        ASSERT_TRUE(got_all) << "Eager default lease granted only " << slots.size() << "/3 slots";
        EXPECT_EQ(slots.size(), 3u);
    });

    t.wait();
}

// Shared with in-flight handlers, so it must outlive every subscriber that owns a subscription.
struct UnsubscribeProbe
{
    std::mutex mutex;
    std::condition_variable blocker_entered_cv;
    bool blocker_entered = false;
    std::condition_variable release_cv;
    bool release_blocker = false;
    std::chrono::seconds blocker_hold{2};
    std::atomic<bool> armed{false};
    std::atomic<int> blocker_in_flight{0};
    std::atomic<int> unsubscribed_handler_calls{0};
    std::atomic<int> live_handler_calls{0};
};

// Captures `this` in its handler, like every real subscriber of getAllEntitiesAndSubscribe.
// `subscription` is declared last, so it is destroyed before any state the handler reads.
struct UnsubscribeTestSubscriber
{
    enum class Role
    {
        Blocker, // holds the notification inside the handler for a while
        CountUnsubscribed, // increments unsubscribed_handler_calls
        CountLive, // increments live_handler_calls
    };

    UnsubscribeTestSubscriber(WorkloadEntityTestStorage & storage, std::shared_ptr<UnsubscribeProbe> probe_, Role role_)
        : probe(std::move(probe_)), role(role_)
    {
        subscription = storage.getAllEntitiesAndSubscribe(
            [this, shared_probe = probe] (const std::vector<IWorkloadEntityStorage::Event> &)
            {
                // Reading a member is what makes the `this` capture load-bearing.
                if (state.empty())
                    return;

                if (!shared_probe->armed.load())
                    return;

                switch (role)
                {
                    case Role::Blocker:
                    {
                        shared_probe->blocker_in_flight.fetch_add(1);
                        {
                            std::lock_guard lock{shared_probe->mutex};
                            shared_probe->blocker_entered = true;
                        }
                        shared_probe->blocker_entered_cv.notify_all();
                        // Held until the test releases it, or for blocker_hold if the test has nothing to signal.
                        {
                            std::unique_lock lock{shared_probe->mutex};
                            shared_probe->release_cv.wait_for(
                                lock, shared_probe->blocker_hold, [&] { return shared_probe->release_blocker; });
                        }
                        shared_probe->blocker_in_flight.fetch_sub(1);
                        break;
                    }
                    case Role::CountUnsubscribed:
                        shared_probe->unsubscribed_handler_calls.fetch_add(1);
                        break;
                    case Role::CountLive:
                        shared_probe->live_handler_calls.fetch_add(1);
                        break;
                }
            });
    }

    std::shared_ptr<UnsubscribeProbe> probe;
    Role role;
    String state = "subscribed";
    scope_guard subscription;
};

// Blocks until the blocker handler is provably inside its window.
static bool waitForBlocker(UnsubscribeProbe & probe)
{
    std::unique_lock lock{probe.mutex};
    return probe.blocker_entered_cv.wait_for(lock, std::chrono::seconds(60), [&] { return probe.blocker_entered; });
}

TEST(SchedulerWorkloadResourceManager, UnsubscribeWaitsForInFlightNotification)
{
    WorkloadEntityTestStorage storage;
    auto probe = std::make_shared<UnsubscribeProbe>();
    auto blocker = std::make_unique<UnsubscribeTestSubscriber>(
        storage, probe, UnsubscribeTestSubscriber::Role::Blocker);

    // The initial handler(current_state) call already happened above, with `armed == false`.
    probe->armed.store(true);

    ThreadFromGlobalPool notifier([&storage]
    {
        storage.executeQuery("CREATE RESOURCE res1 (WRITE DISK disk1, READ DISK disk1)");
    });

    EXPECT_TRUE(waitForBlocker(*probe)) << "Handler never started, so the barrier was never exercised";
    EXPECT_EQ(probe->blocker_in_flight.load(), 1) << "Handler is not in flight, so the barrier was never exercised";

    // Destroys the scope_guard returned by getAllEntitiesAndSubscribe.
    // The handler must still be running when unsubscribe is entered, so only the blocked thread could signal a release.
    blocker.reset();

    EXPECT_EQ(probe->blocker_in_flight.load(), 0) << "Unsubscribe returned while the handler was still running";

    notifier.join();
}

TEST(SchedulerWorkloadResourceManager, UnsubscribeSkipsHandlerNotYetReached)
{
    WorkloadEntityTestStorage storage;
    auto probe = std::make_shared<UnsubscribeProbe>();

    // Subscription order is notification order, so the blocker holds the notification before it
    // reaches the two handlers below.
    auto blocker = std::make_unique<UnsubscribeTestSubscriber>(
        storage, probe, UnsubscribeTestSubscriber::Role::Blocker);
    auto unsubscribed = std::make_unique<UnsubscribeTestSubscriber>(
        storage, probe, UnsubscribeTestSubscriber::Role::CountUnsubscribed);
    auto live = std::make_unique<UnsubscribeTestSubscriber>(
        storage, probe, UnsubscribeTestSubscriber::Role::CountLive);

    // A deadlock escape that must never fire; the release after the unsubscribe below ends the hold.
    probe->blocker_hold = std::chrono::seconds(60);
    probe->armed.store(true);

    ThreadFromGlobalPool notifier([&storage]
    {
        storage.executeQuery("CREATE RESOURCE res1 (WRITE DISK disk1, READ DISK disk1)");
    });

    EXPECT_TRUE(waitForBlocker(*probe)) << "Blocker handler never started, so nothing was exercised";

    // The notifier already copied all three handlers out of the list and is parked in the first
    // one, so this unsubscribe cannot wait for anything and must return immediately.
    // Only the guard is dropped: the subscriber stays alive so that a handler invoked in breach of
    // the contract reads live state and fails the assertion below instead of reading freed memory.
    unsubscribed->subscription.reset();

    {
        std::lock_guard lock{probe->mutex};
        probe->release_blocker = true;
    }
    probe->release_cv.notify_all();

    notifier.join();

    EXPECT_EQ(probe->live_handler_calls.load(), 1)
        << "The notification never reached the handlers after the blocker, so the assertion below is vacuous";
    EXPECT_EQ(probe->unsubscribed_handler_calls.load(), 0)
        << "A handler was called after its subscription guard had already been destroyed";
}

namespace
{

/// Waits until `count` allocations are pending in the queue behind `link`.
void waitPendingAllocations(ResourceLink link, UInt64 count)
{
    auto & queue = static_cast<AllocationQueue &>(*link.allocation_queue);
    while (queue.getPending() != count)
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
}

/// Runs a zero-size memory reservation (a query with `reserve_memory = 0`) in a separate thread.
struct WaitingQuery
{
    std::atomic<bool> admitted{false};
    std::atomic<bool> failed{false};
    String failure; /// Written before `failed` is set
    std::promise<void> release;
    std::thread thread;

    WaitingQuery(ResourceLink link, const String & name)
        : thread([this, link, name, released = release.get_future()]
        {
            try
            {
                MemoryReservation reservation(link, name, 0, 1, std::chrono::steady_clock::now() + std::chrono::seconds(60));
                admitted = true;
                released.wait();
            }
            catch (...)
            {
                failure = getCurrentExceptionMessage(/* with_stacktrace = */ false);
                failed = true;
            }
        })
    {}

    ~WaitingQuery()
    {
        release.set_value();
        thread.join();
    }

    void waitAdmitted() const
    {
        while (!admitted && !failed)
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        EXPECT_FALSE(failed) << failure;
    }
};

std::chrono::steady_clock::time_point deadlineIn(std::chrono::milliseconds timeout)
{
    return std::chrono::steady_clock::now() + timeout;
}

}

TEST(SchedulerWorkloadResourceManager, MemoryReservationAdmissionThreshold)
{
    ResourceTest t;

    t.query("CREATE RESOURCE memory (MEMORY RESERVATION)");
    t.query("CREATE WORKLOAD all SETTINGS max_memory = 1000, max_memory_before_queue = 500");

    ClassifierPtr c = t.manager->acquire("all");
    ResourceLink link = c->get("memory");

    TestAllocation a(link, "a", 400);
    a.waitSync();

    // Not above the threshold: a new query is admitted right away
    {
        MemoryReservation below(link, "below", 0, 1, deadlineIn(std::chrono::seconds(60)));
    }

    // The threshold does not limit the growth of a running query
    a.setSize(600);
    a.waitSync();

    // Above the threshold: a new query waits, even with zero reservation
    WaitingQuery waiting(link, "waiting");
    waitPendingAllocations(link, 1);
    EXPECT_FALSE(waiting.admitted);

    // A running query keeps growing while a new query waits
    a.setSize(700);
    a.waitSync();
    EXPECT_FALSE(waiting.admitted);

    // Releasing memory down to the threshold admits the waiting query
    a.setSize(500);
    a.waitSync();
    waiting.waitAdmitted();
}

TEST(SchedulerWorkloadResourceManager, MemoryReservationAdmissionThresholdTimeoutAndQueueLimit)
{
    ResourceTest t;

    t.query("CREATE RESOURCE memory (MEMORY RESERVATION)");
    t.query("CREATE WORKLOAD all SETTINGS max_memory = 1000, max_memory_before_queue = 500, max_waiting_queries = 1");

    ClassifierPtr c = t.manager->acquire("all");
    ResourceLink link = c->get("memory");

    TestAllocation a(link, "a", 600);
    a.waitSync();

    try
    {
        MemoryReservation late(link, "late", 0, 1, deadlineIn(std::chrono::milliseconds(50)));
        FAIL() << "Expected the admission to time out";
    }
    catch (const DB::Exception & e)
    {
        ASSERT_EQ(e.code(), ErrorCodes::MEMORY_RESERVATION_ACQUISITION_TIMEOUT);
    }

    WaitingQuery waiting(link, "waiting");
    waitPendingAllocations(link, 1);
    try
    {
        MemoryReservation rejected(link, "rejected", 0, 1);
        FAIL() << "Expected `max_waiting_queries` to reject the query";
    }
    catch (const DB::Exception & e)
    {
        ASSERT_EQ(e.code(), ErrorCodes::SERVER_OVERLOADED);
    }

    a.setSize(0);
    a.waitSync();
    waiting.waitAdmitted();
}

TEST(SchedulerWorkloadResourceManager, MemoryReservationAdmissionThresholdSmallerSettingWins)
{
    ResourceTest t;

    t.query("CREATE RESOURCE memory (MEMORY RESERVATION)");
    // Effective threshold = min(max_memory_before_queue = 700, 0.5 * max_memory = 500) = 500.
    t.query("CREATE WORKLOAD all SETTINGS max_memory = 1000, max_memory_before_queue = 700, max_memory_to_queue_ratio = 0.5");

    ClassifierPtr c = t.manager->acquire("all");
    ResourceLink link = c->get("memory");

    TestAllocation a(link, "a", 550);
    a.waitSync();
    EXPECT_THROW(MemoryReservation(link, "late", 0, 1, deadlineIn(std::chrono::milliseconds(50))), DB::Exception);

    a.setSize(450);
    a.waitSync();
    MemoryReservation admitted(link, "admitted", 0, 1, deadlineIn(std::chrono::seconds(60)));
}

TEST(SchedulerWorkloadResourceManager, MemoryReservationAdmissionThresholdPrecedence)
{
    ResourceTest t;

    t.query("CREATE RESOURCE memory (MEMORY RESERVATION)");
    t.query("CREATE WORKLOAD all SETTINGS max_memory = 1000, max_memory_before_queue = 500");
    t.query("CREATE WORKLOAD high IN all SETTINGS precedence = 1");
    t.query("CREATE WORKLOAD low IN all SETTINGS precedence = 2");

    ClassifierPtr high = t.manager->acquire("high");
    ClassifierPtr low = t.manager->acquire("low");
    ResourceLink high_link = high->get("memory");
    ResourceLink low_link = low->get("memory");

    std::optional<TestAllocation> a;
    a.emplace(low_link, "a", 600);
    a->waitSync();

    // A new query of the same or lower precedence than the running ones waits
    WaitingQuery waiting(low_link, "waiting");
    waitPendingAllocations(low_link, 1);

    // A higher-precedence query may evict the running lower-precedence one, so the threshold does not hold it back
    {
        MemoryReservation admitted(high_link, "admitted", 0, 1, deadlineIn(std::chrono::seconds(10)));
    }

    // It then grows like a running query: over the hard limit it evicts the lower-precedence one
    TestAllocation b(high_link, "b", 600);
    a->waitKilled();
    a.reset();
    b.waitSync();
    EXPECT_FALSE(waiting.admitted);

    // The lower-precedence query waits for its own peers and for higher precedence
    b.setSize(0);
    b.waitSync();
    waiting.waitAdmitted();
}

TEST(SchedulerWorkloadResourceManager, MemoryReservationAdmissionThresholdLowerPrecedenceNotEnough)
{
    ResourceTest t;

    t.query("CREATE RESOURCE memory (MEMORY RESERVATION)");
    t.query("CREATE WORKLOAD all SETTINGS max_memory = 1000, max_memory_before_queue = 600");
    t.query("CREATE WORKLOAD high IN all SETTINGS precedence = 1");
    t.query("CREATE WORKLOAD low IN all SETTINGS precedence = 2");

    ClassifierPtr high = t.manager->acquire("high");
    ClassifierPtr low = t.manager->acquire("low");
    ResourceLink high_link = high->get("memory");
    ResourceLink low_link = low->get("memory");

    // Under the threshold both are admitted. Created the other way around, `victim` would wait for `peer`
    TestAllocation victim(low_link, "victim", 100);
    victim.waitSync();
    TestAllocation peer(high_link, "peer", 700);
    peer.waitSync();

    // Evicting `victim` would leave 700 above the threshold, so the new query waits
    WaitingQuery waiting(high_link, "waiting");
    waitPendingAllocations(high_link, 1);
    EXPECT_FALSE(waiting.admitted);

    // 650 is still above the threshold, but only 550 of it may not be evicted
    peer.setSize(550);
    peer.waitSync();
    waiting.waitAdmitted();
    victim.waitSync(); // Admission alone evicts nothing
}

TEST(SchedulerWorkloadResourceManager, MemoryReservationAdmissionThresholdDoesNotBlockRunningGrowth)
{
    ResourceTest t;

    t.query("CREATE RESOURCE memory (MEMORY RESERVATION)");
    t.query("CREATE WORKLOAD all SETTINGS max_memory = 1000, max_memory_before_queue = 600");
    t.query("CREATE WORKLOAD high IN all SETTINGS precedence = 1");
    t.query("CREATE WORKLOAD low IN all SETTINGS precedence = 2");

    ClassifierPtr high = t.manager->acquire("high");
    ClassifierPtr low = t.manager->acquire("low");
    ResourceLink high_link = high->get("memory");
    ResourceLink low_link = low->get("memory");

    TestAllocation running_low(low_link, "running_low", 100);
    running_low.waitSync();
    TestAllocation peer(high_link, "peer", 700);
    peer.waitSync();

    // The higher-precedence new query waits for its peers, and must not hide the growth of a running query
    WaitingQuery waiting(high_link, "waiting");
    waitPendingAllocations(high_link, 1);
    running_low.setSize(200);
    running_low.waitSync();
    EXPECT_FALSE(waiting.admitted);

    peer.setSize(400);
    peer.waitSync();
    waiting.waitAdmitted();
}

TEST(SchedulerWorkloadResourceManager, MemoryReservationAdmissionThresholdExemptQuery)
{
    ResourceTest t;

    t.query("CREATE RESOURCE memory (MEMORY RESERVATION)");
    t.query("CREATE WORKLOAD all SETTINGS max_memory = 1000, max_memory_before_queue = 500");

    ClassifierPtr c = t.manager->acquire("all");
    ResourceLink link = c->get("memory");

    TestAllocation a(link, "a", 600);
    a.waitSync();

    // A part of a distributed query is not held back, neither with nor without a reservation
    MemoryReservation exempt(link, "exempt", 0, 1, deadlineIn(std::chrono::milliseconds(50)), /*exempt_from_admission_threshold_=*/ true);
    MemoryReservation exempt_reserved(link, "exempt_reserved", 100, 1, deadlineIn(std::chrono::seconds(10)), /*exempt_from_admission_threshold_=*/ true);
}

TEST(SchedulerWorkloadResourceManager, MemoryReservationAdmissionThresholdExemptQueryPassesWaitingQuery)
{
    ResourceTest t;

    t.query("CREATE RESOURCE memory (MEMORY RESERVATION)");
    t.query("CREATE WORKLOAD all SETTINGS max_memory = 1000, max_memory_before_queue = 500, max_waiting_queries = 1");

    ClassifierPtr c = t.manager->acquire("all");
    ResourceLink link = c->get("memory");

    TestAllocation a(link, "a", 600);
    a.waitSync();
    WaitingQuery waiting(link, "waiting");
    waitPendingAllocations(link, 1);

    // The query ahead may wait for memory of the initial query, so neither it nor the full queue stops the exempt one
    {
        MemoryReservation exempt(link, "exempt", 100, 1, deadlineIn(std::chrono::seconds(10)), /*exempt_from_admission_threshold_=*/ true);
        EXPECT_FALSE(waiting.admitted);
    }

    // The hard limit still applies: without room the exempt query waits and evicts nobody
    try
    {
        MemoryReservation large(link, "large", 500, 1, deadlineIn(std::chrono::milliseconds(50)), /*exempt_from_admission_threshold_=*/ true);
        FAIL() << "Expected the admission to time out";
    }
    catch (const DB::Exception & e)
    {
        ASSERT_EQ(e.code(), ErrorCodes::MEMORY_RESERVATION_ACQUISITION_TIMEOUT);
    }
    EXPECT_NO_THROW(a.throwReason());

    a.setSize(0);
    a.waitSync();
    waiting.waitAdmitted();
}

namespace
{

/// A query waiting in `x` counts the memory of `y` against the threshold, so it must not hide an exempt query in `y`
void checkExemptQueryPassesSibling(const String & all, const String & x, const String & y)
{
    ResourceTest t;

    t.query("CREATE RESOURCE memory (MEMORY RESERVATION)");
    t.query("CREATE WORKLOAD all SETTINGS " + all);
    t.query("CREATE WORKLOAD x IN all SETTINGS " + x);
    t.query("CREATE WORKLOAD y IN all SETTINGS " + y);

    ClassifierPtr cx = t.manager->acquire("x");
    ClassifierPtr cy = t.manager->acquire("y");
    ResourceLink x_link = cx->get("memory");
    ResourceLink y_link = cy->get("memory");

    TestAllocation a(y_link, "a", 600);
    a.waitSync();
    WaitingQuery waiting(x_link, "waiting");
    waitPendingAllocations(x_link, 1);

    MemoryReservation exempt(y_link, "exempt", 100, 1, deadlineIn(std::chrono::seconds(10)), /*exempt_from_admission_threshold_=*/ true);
    EXPECT_FALSE(waiting.admitted);

    a.setSize(0);
    a.waitSync();
    waiting.waitAdmitted();
}

}

TEST(SchedulerWorkloadResourceManager, MemoryReservationAdmissionThresholdExemptQueryPassesFairSibling)
{
    checkExemptQueryPassesSibling("max_memory = 1000, max_memory_before_queue = 500", "weight = 1", "weight = 1");
}

TEST(SchedulerWorkloadResourceManager, MemoryReservationAdmissionThresholdExemptQueryPassesHigherPrecedence)
{
    // Without a hard limit the higher precedence can not evict, so it waits for the lower one
    checkExemptQueryPassesSibling("max_memory_before_queue = 500", "precedence = 1", "precedence = 2");
}

TEST(SchedulerWorkloadResourceManager, MemoryReservationAdmissionThresholdNoHardLimitEvictsNothing)
{
    ResourceTest t;

    t.query("CREATE RESOURCE memory (MEMORY RESERVATION)");
    // No `max_memory`: nothing is ever evicted, so lower precedence memory counts against the threshold too
    t.query("CREATE WORKLOAD all SETTINGS max_memory_before_queue = 600");
    t.query("CREATE WORKLOAD high IN all SETTINGS precedence = 1");
    t.query("CREATE WORKLOAD low IN all SETTINGS precedence = 2");

    ClassifierPtr high = t.manager->acquire("high");
    ClassifierPtr low = t.manager->acquire("low");
    ResourceLink high_link = high->get("memory");
    ResourceLink low_link = low->get("memory");

    TestAllocation a(low_link, "a", 700);
    a.waitSync();

    EXPECT_THROW(MemoryReservation(high_link, "late", 0, 1, deadlineIn(std::chrono::milliseconds(50))), DB::Exception);
}

TEST(SchedulerWorkloadResourceManager, MemoryReservationAdmissionThresholdFairSiblingNotEvictable)
{
    ResourceTest t;

    t.query("CREATE RESOURCE memory (MEMORY RESERVATION)");
    t.query("CREATE WORKLOAD all SETTINGS max_memory = 1000, max_memory_before_queue = 600");
    t.query("CREATE WORKLOAD x IN all");
    t.query("CREATE WORKLOAD y IN all");
    t.query("CREATE WORKLOAD x1 IN x SETTINGS precedence = 1");
    t.query("CREATE WORKLOAD x2 IN x SETTINGS precedence = 3");

    ClassifierPtr x1 = t.manager->acquire("x1");
    ClassifierPtr x2 = t.manager->acquire("x2");
    ClassifierPtr y = t.manager->acquire("y");
    ResourceLink x1_link = x1->get("memory");
    ResourceLink x2_link = x2->get("memory");
    ResourceLink y_link = y->get("memory");

    // Created while under the threshold
    TestAllocation b(x2_link, "b", 300);
    b.waitSync();
    TestAllocation c(y_link, "c", 500);
    c.waitSync();

    // `x2` has lower precedence than `x1`, but eviction for a new query stops at the fair node above them:
    // its victim is the larger sibling `y`, which a new query may not evict. So nothing counts as evictable.
    EXPECT_THROW(MemoryReservation(x1_link, "late", 0, 1, deadlineIn(std::chrono::milliseconds(50))), DB::Exception);
}

TEST(SchedulerWorkloadResourceManager, MemoryReservationAdmissionThresholdZeroByteQueryIsNotEvicted)
{
    ResourceTest t;

    t.query("CREATE RESOURCE memory (MEMORY RESERVATION)");
    t.query("CREATE WORKLOAD all SETTINGS max_memory = 1000, max_memory_before_queue = 600");
    t.query("CREATE WORKLOAD high IN all SETTINGS precedence = 1");
    t.query("CREATE WORKLOAD low IN all SETTINGS precedence = 2");

    ClassifierPtr high = t.manager->acquire("high");
    ClassifierPtr low = t.manager->acquire("low");
    ResourceLink high_link = high->get("memory");
    ResourceLink low_link = low->get("memory");

    // Admitted with zero bytes, so its workload has a running allocation that holds nothing
    TestAllocation zero(low_link, "zero", 0);
    waitPendingAllocations(low_link, 0);

    TestAllocation peer(high_link, "peer", 500);
    peer.waitSync();

    // Over the hard limit: evicting `zero` would free nothing, so `peer` is evicted by its own growth as without it
    peer.setSize(1100);
    peer.waitKilled();
    EXPECT_NO_THROW(zero.throwReason());
}

TEST(SchedulerWorkloadResourceManager, MemoryReservationAdmissionThresholdNestedPrecedence)
{
    ResourceTest t;

    t.query("CREATE RESOURCE memory (MEMORY RESERVATION)");
    t.query("CREATE WORKLOAD all SETTINGS max_memory = 1000, max_memory_before_queue = 600");
    t.query("CREATE WORKLOAD high IN all SETTINGS precedence = 1");
    t.query("CREATE WORKLOAD low IN all SETTINGS precedence = 2");
    t.query("CREATE WORKLOAD h1 IN high SETTINGS precedence = 1");
    t.query("CREATE WORKLOAD h2 IN high SETTINGS precedence = 3");

    ClassifierPtr h1 = t.manager->acquire("h1");
    ClassifierPtr h2 = t.manager->acquire("h2");
    ClassifierPtr low = t.manager->acquire("low");
    ResourceLink h1_link = h1->get("memory");
    ResourceLink h2_link = h2->get("memory");
    ResourceLink low_link = low->get("memory");

    // Created while under the threshold
    TestAllocation c(low_link, "c", 50);
    c.waitSync();
    TestAllocation a(h1_link, "a", 200);
    a.waitSync();
    TestAllocation b(h2_link, "b", 450);
    b.waitSync();

    // Total 700. A new query in `h1` may evict `h2` and `low`: 200 is left, so it starts
    {
        MemoryReservation admitted(h1_link, "admitted", 0, 1, deadlineIn(std::chrono::seconds(10)));
    }

    // A new query in `h2` may evict only `low`: 650 is left, so it waits
    try
    {
        MemoryReservation late(h2_link, "late", 0, 1, deadlineIn(std::chrono::milliseconds(50)));
        FAIL() << "Expected the admission to time out";
    }
    catch (const DB::Exception & e)
    {
        ASSERT_EQ(e.code(), ErrorCodes::MEMORY_RESERVATION_ACQUISITION_TIMEOUT);
    }
}

TEST(SchedulerWorkloadResourceManager, MemoryReservationAdmissionThresholdEqualPrecedenceWaits)
{
    ResourceTest t;

    t.query("CREATE RESOURCE memory (MEMORY RESERVATION)");
    t.query("CREATE WORKLOAD all SETTINGS max_memory = 1000, max_memory_before_queue = 500");
    t.query("CREATE WORKLOAD x IN all");
    t.query("CREATE WORKLOAD y IN all");

    ClassifierPtr x = t.manager->acquire("x");
    ClassifierPtr y = t.manager->acquire("y");
    ResourceLink x_link = x->get("memory");
    ResourceLink y_link = y->get("memory");

    TestAllocation a(x_link, "a", 600);
    a.waitSync();

    // A sibling of equal precedence may not evict, so it waits
    WaitingQuery waiting(y_link, "waiting");
    waitPendingAllocations(y_link, 1);
    a.setSize(700);
    a.waitSync();
    EXPECT_FALSE(waiting.admitted);

    a.setSize(0);
    a.waitSync();
    waiting.waitAdmitted();
}

TEST(SchedulerWorkloadResourceManager, MemoryReservationAdmissionThresholdRemoved)
{
    ResourceTest t;

    t.query("CREATE RESOURCE memory (MEMORY RESERVATION)");
    t.query("CREATE WORKLOAD all SETTINGS max_memory_before_queue = 500");

    ClassifierPtr c = t.manager->acquire("all");
    ResourceLink link = c->get("memory");

    TestAllocation a(link, "a", 600);
    a.waitSync();

    WaitingQuery waiting(link, "waiting");
    waitPendingAllocations(link, 1);

    // Raising the threshold above the allocated memory admits the waiting query
    t.query("CREATE OR REPLACE WORKLOAD all SETTINGS max_memory_before_queue = 1000");
    waiting.waitAdmitted();

    // Without a threshold a zero-size reservation does not wait at all, so an expired deadline does not fail it
    t.query("CREATE OR REPLACE WORKLOAD all");
    MemoryReservation fast(link, "fast", 0, 1, std::chrono::steady_clock::now());
}

// ---------- QUERY resource (space-shared query slots) ---------- //

TEST(SchedulerWorkloadResourceManager, QuerySlotIsSpaceShared)
{
    ResourceTest t;

    t.query("CREATE RESOURCE query (QUERY)");
    t.query("CREATE WORKLOAD all SETTINGS max_concurrent_queries = 2");

    ClassifierPtr c = t.manager->acquire("all");
    ResourceLink link = c->get("query");
    ASSERT_NE(link.allocation_queue, nullptr);
    ASSERT_EQ(link.queue, nullptr);
}

TEST(SchedulerWorkloadResourceManager, QuerySlotMaxConcurrentQueriesBlocksWithoutEviction)
{
    ResourceTest t;

    t.query("CREATE RESOURCE query (QUERY)");
    t.query("CREATE WORKLOAD all SETTINGS max_concurrent_queries = 2");

    ClassifierPtr c = t.manager->acquire("all");
    ResourceLink link = c->get("query");

    auto s1 = std::make_unique<QuerySlot>(link, std::chrono::steady_clock::time_point::max(), "q1");
    auto s2 = std::make_unique<QuerySlot>(link, std::chrono::steady_clock::time_point::max(), "q2");

    // The third query must wait for a slot: the limit blocks admission and never evicts a running query.
    std::atomic<bool> acquired = false;
    std::unique_ptr<QuerySlot> s3;
    // The worker captures the locals above, so it must finish before they are destroyed, including on early exits
    SCOPE_EXIT({
        s1.reset();
        t.wait();
    });
    t.async([&]
    {
        s3 = std::make_unique<QuerySlot>(link, std::chrono::steady_clock::time_point::max(), "q3");
        acquired = true;
    });
    // Wait until the query is waiting in the queue, so the assertion below checks the blocked state
    while (static_cast<AllocationQueue *>(link.allocation_queue)->getQueueLengthAndSize().first == 0)
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    std::this_thread::sleep_for(std::chrono::milliseconds(200));
    EXPECT_FALSE(acquired.load());

    s1.reset(); // Releasing a slot admits the waiting query
    t.wait();
    EXPECT_TRUE(acquired.load());
    s2.reset();
    s3.reset();
}

TEST(SchedulerWorkloadResourceManager, QuerySlotAdmissionTimeout)
{
    ResourceTest t;

    t.query("CREATE RESOURCE query (QUERY)");
    t.query("CREATE WORKLOAD all SETTINGS max_concurrent_queries = 1");

    ClassifierPtr c = t.manager->acquire("all");
    ResourceLink link = c->get("query");

    QuerySlot holder(link, std::chrono::steady_clock::time_point::max(), "holder");
    auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(100);
    try
    {
        QuerySlot waiter(link, deadline, "waiter");
        FAIL() << "QuerySlot must time out";
    }
    catch (const Exception & e)
    {
        EXPECT_EQ(e.code(), ErrorCodes::QUERY_SLOT_ACQUISITION_TIMEOUT);
    }
    EXPECT_EQ(static_cast<AllocationQueue *>(link.allocation_queue)->getQueueLengthAndSize().first, 0); // The timed out allocation is canceled
}

TEST(SchedulerWorkloadResourceManager, QuerySlotTimeoutRacingWithGrant)
{
    ResourceTest t;

    t.query("CREATE RESOURCE query (QUERY)");
    t.query("CREATE WORKLOAD all SETTINGS max_concurrent_queries = 1");

    ClassifierPtr c = t.manager->acquire("all");
    ResourceLink link = c->get("query");

    // An already expired deadline with a free slot: the timeout races with the grant. Either the slot is admitted
    // and kept, or the query times out with the allocation canceled. A slot is never leaked or released behind
    // the owner's back, so the hierarchy is empty after every attempt.
    size_t admitted = 0;
    size_t timed_out = 0;
    for (int i = 0; i < 300; ++i)
    {
        try
        {
            QuerySlot slot(link, std::chrono::steady_clock::now(), "racer");
            ++admitted;
        }
        catch (const Exception & e)
        {
            ASSERT_EQ(e.code(), ErrorCodes::QUERY_SLOT_ACQUISITION_TIMEOUT);
            ++timed_out;
        }
        // The next query is admitted at once, so the previous attempt left nothing behind
        QuerySlot next(link, std::chrono::steady_clock::now() + std::chrono::seconds(10), "next");
    }
    EXPECT_EQ(admitted + timed_out, 300);
}

TEST(SchedulerWorkloadResourceManager, QuerySlotMaxWaitingQueries)
{
    ResourceTest t;

    t.query("CREATE RESOURCE query (QUERY)");
    t.query("CREATE WORKLOAD all SETTINGS max_concurrent_queries = 1, max_waiting_queries = 1");

    ClassifierPtr c = t.manager->acquire("all");
    ResourceLink link = c->get("query");

    auto holder = std::make_unique<QuerySlot>(link, std::chrono::steady_clock::time_point::max(), "holder");
    std::unique_ptr<QuerySlot> waiting;
    // The worker captures the locals above, so it must finish before they are destroyed, including on early exits
    SCOPE_EXIT({
        holder.reset();
        t.wait();
    });
    t.async([&] { waiting = std::make_unique<QuerySlot>(link, std::chrono::steady_clock::time_point::max(), "waiting"); });
    while (static_cast<AllocationQueue *>(link.allocation_queue)->getQueueLengthAndSize().first == 0)
        std::this_thread::sleep_for(std::chrono::milliseconds(1));

    try
    {
        QuerySlot rejected(link, std::chrono::steady_clock::time_point::max(), "rejected");
        FAIL() << "QuerySlot must be rejected";
    }
    catch (const Exception & e)
    {
        EXPECT_EQ(e.code(), ErrorCodes::SERVER_OVERLOADED);
    }

    holder.reset();
    t.wait();
    waiting.reset();
}

namespace
{

/// Two sibling workloads with opposite `priority` and `precedence`. A query of each waits for the only slot;
/// returns the order in which they were admitted.
std::vector<String> querySlotAdmissionOrder(bool query_slot_admission_uses_priority)
{
    ResourceTest t(1, query_slot_admission_uses_priority);

    t.query("CREATE RESOURCE query (QUERY)");
    t.query("CREATE WORKLOAD all SETTINGS max_concurrent_queries = 1");
    t.query("CREATE WORKLOAD a IN all SETTINGS priority = 0, precedence = 1");
    t.query("CREATE WORKLOAD b IN all SETTINGS priority = 1, precedence = 0");

    ClassifierPtr c_a = t.manager->acquire("a");
    ClassifierPtr c_b = t.manager->acquire("b");
    ResourceLink a = c_a->get("query");
    ResourceLink b = c_b->get("query");

    auto holder = std::make_unique<QuerySlot>(a, std::chrono::steady_clock::time_point::max(), "holder");

    std::mutex order_mutex;
    std::vector<String> order;
    auto run = [&] (ResourceLink link, const String & name)
    {
        QuerySlot slot(link, std::chrono::steady_clock::time_point::max(), name);
        std::scoped_lock lock{order_mutex};
        order.push_back(name);
    };
    auto wait_pending = [] (ResourceLink link)
    {
        while (static_cast<AllocationQueue *>(link.allocation_queue)->getQueueLengthAndSize().first == 0)
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
    };

    // Workers capture the locals above, so they must finish before the locals are destroyed, including on exceptions
    SCOPE_EXIT({
        holder.reset();
        t.wait();
    });

    t.async([&] { run(a, "a"); });
    wait_pending(a);
    t.async([&] { run(b, "b"); });
    wait_pending(b);

    holder.reset();
    t.wait();
    return order;
}

}

TEST(SchedulerWorkloadResourceManager, QuerySlotAdmissionFollowsPriority)
{
    // Compatibility mode (default): admission between sibling workloads follows `priority`
    EXPECT_EQ(querySlotAdmissionOrder(/*query_slot_admission_uses_priority=*/ true), (std::vector<String>{"a", "b"}));
}

TEST(SchedulerWorkloadResourceManager, QuerySlotAdmissionFollowsPrecedence)
{
    // Admission between sibling workloads follows `precedence`, as for memory reservations
    EXPECT_EQ(querySlotAdmissionOrder(/*query_slot_admission_uses_priority=*/ false), (std::vector<String>{"b", "a"}));
}

TEST(SchedulerWorkloadResourceManager, QuerySlotReleaseRefreshesFairAdmission)
{
    ResourceTest t;

    t.query("CREATE RESOURCE query (QUERY)");
    t.query("CREATE WORKLOAD all SETTINGS max_concurrent_queries = 2");
    t.query("CREATE WORKLOAD a IN all");
    t.query("CREATE WORKLOAD b IN all");

    ClassifierPtr c_a = t.manager->acquire("a");
    ClassifierPtr c_b = t.manager->acquire("b");
    ResourceLink a = c_a->get("query");
    ResourceLink b = c_b->get("query");
    auto wait_pending = [] (ResourceLink link)
    {
        while (static_cast<AllocationQueue *>(link.allocation_queue)->getQueueLengthAndSize().first == 0)
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
    };

    // Each workload runs one query and has one more waiting; `a` is the next to be admitted
    auto holder_a = std::make_unique<QuerySlot>(a, std::chrono::steady_clock::time_point::max(), "holder_a");
    auto holder_b = std::make_unique<QuerySlot>(b, std::chrono::steady_clock::time_point::max(), "holder_b");
    std::atomic<bool> admitted_a = false;
    std::atomic<bool> admitted_b = false;
    std::unique_ptr<QuerySlot> slot_a;
    std::unique_ptr<QuerySlot> slot_b;
    // Workers capture the locals above, so they must finish before the locals are destroyed, including on exceptions
    SCOPE_EXIT({
        holder_a.reset();
        holder_b.reset();
        t.wait();
    });
    t.async([&] { slot_a = std::make_unique<QuerySlot>(a, std::chrono::steady_clock::time_point::max(), "waiter_a"); admitted_a = true; });
    wait_pending(a);
    t.async([&] { slot_b = std::make_unique<QuerySlot>(b, std::chrono::steady_clock::time_point::max(), "waiter_b"); admitted_b = true; });
    wait_pending(b);

    // The query of `b` finishes: `b` now runs fewer queries than `a`, so its waiting query takes the released slot
    holder_b.reset();
    while (!admitted_a.load() && !admitted_b.load())
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    std::this_thread::sleep_for(std::chrono::milliseconds(50));
    EXPECT_TRUE(admitted_b.load());
    EXPECT_FALSE(admitted_a.load());
}

TEST(SchedulerWorkloadResourceManager, QuerySlotMaxQueriesPerSecond)
{
    ResourceTest t;

    t.query("CREATE RESOURCE query (QUERY)");
    // The bucket starts full and admits while it is not in debt, then 20 queries per second
    t.query("CREATE WORKLOAD all SETTINGS max_queries_per_second = 20, max_burst_queries = 1");

    ClassifierPtr c = t.manager->acquire("all");
    ResourceLink link = c->get("query");

    Stopwatch watch;
    for (int i = 0; i < 6; ++i)
        QuerySlot slot(link, std::chrono::steady_clock::time_point::max(), fmt::format("q{}", i));
    // The bucket admits while it is not in debt, so the first two queries start at once and the other 4 wait 50ms each
    EXPECT_GE(watch.elapsedMilliseconds(), 150);
}

TEST(SchedulerWorkloadResourceManager, QuerySlotUpdateRateLimitAndConcurrency)
{
    ResourceTest t;

    t.query("CREATE RESOURCE query (QUERY)");
    // A tiny rate makes the throttling delay exceed the `Int64` nanosecond range, so it must saturate
    t.query("CREATE WORKLOAD all SETTINGS max_concurrent_queries = 1, max_queries_per_second = 1e-12, max_burst_queries = 1");

    ClassifierPtr c = t.manager->acquire("all");
    ResourceLink link = c->get("query");

    // The bucket admits while it is not in debt: the first query uses the token, the second goes into debt
    { QuerySlot slot(link, std::chrono::steady_clock::time_point::max(), "first"); }
    { QuerySlot slot(link, std::chrono::steady_clock::time_point::max(), "second"); }

    // The next query is throttled practically forever; removing the rate limit must admit it
    std::atomic<bool> acquired = false;
    t.async([&]
    {
        QuerySlot slot(link, std::chrono::steady_clock::time_point::max(), "third");
        acquired = true;
    });
    // Wait until the query is waiting in the queue, so the assertion below checks the blocked state
    while (static_cast<AllocationQueue *>(link.allocation_queue)->getQueueLengthAndSize().first == 0)
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
    EXPECT_FALSE(acquired.load());

    t.query("CREATE OR REPLACE WORKLOAD all SETTINGS max_concurrent_queries = 2");
    t.wait();
    EXPECT_TRUE(acquired.load());
}
