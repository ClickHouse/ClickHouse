
#include <Access/Common/AccessRightsElement.h>
#include <Common/CurrentThread.h>
#include <Common/DNSResolver.h>
#include <Common/NetException.h>
#include <Common/QueryScope.h>
#include <Core/ServerSettings.h>
#include <Core/ServerUUID.h>
#include <Core/Settings.h>
#include <Databases/DatabaseReplicated.h>
#include <IO/NullWriteBuffer.h>
#include <IO/ReadBufferFromString.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteHelpers.h>
#include <Interpreters/Cluster.h>
#include <Interpreters/Context.h>
#include <Interpreters/DDLWorker.h>
#include <Interpreters/executeDDLQueryOnCluster.h>
#include <Interpreters/getNamedCollectionsOfQuery.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/ZooKeeperLog.h>
#include <Interpreters/executeQuery.h>
#include <Parsers/ASTAlterQuery.h>
#include <Parsers/ASTCreateIndexQuery.h>
#include <Parsers/ASTDeleteQuery.h>
#include <Parsers/ASTDropIndexQuery.h>
#include <Parsers/ASTDropQuery.h>
#include <Parsers/ASTOptimizeQuery.h>
#include <Parsers/ASTQueryWithOnCluster.h>
#include <Parsers/ASTQueryWithTableAndOutput.h>
#include <Parsers/ASTUpdateQuery.h>
#include <Parsers/ParserQuery.h>
#include <Storages/AlterCommands.h>
#include <Storages/IStorage.h>
#include <Storages/PartitionCommands.h>
#include <Storages/StorageMaterializedView.h>
#include <Storages/StorageProxy.h>

#include <Poco/Net/NetException.h>
#include <Poco/Timestamp.h>
#include <Common/OpenTelemetryTraceContext.h>
#include <Common/ProfileEvents.h>
#include <Common/ThreadPool.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Common/ZooKeeper/ZooKeeperPathUtils.h>
#include <Common/ZooKeeper/ZooKeeper.h>
#include <Common/ZooKeeper/ZooKeeperLock.h>
#include <Common/ZooKeeper/ZooKeeperRetries.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/isLocalAddress.h>
#include <Common/logger_useful.h>
#include <Common/randomSeed.h>
#include <Common/scope_guard_safe.h>
#include <Common/setThreadName.h>

#include <base/getFQDNOrHostName.h>
#include <base/sort.h>

#include <memory>
#include <random>
#include <pcg_random.hpp>


namespace CurrentMetrics
{
    extern const Metric DDLWorkerThreads;
    extern const Metric DDLWorkerThreadsActive;
    extern const Metric DDLWorkerThreadsScheduled;
}

namespace ProfileEvents
{
    extern const Event ZooKeeperWatchTriggeredDistributedDDL;
}

namespace DB
{
namespace Setting
{
    extern const SettingsBool implicit_transaction;
    extern const SettingsUInt64 readonly;
    extern const SettingsBool throw_on_unsupported_query_inside_transaction;
}

namespace ServerSetting
{
    extern const ServerSettingsInt32 dns_cache_update_period;
}

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int TIMEOUT_EXCEEDED;
    extern const int UNFINISHED;
    extern const int NOT_A_LEADER;
    extern const int TABLE_IS_READ_ONLY;
    extern const int KEEPER_EXCEPTION;
    extern const int CANNOT_ASSIGN_ALTER;
    extern const int CANNOT_ALLOCATE_MEMORY;
    extern const int MEMORY_LIMIT_EXCEEDED;
    extern const int NOT_IMPLEMENTED;
    extern const int TOO_MANY_SIMULTANEOUS_QUERIES;
    extern const int NO_ZOOKEEPER;
    extern const int UNKNOWN_FORMAT_VERSION;
}

constexpr const char * TASK_PROCESSED_OUT_REASON = "Task has been already processed";

static constexpr int MAX_TRIES_TO_EXECUTE = 3;


DDLWorker::DDLWorker(
    int pool_size_,
    const std::string & zk_queue_dir,
    const std::string & zk_replicas_dir,
    ContextPtr context_,
    const Poco::Util::AbstractConfiguration * config,
    const String & prefix,
    const String & zookeeper_name_,
    const String & logger_name,
    const CurrentMetrics::Metric * max_entry_metric_,
    const CurrentMetrics::Metric * max_pushed_entry_metric_)
    : context(Context::createCopy(context_))
    , log(getLogger(logger_name))
    , zookeeper_name(zookeeper_name_)
    , pool_size(pool_size_)
    , max_entry_metric(max_entry_metric_)
    , max_pushed_entry_metric(max_pushed_entry_metric_)
{
    if (max_entry_metric)
        CurrentMetrics::set(*max_entry_metric, 0);

    if (max_pushed_entry_metric)
        CurrentMetrics::set(*max_pushed_entry_metric, 0);

    if (1 < pool_size)
    {
        LOG_WARNING(log, "DDLWorker is configured to use multiple threads. "
                         "It's not recommended because queries can be reordered. Also it may cause some unknown issues to appear.");
        worker_pool = std::make_unique<ThreadPool>(CurrentMetrics::DDLWorkerThreads, CurrentMetrics::DDLWorkerThreadsActive, CurrentMetrics::DDLWorkerThreadsScheduled, pool_size);
    }

    queue_dir = zk_queue_dir;
    if (queue_dir.back() == '/')
        queue_dir.resize(queue_dir.size() - 1);

    replicas_dir = zk_replicas_dir;
    if (replicas_dir.back() == '/')
        replicas_dir.resize(replicas_dir.size() - 1);


    if (config)
    {
        task_max_lifetime = config->getUInt64(prefix + ".task_max_lifetime", static_cast<UInt64>(task_max_lifetime));
        cleanup_delay_period = config->getUInt64(prefix + ".cleanup_delay_period", static_cast<UInt64>(cleanup_delay_period));
        max_tasks_in_queue = std::max<UInt64>(1, config->getUInt64(prefix + ".max_tasks_in_queue", max_tasks_in_queue));

        if (config->has(prefix + ".host_name"))
            config_host_name = config->getString(prefix + ".host_name");

        if (config->has(prefix + ".profile"))
            context->setSetting("profile", config->getString(prefix + ".profile"));
    }

    if (context->getSettingsRef()[Setting::readonly])
    {
        LOG_WARNING(log, "Distributed DDL worker is run with readonly settings, it will not be able to execute DDL queries Set appropriate system_profile or distributed_ddl.profile to fix this.");
    }

    host_fqdn = getFQDNOrHostName();
    host_fqdn_id = Cluster::Address::toString(host_fqdn, context->getTCPPort());
}

void DDLWorker::startup()
{
    chassert(!initialized && !main_thread && !cleanup_thread);
    stop_flag = false;
    main_thread = std::make_unique<ThreadFromGlobalPool>(&DDLWorker::runMainThread, this);
    cleanup_thread = std::make_unique<ThreadFromGlobalPool>(&DDLWorker::runCleanupThread, this);
}

void DDLWorker::shutdown()
{
    bool prev_stop_flag = stop_flag.exchange(true);
    if (!prev_stop_flag)
    {
        queue_updated_event->set();
        cleanup_event->set();
        if (main_thread)
            main_thread->join();
        if (cleanup_thread)
            cleanup_thread->join();
        worker_pool.reset();
    }

    /// Explicitly clear active node holders with the component guard set,
    /// because EphemeralNodeHolder destructor calls tryRemove on ZooKeeper
    /// which requires a component to be set when enforce_keeper_component_tracking is enabled.
    auto component_guard = Coordination::setCurrentComponent("DDLWorker");
    active_node_holders.clear();
}

DDLWorker::~DDLWorker()
{
    DDLWorker::shutdown();
}

ZooKeeperPtr DDLWorker::getZooKeeperFromContext() const
{
    return context->getDefaultOrAuxiliaryZooKeeper(zookeeper_name);
}

ZooKeeperPtr DDLWorker::getZooKeeper() const
{
    std::lock_guard lock(zookeeper_mutex);
    if (!current_zookeeper)
        throw Exception(ErrorCodes::NO_ZOOKEEPER, "Unable to get zookeeper");
    return current_zookeeper;
}

ZooKeeperPtr DDLWorker::getAndSetZooKeeper()
{
    std::lock_guard lock(zookeeper_mutex);

    if (!current_zookeeper || current_zookeeper->expired())
        current_zookeeper = getZooKeeperFromContext();

    return current_zookeeper;
}

void DDLWorker::requestToResetState()
{
    LOG_INFO(log, "Request to reinitialize DDLWorker");
    reset_state_requested = true;
    queue_updated_event->set();
}

void DDLWorker::notifyHostIDsUpdated()
{
    LOG_INFO(log, "Host IDs updated");
    host_ids_updated = true;
}

void DDLWorker::updateHostIDs(const std::vector<HostID> & hosts)
{
    std::lock_guard lock{checked_host_id_set_mutex};
    for (const auto & host : hosts)
    {
        if (!checked_host_id_set.contains(host.toString()))
        {
            LOG_INFO(log, "Found new host ID: {}", host.toString());
            notifyHostIDsUpdated();
            return;
        }
    }
}


DDLTaskPtr DDLWorker::initAndCheckTask(const String & entry_name, String & out_reason, const ZooKeeperPtr & zookeeper, bool /*dry_run*/)
{
    if (entries_to_skip.contains(entry_name))
        return {};

    String node_data;
    String entry_path = zkutil::joinZooKeeperPath(queue_dir, entry_name);

    auto task = std::make_unique<DDLTask>(entry_name, entry_path);

    if (!zookeeper->tryGet(entry_path, node_data))
    {
        /// It is Ok that node could be deleted just now. It means that there are no current host in node's host list.
        out_reason = "The task was deleted";
        return {};
    }

    auto write_error_status = [&](const String & host_id, const ExecutionStatus & status, const String & reason)
    {
        LOG_ERROR(log, "Cannot parse DDL task {}: {}. Will try to send error status: {}", entry_name, reason, status.message);
        createStatusDirs(entry_path, zookeeper);
        zookeeper->tryCreate(zkutil::joinZooKeeperPath(entry_path, "finished", host_id), status.serializeText(), zkutil::CreateMode::Persistent);
    };

    auto add_to_skip_set = [&]()
    {
        entries_to_skip.insert(entry_name);
        return nullptr;
    };

    std::optional<ExecutionStatus> parse_error;
    try
    {
        /// Stage 1: parse entry
        task->entry.parse(node_data);
        updateHostIDs(task->entry.hosts);
    }
    catch (...)
    {
        parse_error = ExecutionStatus::fromCurrentException();
    }

    if (parse_error)
    {
        out_reason = "Incorrect task format";

        /// An entry of an unsupported version still has its hosts parsed, so report the error under the one of this host.
        if (parse_error->code == ErrorCodes::UNKNOWN_FORMAT_VERSION && !task->entry.hosts.empty())
        {
            updateHostIDs(task->entry.hosts);
            if (!task->findCurrentHostID(context, log, zookeeper, config_host_name))
            {
                out_reason = "There is no a local address in host list";
                return add_to_skip_set();
            }
            write_error_status(task->host_id_str, *parse_error, out_reason);
            return add_to_skip_set();
        }

        /// What should we do if we even cannot parse host name and therefore cannot properly submit execution status?
        /// We can try to create fail node using FQDN if it equal to host name in cluster config attempt will be successful.
        /// Otherwise, that node will be ignored by DDLQueryStatusSource.
        write_error_status(host_fqdn_id, *parse_error, out_reason);
        return add_to_skip_set();
    }

    /// Stage 2: resolve host_id and check if we should execute query or not
    /// Multiple clusters can use single DDL queue path in ZooKeeper,
    /// So we should skip task if we cannot find current host in cluster hosts list.
    if (!task->findCurrentHostID(context, log, zookeeper, config_host_name))
    {
        out_reason = "There is no a local address in host list";
        return add_to_skip_set();
    }

    try
    {
        /// Stage 3.1: parse query
        task->parseQueryFromEntry(context);
        /// Stage 3.2: check cluster and find the host in cluster
        task->setClusterInfo(context, log);
        /// Stage 3.3: output rewritten query back to string
        task->formatRewrittenQuery(context);
    }
    catch (...)
    {
        out_reason = "Cannot parse query or obtain cluster info";
        write_error_status(task->host_id_str, ExecutionStatus::fromCurrentException(), out_reason);
        return add_to_skip_set();
    }

    if (zookeeper->exists(task->getFinishedNodePath()))
    {
        out_reason = TASK_PROCESSED_OUT_REASON;
        return add_to_skip_set();
    }

    /// Now task is ready for execution
    return task;
}


static void filterAndSortQueueNodes(Strings & all_nodes)
{
    std::erase_if(all_nodes, [] (const String & s) { return !startsWith(s, "query-"); });
    ::sort(all_nodes.begin(), all_nodes.end());
}

void DDLWorker::scheduleTasks(bool reinitialized)
{
    LOG_DEBUG(log, "Scheduling tasks");
    auto zookeeper = getZooKeeper();

    /// Main thread of DDLWorker was restarted, probably due to lost connection with ZooKeeper.
    /// We have some unfinished tasks.
    /// To avoid duplication of some queries we should try to write execution status again.
    /// To avoid skipping of some entries which were not executed we should be careful when choosing begin_node to start from.
    /// NOTE: It does not protect from all cases of query duplication, see also comments in processTask(...)
    if (reinitialized)
    {
        /// We are reloading the queue after connection loss, so reset the flag.
        /// It will be set back to true once we successfully initialize a new task.
        queue_fully_loaded_after_initialization_debug_helper = false;

        if (current_tasks.empty())
            LOG_TRACE(log, "Don't have unfinished tasks after restarting");
        else
            LOG_INFO(log, "Have {} unfinished tasks, will check them", current_tasks.size());

        chassert(current_tasks.size() <= pool_size + (worker_pool != nullptr));
        auto task_it = current_tasks.begin();
        while (task_it != current_tasks.end())
        {
            auto & task = *task_it;

            if (task->completely_processed)
            {
                chassert(task->was_executed);
                /// Status must be written (but finished/ node may not exist if entry was deleted).
                /// If someone is deleting entry concurrently, then /active status dir must not exist.
                chassert(zookeeper->exists(task->getFinishedNodePath()) || !zookeeper->exists(zkutil::joinZooKeeperPath(task->entry_path, "active")));
                ++task_it;
            }
            else if (task->was_executed)
            {
                /// Connection was lost on attempt to write status. Will retry.
                bool status_written = zookeeper->exists(task->getFinishedNodePath());
                /// You might think that the following condition is redundant, because status_written implies completely_processed.
                /// But it's wrong. It's possible that (!task->completely_processed && status_written)
                /// if ZooKeeper successfully received and processed our request
                /// but we lost connection while waiting for the response.
                /// Yeah, distributed systems is a zoo.
                if (status_written)
                {
                    /// TODO We cannot guarantee that query was actually executed synchronously if connection was lost.
                    /// Let's simple create synced/ node for now, but it would be better to pass UNFINISHED status to initiator
                    /// or wait for query to actually finish (requires https://github.com/ClickHouse/ClickHouse/issues/23513)
                    task->createSyncedNodeIfNeed(zookeeper);
                    task->completely_processed = true;
                }
                else
                {
                    processTask(*task, zookeeper, /*internal_query=*/ false);
                }
                ++task_it;
            }
            else
            {
                /// We didn't even executed a query, so let's just remove it.
                /// We will try to read the task again and execute it from the beginning.
                /// NOTE: We can safely compare entry names as Strings, because they are padded.
                /// Entry name always starts with "query-" and contain exactly 10 decimal digits
                /// of log entry number (with leading zeros).
                if (!first_failed_task_name || task->entry_name < *first_failed_task_name)
                    first_failed_task_name = task->entry_name;

                task_it = current_tasks.erase(task_it);
            }
        }
    }
    else
    {
        /// `first_failed_task_name` is only meaningful during the recovery pass after reinitialization.
        /// If the failed entry was removed from the queue before being rescheduled, keeping it here makes
        /// the debug invariant below start from a stale position on the next normal scheduling pass.
        first_failed_task_name.reset();
    }

    Strings queue_nodes = zookeeper->getChildrenWatch(
        queue_dir,
        &queue_node_stat,
        Coordination::WatchCallbackPtrOrEventPtr{queue_updated_event, ProfileEvents::ZooKeeperWatchTriggeredDistributedDDL});
    size_t size_before_filtering = queue_nodes.size();
    filterAndSortQueueNodes(queue_nodes);

    {
        std::lock_guard lock(failed_attempts_mutex);
        std::erase_if(failed_attempts, [&](const auto & attempts)
        {
            return !std::binary_search(queue_nodes.begin(), queue_nodes.end(), attempts.first);
        });
    }
    /// The following message is too verbose, but it can be useful to debug mysterious test failures in CI
    LOG_TRACE(log, "scheduleTasks: initialized={}, size_before_filtering={}, queue_size={}, "
                   "entries={}..{}, "
                   "first_failed_task_name={}, current_tasks_size={}, "
                   "last_current_task={}, "
                   "last_skipped_entry_name={}",
                   initialized.load(), size_before_filtering, queue_nodes.size(),
                   queue_nodes.empty() ? "none" : queue_nodes.front(), queue_nodes.empty() ? "none" : queue_nodes.back(),
                   first_failed_task_name ? *first_failed_task_name : "none", current_tasks.size(),
                   current_tasks.empty() ? "none" : current_tasks.back()->entry_name,
                   last_skipped_entry_name ? *last_skipped_entry_name : "none");

    if (max_tasks_in_queue < queue_nodes.size())
        cleanup_event->set();

    /// Detect queue start, using:
    /// - skipped tasks
    /// - in memory tasks (that are currently active or were finished recently)
    /// - failed tasks (that should be processed again)
    auto begin_node = queue_nodes.begin();
    if (first_failed_task_name)
    {
        /// If we had failed tasks, then we should start from the first failed task.
        chassert(reinitialized, fmt::format("Stale first_failed_task_name={}", *first_failed_task_name));
        begin_node = std::lower_bound(queue_nodes.begin(), queue_nodes.end(), first_failed_task_name);
    }
    else
    {
        /// We had no failed tasks. Let's just choose the maximum entry we have previously seen.
        String last_task_name;
        if (!current_tasks.empty())
            last_task_name = current_tasks.back()->entry_name;
        if (last_skipped_entry_name && last_task_name < *last_skipped_entry_name)
            last_task_name = *last_skipped_entry_name;
        begin_node = std::upper_bound(queue_nodes.begin(), queue_nodes.end(), last_task_name);
    }

    if (begin_node == queue_nodes.end())
        LOG_DEBUG(log, "No tasks to schedule");
    else
        LOG_DEBUG(log, "Will schedule {} tasks starting from {}", std::distance(begin_node, queue_nodes.end()), *begin_node);

    /// Let's ensure that it's exactly the first task we should process.
    /// Maybe such asserts are too paranoid and excessive,
    /// but it's easy enough to break DDLWorker in a very unobvious way by making some minor change in code.
    [[maybe_unused]] bool have_no_tasks_info = !first_failed_task_name && current_tasks.empty() && !last_skipped_entry_name;
    chassert(have_no_tasks_info || queue_nodes.end() == std::find_if(queue_nodes.begin(), queue_nodes.end(), [&](const String & entry_name)
    {
        /// We should return true if some invariants are violated.
        String reason;
        auto task = initAndCheckTask(entry_name, reason, zookeeper, /*dry_run*/ true);
        bool maybe_currently_processing = current_tasks.end() != std::find_if(current_tasks.begin(), current_tasks.end(), [&](const auto & t)
        {
            return t->entry_name == entry_name;
        });
        /// begin_node is something like a log pointer
        if (begin_node == queue_nodes.end() || entry_name < *begin_node)
        {
            /// Return true if entry should be scheduled.
            /// There is a minor race condition: initAndCheckTask(...) may return not null
            /// if someone is deleting outdated entry right now (including finished/ nodes), so we also check active/ status dir.
            bool maybe_concurrently_deleting = task && !zookeeper->exists(zkutil::joinZooKeeperPath(task->entry_path, "active"));
            return task && !maybe_concurrently_deleting && !maybe_currently_processing;
        }
        if (last_skipped_entry_name.has_value() && !queue_fully_loaded_after_initialization_debug_helper)
        {
            /// If connection was lost during queue loading
            /// we may start processing from finished task (because we don't know yet that it's finished) and it's ok.
            return false;
        }

        if (first_failed_task_name.has_value())
        {
            /// During reinitialization, begin_node is moved back to first_failed_task_name.
            /// With parallel execution, tasks after first_failed_task_name may already be
            /// completed or still in current_tasks — that's expected, not a violation.
            return false;
        }

        /// Return true if entry should not be scheduled.
        bool processed = !task && reason == TASK_PROCESSED_OUT_REASON;
        return processed || maybe_currently_processing;
    }));

    for (auto it = begin_node; it != queue_nodes.end() && !stop_flag; ++it)
    {
        String entry_name = *it;
        LOG_TRACE(log, "Checking task {}", entry_name);

        String reason;
        auto task = initAndCheckTask(entry_name, reason, zookeeper, /*dry_run*/ false);
        if (task)
        {
            queue_fully_loaded_after_initialization_debug_helper = true;
        }
        else
        {
            LOG_DEBUG(log, "Will not execute task {}: {}", entry_name, reason);
            updateMaxDDLEntryID(entry_name);
            last_skipped_entry_name.emplace(entry_name);
            continue;
        }

        auto & saved_task = saveTask(std::move(task));

        if (worker_pool)
        {
            worker_pool->scheduleOrThrowOnError([this, &saved_task, zookeeper]()
            {
                DB::setThreadName(ThreadName::DDL_WORKER_EXECUTER);
                processTask(saved_task, zookeeper, /*internal_query=*/ false);
            });
        }
        else
        {
            processTask(saved_task, zookeeper, /*internal_query=*/ false);
        }
    }
}

DDLTaskBase & DDLWorker::saveTask(DDLTaskPtr && task)
{
    current_tasks.remove_if([](const DDLTaskPtr & t) { return t->completely_processed.load(); });

    /// Tasks are scheduled and executed in main thread <==> Parallel execution is disabled
    chassert((worker_pool != nullptr) == (1 < pool_size));

    /// Parallel execution is disabled ==> All previous tasks are failed to start or finished,
    /// so current tasks list must be empty when we are ready to process new one.
    chassert(worker_pool || current_tasks.empty());

    /// Parallel execution is enabled ==> Not more than pool_size tasks are currently executing.
    /// Note: If current_tasks.size() == pool_size, then all worker threads are busy,
    /// so we will wait on worker_pool->scheduleOrThrowOnError(...)
    chassert(!worker_pool || current_tasks.size() <= pool_size);

    current_tasks.emplace_back(std::move(task));

    if (worker_pool && current_tasks.size() > pool_size)
    {
        LOG_TEST(log, "Task {} is queued in memory waiting for a free DDL worker slot", current_tasks.back()->entry_name);
    }

    if (first_failed_task_name && *first_failed_task_name == current_tasks.back()->entry_name)
        first_failed_task_name.reset();

    return *current_tasks.back();
}

bool DDLWorker::tryExecuteQuery(DDLTaskBase & task, const ZooKeeperPtr & zookeeper, bool internal)
{
    /// Add special comment at the start of query to easily identify DDL-produced queries in query_log
    String query_prefix = "/* ddl_entry=" + task.entry_name + " */ ";
    String query_to_execute = query_prefix + task.query_str;
    String query_to_show_in_logs = query_prefix + task.query_for_logging;

    ReadBufferFromString istr(query_to_execute);
    QueryScope query_scope;

    try
    {
        auto query_context = task.makeQueryContext(context, zookeeper);
        /// Without the user, the query has the rights on named collections that its initiator required, see `executeDDLQueryOnCluster`.
        query_context->setReplayNamedCollectionRights(getNamedCollectionsOfQuery(task.query).getRights());
        /// Parallel replicas would send the `SELECT` of `CREATE ... AS SELECT` over the interserver secret, which a replay without a user cannot do.
        if (query_context->getClientInfo().initial_user.empty())
            query_context->setSetting("enable_parallel_replicas", Field{0});

        /// The initiator refuses such a partition value when the entry does not carry the initiating user, but each host
        /// decides by its own `distributed_ddl_use_initial_user_and_roles` whether to use it. The replicas of a `Replicated`
        /// database execute only the entries that succeeded on the replica they were submitted to.
        if (task.query && !query_context->getUserID() && !query_context->getClientInfo().is_replicated_database_internal)
        {
            rejectPartitionValuesWithoutInitiatorUser(*task.query);
        }

        chassert(!query_context->getCurrentTransaction());
        if (query_context->getSettingsRef()[Setting::implicit_transaction])
        {
            if (query_context->getSettingsRef()[Setting::throw_on_unsupported_query_inside_transaction])
                throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Cannot begin an implicit transaction inside distributed DDL query");
            query_context->setSetting("implicit_transaction", Field{0});
        }

        query_context->setInitialQueryId(task.entry.initial_query_id);

        if (!task.is_initial_query)
            query_scope = QueryScope::create(query_context);

        NullWriteBuffer nullwb;
        /// A server-owned handler query lifts the parser limits by sending `max_parser_depth = 0` /
        /// `max_parser_backtracks = 0` with the entry settings (see `executeQueryImpl`), which
        /// `makeQueryContext` has applied to `query_context` clamped to this host's constraints.
        /// Ordinary distributed DDL therefore keeps this host's parser limits. `query_to_execute` is SQL
        /// this server formatted rather than text the initiator typed, so `makeQueryContext` resets `dialect`
        /// on the replay context and the parse of the text is not bounded by the entry's `max_query_size`
        /// (the setting itself is kept: it also bounds the metadata size an `ALTER` may produce).
        executeQuery(
            istr,
            nullwb,
            query_context,
            {},
            QueryFlags{
                .internal = internal,
                .distributed_backup_restore = task.entry.is_backup_restore,
                .parse_server_formatted_query_text = true });

        if (auto txn = query_context->getZooKeeperMetadataTransaction())
        {
            /// Most queries commit changes to ZooKeeper right before applying local changes,
            /// but some queries does not support it, so we have to do it here.
            if (!txn->isExecuted())
                txn->commit();
        }
    }
    catch (const DB::Exception & e)
    {
        if (task.is_initial_query)
            throw;

        task.execution_status = ExecutionStatus::fromCurrentException();

        /// We use return value of tryExecuteQuery(...) in tryExecuteQueryOnSingleReplica(...) to determine
        /// if replica has stopped being leader and we should retry query.
        /// However, for the majority of exceptions there is no sense to retry, because most likely we will just
        /// get the same exception again. So we return false only for several special exception codes,
        /// and consider query as executed with status "failed" and return true in other cases.
        /// `TABLE_IS_READ_ONLY` is retriable: it usually comes from a temporary ZooKeeper disconnect
        /// on `ReplicatedMergeTree`. `TABLE_IS_PERMANENTLY_READ_ONLY` is not retriable: it is raised
        /// by the `table_readonly` setting or static storage, where retrying would loop forever.
        bool no_sense_to_retry = e.code() != ErrorCodes::KEEPER_EXCEPTION &&
                                 e.code() != ErrorCodes::UNFINISHED &&
                                 e.code() != ErrorCodes::NOT_A_LEADER &&
                                 e.code() != ErrorCodes::TABLE_IS_READ_ONLY &&
                                 e.code() != ErrorCodes::CANNOT_ASSIGN_ALTER &&
                                 e.code() != ErrorCodes::CANNOT_ALLOCATE_MEMORY &&
                                 e.code() != ErrorCodes::TOO_MANY_SIMULTANEOUS_QUERIES &&
                                 e.code() != ErrorCodes::MEMORY_LIMIT_EXCEEDED;

        tryLogCurrentException(
            log, String(fmt::format("Query {} wasn't finished successfully, retriable {}", query_to_show_in_logs, !no_sense_to_retry)));
        return no_sense_to_retry;
    }
    catch (...)
    {
        if (task.is_initial_query)
            throw;

        task.execution_status = ExecutionStatus::fromCurrentException();
        tryLogCurrentException(log, "Query " + query_to_show_in_logs + " wasn't finished successfully");

        /// We don't know what exactly happened, but maybe it's Poco::NetException or std::bad_alloc,
        /// so we consider unknown exception as retryable error.
        return false;
    }

    task.execution_status = ExecutionStatus(0);
    LOG_DEBUG(log, "Executed query: {}", query_to_show_in_logs);

    return true;
}

void DDLWorker::updateMaxDDLEntryID(const String & entry_name)
{
    UInt32 id = DDLTaskBase::getLogEntryNumber(entry_name);
    auto prev_id = max_id.load(std::memory_order_relaxed);
    while (prev_id < id)
    {
        if (max_id.compare_exchange_weak(prev_id, id))
        {
            if (max_entry_metric)
                CurrentMetrics::set(*max_entry_metric, id);
            break;
        }
    }
}

void DDLWorker::processTask(DDLTaskBase & task, const ZooKeeperPtr & zookeeper, bool internal_query)
{
    auto component_guard = Coordination::setCurrentComponent("DDLWorker::processTask");
    LOG_DEBUG(log, "Processing task {} (query: {}, backup restore: {})", task.entry_name, task.query_for_logging, task.entry.is_backup_restore);
    chassert(!task.completely_processed);

    /// Setup tracing context on current thread for current DDL
    OpenTelemetry::TracingContextHolder tracing_ctx_holder(__PRETTY_FUNCTION__,
        task.entry.tracing_context,
        this->context->getOpenTelemetrySpanLog());
    tracing_ctx_holder.root_span.kind = OpenTelemetry::SpanKind::CONSUMER;
    tracing_ctx_holder.root_span.addAttribute("clickhouse.ddl_entry.initial_query_id", task.entry.initial_query_id);

    String active_node_path = task.getActiveNodePath();
    String finished_node_path = task.getFinishedNodePath();

    /// Step 1: Create ephemeral node in active/ status dir.
    /// It allows other hosts to understand that task is currently executing (useful for system.distributed_ddl_queue)
    /// and protects from concurrent deletion or the task.

    /// It will tryRemove(...) on exception
    auto active_node = zkutil::EphemeralNodeHolder::existing(active_node_path, *zookeeper);

    /// Try fast path
    const String canary_value = Field(ServerUUID::get()).dump();
    auto create_active_res = zookeeper->tryCreate(active_node_path, canary_value, zkutil::CreateMode::Ephemeral);
    if (create_active_res != Coordination::Error::ZOK)
    {
        if (create_active_res != Coordination::Error::ZNONODE && create_active_res != Coordination::Error::ZNODEEXISTS)
        {
            chassert(Coordination::isHardwareError(create_active_res));
            throw Coordination::Exception::fromPath(create_active_res, active_node_path);
        }

        /// Status dirs were not created in enqueueQuery(...) or someone is removing entry
        if (create_active_res == Coordination::Error::ZNONODE)
        {
            chassert(dynamic_cast<DatabaseReplicatedTask *>(&task) == nullptr);
            if (task.was_executed)
            {
                /// Special case:
                /// Task was executed (and we are trying to write status after connection loss) ==> Status dirs were previously created.
                /// (Status dirs were previously created AND active/ does not exist) ==> Task was removed.
                /// We cannot write status, but it's not required anymore, because no one will try to execute it again.
                /// So we consider task as completely processed.
                LOG_WARNING(log, "Task {} is executed, but looks like entry {} was deleted, cannot write status", task.entry_name, task.entry_path);
                task.completely_processed = true;
                return;
            }
            createStatusDirs(task.entry_path, zookeeper);
        }

        if (create_active_res == Coordination::Error::ZNODEEXISTS)
        {
            /// Connection has been lost and now we are retrying,
            /// but our previous ephemeral node still exists.
            zookeeper->deleteEphemeralNodeIfContentMatches(active_node_path, canary_value);
        }

        zookeeper->create(active_node_path, canary_value, zkutil::CreateMode::Ephemeral);
    }

    /// We must hold the lock until task execution status is committed to ZooKeeper,
    /// otherwise another replica may try to execute query again.
    std::unique_ptr<zkutil::ZooKeeperLock> execute_on_single_replica_lock;

    /// Step 2: Execute query from the task.
    if (!task.was_executed)
    {
        /// If table and database engine supports it, they will execute task.ops by their own in a single transaction
        /// with other zk operations (such as appending something to ReplicatedMergeTree log, or
        /// updating metadata in Replicated database), so we make create request for finished_node_path with status "0",
        /// which means that query executed successfully.
        task.ops.emplace_back(zkutil::makeRemoveRequest(active_node_path, -1));
        task.ops.emplace_back(zkutil::makeCreateRequest(finished_node_path, ExecutionStatus(0).serializeText(), zkutil::CreateMode::Persistent));

        bool retriable = false;
        try
        {
            LOG_DEBUG(log, "Executing query: {}", task.query_for_logging);

            StoragePtr storage;
            if (auto * query_with_table = dynamic_cast<ASTQueryWithTableAndOutput *>(task.query.get()); query_with_table)
            {
                if (query_with_table->table)
                {
                    /// It's not CREATE DATABASE
                    auto table_id = context->tryResolveStorageID(*query_with_table, Context::ResolveOrdinary);
                    storage = DatabaseCatalog::instance().tryGetTable(table_id, context);
                }

                task.execute_on_single_replica = storage && taskShouldBeExecutedOnLeader(task.query, storage) && !task.is_circular_replicated;
            }

            if (task.execute_on_single_replica)
            {
                retriable = !tryExecuteQueryOnSingleReplica(task, storage, task.entry_path, zookeeper, execute_on_single_replica_lock);
            }
            else
            {
                storage.reset();
                retriable = !tryExecuteQuery(task, zookeeper, internal_query);
            }
        }
        catch (const Coordination::Exception &)
        {
            throw;
        }
        catch (...)
        {
            if (task.is_initial_query)
                throw;
            tryLogCurrentException(log, "An error occurred before execution of DDL task: ");
            task.execution_status = ExecutionStatus::fromCurrentException("An error occurred before execution");
        }
        if (task.execution_status.code != 0)
        {
            bool status_written_by_table_or_db = task.ops.empty();
            bool is_replicated_database_task = dynamic_cast<DatabaseReplicatedTask *>(&task);
            /// The single-replica path and Replicated databases bound their retries themselves.
            if (retriable && !is_replicated_database_task && !task.execute_on_single_replica)
            {
                std::lock_guard lock(failed_attempts_mutex);
                size_t & attempts = failed_attempts[task.entry_name];
                ++attempts;
                retriable = attempts <= MAX_TRIES_TO_EXECUTE;
                if (!retriable)
                    LOG_WARNING(log, "Maximum retries count for task {} exceeded, finishing it with the last error", task.entry_name);
            }

            if (status_written_by_table_or_db || is_replicated_database_task || retriable)
            {
                throw Exception(ErrorCodes::UNFINISHED, "Unexpected error: {}", task.execution_status.message);
            }

            /// task.ops where not executed by table or database engine, so DDLWorker is responsible for
            /// writing query execution status into ZooKeeper.
            task.ops.emplace_back(zkutil::makeSetRequest(finished_node_path, task.execution_status.serializeText(), -1));
        }

        {
            std::lock_guard lock(failed_attempts_mutex);
            failed_attempts.erase(task.entry_name);
        }

        /// We need to distinguish ZK errors occurred before and after query executing
        task.was_executed = true;
    }

    /// Step 3: Create node in finished/ status dir and write execution status.
    /// FIXME: if server fails right here, the task will be executed twice. We need WAL here.
    /// NOTE: If ZooKeeper connection is lost here, we will try again to write query status.
    /// NOTE: If both table and database are replicated, task is executed in single ZK transaction.

    bool status_written = task.ops.empty();
    if (!status_written)
    {
        zookeeper->multi(task.ops);
        task.ops.clear();
    }

    /// Active node was removed in multi ops
    active_node->setAlreadyRemoved();

    task.createSyncedNodeIfNeed(zookeeper);
    updateMaxDDLEntryID(task.entry_name);
    task.completely_processed = true;
    subsequent_errors_count = 0;
}


bool DDLWorker::taskShouldBeExecutedOnLeader(const ASTPtr & ast_ddl, const StoragePtr & storage)
{
    /// Pure DROP queries have to be executed on each node separately
    if (auto * query = ast_ddl->as<ASTDropQuery>(); query && query->kind != ASTDropQuery::Kind::Truncate)
        return false;

    /// These queries run on one replica per shard of a replicated table, and replication carries
    /// the result to the other replicas. `UPDATE` must be here: it is not idempotent, so running
    /// it on every replica would apply `SET v = v + 1` once per replica.
    if (!ast_ddl->as<ASTAlterQuery>() &&
        !ast_ddl->as<ASTOptimizeQuery>() &&
        !ast_ddl->as<ASTDropQuery>() &&
        !ast_ddl->as<ASTCreateIndexQuery>() &&
        !ast_ddl->as<ASTDropIndexQuery>() &&
        !ast_ddl->as<ASTDeleteQuery>() &&
        !ast_ddl->as<ASTUpdateQuery>())
        return false;

    if (auto * alter = ast_ddl->as<ASTAlterQuery>())
    {
        // Setting/comment alters should be executed on all replicas, including
        // mixed batches (e.g. MODIFY COMMENT ..., MODIFY SETTING ...) that match
        // neither single-type predicate. The storage layer applies such commands
        // as local metadata without a replicated log entry, so leader-only routing
        // would leave the followers diverged.
        if (alter->isSettingsAlter() ||
            alter->isFreezeAlter() ||
            alter->isUnlockSnapshot() ||
            alter->isMovePartitionToDiskOrVolumeAlter() ||
            alter->isCommentAlter() ||
            alter->isSettingsOrCommentAlter())
            return false;

        /// A materialized view hands the mutations of an `ALTER` to its inner table, so for an `ALTER` made of mutations
        /// only, the inner table's replication decides where it runs.
        auto is_mutation = [](const ASTPtr & child)
        {
            const auto * command = child->as<ASTAlterCommand>();
            return command->type != ASTAlterCommand::EXECUTE_COMMAND && !AlterCommand::parse(command) && !PartitionCommand::parse(command);
        };
        if (auto view = castStorage<StorageMaterializedView>(storage, DeferredTable::Load); view && view->hasInnerTable()
            && alter->command_list && std::ranges::all_of(alter->command_list->children, is_mutation))
        {
            auto target = view->tryGetTargetTable();
            return target && target->supportsReplication();
        }
    }

    return storage->supportsReplication();
}

bool DDLWorker::tryExecuteQueryOnSingleReplica(
    DDLTaskBase & task,
    StoragePtr storage,
    const String & /*node_path*/,
    const ZooKeeperPtr & zookeeper,
    std::unique_ptr<zkutil::ZooKeeperLock> & execute_on_single_replica_lock)
{
    String shard_path = task.getShardNodePath();
    String is_executed_path = zkutil::joinZooKeeperPath(shard_path, "executed");
    String tries_to_execute_path = zkutil::joinZooKeeperPath(shard_path, "tries_to_execute");
    String max_tries_exceeded_path = zkutil::joinZooKeeperPath(shard_path, "max_tries_exceeded");
    chassert(shard_path.starts_with(zkutil::joinZooKeeperPath(task.entry_path, "shards") + "/"));
    zookeeper->createIfNotExists(zkutil::joinZooKeeperPath(task.entry_path, "shards"), "");
    zookeeper->createIfNotExists(shard_path, "");

    /// Leader replica creates is_executed_path node on successful query execution.
    /// We will remove create_shard_flag from zk operations list, if current replica is just waiting for leader to execute the query.
    auto create_shard_flag = zkutil::makeCreateRequest(is_executed_path, task.host_id_str, zkutil::CreateMode::Persistent);

    /// Node exists, or we will create or we will get an exception
    zookeeper->tryCreate(tries_to_execute_path, "0", zkutil::CreateMode::Persistent);

    static constexpr int MAX_EXECUTION_TIMEOUT_SEC = 3600;

    String executed_by;

    Coordination::EventPtr event = std::make_shared<Poco::Event>();
    /// We must use exists request instead of get, because zookeeper will not setup event
    /// for non existing node after get request
    if (zookeeper->existsWatch(is_executed_path, nullptr, Coordination::WatchCallbackPtrOrEventPtr{event, ProfileEvents::ZooKeeperWatchTriggeredDistributedDDL}))
    {
        LOG_DEBUG(log, "Task {} has already been executed by replica ({}) of the same shard.", task.entry_name, zookeeper->get(is_executed_path));
        if (auto op = task.getOpToUpdateLogPointer())
            task.ops.push_back(op);
        return true;
    }

    pcg64 rng(randomSeed());

    execute_on_single_replica_lock = createSimpleZooKeeperLock(zookeeper, shard_path, "lock", task.host_id_str);

    Stopwatch stopwatch;

    bool executed_by_us = false;
    bool executed_by_other_leader = false;

    bool extra_attempt_for_replicated_database = false;
    bool max_tries_exceeded = false;
    const bool is_replicated_database_task = dynamic_cast<DatabaseReplicatedTask *>(&task) != nullptr;

    /// Defensive programming. One hour is more than enough to execute almost all DDL queries.
    /// If it will be very long query like ALTER DELETE for a huge table it's still will be executed,
    /// but DDL worker can continue processing other queries.
    while (stopwatch.elapsedSeconds() <= MAX_EXECUTION_TIMEOUT_SEC)
    {
        // Should return as soon as possible if the table is dropped or detached, so we will release StoragePtr
        bool replica_dropped = storage->is_dropped;
        if (replica_dropped)
        {
            /// We have to exit (and release StoragePtr) if the replica is being restarted,
            /// but we can retry in this case, so don't write execution status
            if (storage->is_being_restarted)
                throw Exception(ErrorCodes::UNFINISHED, "Cannot execute replicated DDL query, table is dropped or detached permanently");
            LOG_WARNING(log, ", task {} will not be executed.", task.entry_name);
            task.execution_status = ExecutionStatus(ErrorCodes::UNFINISHED, "Cannot execute replicated DDL query, table is dropped or detached permanently");
            return false;
        }

        /// Any replica tries to take lock
        if (execute_on_single_replica_lock->tryLock())
        {
            /// In replicated merge tree we can have multiple leaders. So we can
            /// be "leader" and took lock, but another "leader" replica may have
            /// already executed this task.
            if (zookeeper->tryGet(is_executed_path, executed_by))
            {
                LOG_DEBUG(log, "Task {} has already been executed by replica ({}) of the same shard.", task.entry_name, executed_by);
                executed_by_other_leader = true;
                if (auto op = task.getOpToUpdateLogPointer())
                    task.ops.push_back(op);
                break;
            }

            /// Checking and incrementing counter exclusively.
            size_t counter = parse<int>(zookeeper->get(tries_to_execute_path));
            if (counter > MAX_TRIES_TO_EXECUTE)
            {
                /// Replicated databases have their own retries, limiting retries here would break outer retries
                if (is_replicated_database_task)
                    extra_attempt_for_replicated_database = true;
                else
                {
                    zookeeper->createIfNotExists(max_tries_exceeded_path, task.host_id_str);
                    max_tries_exceeded = true;
                    break;
                }
            }

            zookeeper->set(tries_to_execute_path, toString(counter + 1));

            task.ops.push_back(create_shard_flag);
            SCOPE_EXIT_MEMORY({ if (!executed_by_us && !task.ops.empty()) task.ops.pop_back(); });

            /// If the leader will unexpectedly changed this method will return false
            /// and on the next iteration new leader will take lock
            if (tryExecuteQuery(task, zookeeper, /*internal=*/ false))
            {
                executed_by_us = true;
                break;
            }
            if (extra_attempt_for_replicated_database)
                break;
        }

        /// Waiting for someone who will execute query and change is_executed_path node
        if (event->tryWait(std::uniform_int_distribution<int>(0, 1000)(rng)))
        {
            LOG_DEBUG(log, "Task {} has already been executed by replica ({}) of the same shard.", task.entry_name, zookeeper->get(is_executed_path));
            executed_by_other_leader = true;
            if (auto op = task.getOpToUpdateLogPointer())
                task.ops.push_back(op);
            break;
        }

        if (zookeeper->exists(max_tries_exceeded_path))
        {
            LOG_WARNING(log, "Maximum retries count for task {} exceeded, cannot execute replicated DDL query", task.entry_name);
            max_tries_exceeded = true;
            break;
        }

        String tries_count;
        zookeeper->tryGet(tries_to_execute_path, tries_count);
        if (parse<int>(tries_count) > MAX_TRIES_TO_EXECUTE)
        {
            LOG_WARNING(
                log,
                "Maximum retries count for task {} exceeded, waiting until the shard lock holder confirms no attempt is in flight",
                task.entry_name);
        }

        /// Will try to wait or execute
        LOG_TRACE(
            log, "Task {} still not executed, will try to wait for it or execute ourselves, tries count {}", task.entry_name, tries_count);
    }

    chassert(!(executed_by_us && executed_by_other_leader));

    /// Not executed by leader so was not executed at all
    if (!executed_by_us && !executed_by_other_leader)
    {
        /// If we failed with timeout
        if (stopwatch.elapsedSeconds() >= MAX_EXECUTION_TIMEOUT_SEC)
        {
            LOG_WARNING(log, "Task {} was not executed by anyone, maximum timeout {} seconds exceeded", task.entry_name, MAX_EXECUTION_TIMEOUT_SEC);
            task.execution_status = ExecutionStatus(ErrorCodes::TIMEOUT_EXCEEDED, "Cannot execute replicated DDL query, timeout exceeded");
        }
        else /// If we exceeded amount of tries
        {
            LOG_WARNING(log, "Task {} was not executed by anyone, maximum number of retries exceeded", task.entry_name);
            bool keep_original_error = extra_attempt_for_replicated_database && task.execution_status.code;
            if (!keep_original_error)
                task.execution_status = ExecutionStatus(ErrorCodes::UNFINISHED, "Cannot execute replicated DDL query, maximum retries exceeded");
        }
        return max_tries_exceeded;
    }

    if (executed_by_us)
        LOG_DEBUG(log, "Task {} executed by current replica", task.entry_name);
    else // if (executed_by_other_leader)
        LOG_DEBUG(log, "Task {} has already been executed by replica ({}) of the same shard.", task.entry_name, zookeeper->get(is_executed_path));

    return true;
}


void DDLWorker::cleanupQueue(Int64, const ZooKeeperPtr & zookeeper)
{
    LOG_DEBUG(log, "Cleaning queue");

    Strings queue_nodes = zookeeper->getChildren(queue_dir);
    filterAndSortQueueNodes(queue_nodes);

    for (auto it = queue_nodes.cbegin(); it < queue_nodes.cend(); ++it)
    {
        if (stop_flag)
            return;

        String node_name = *it;
        String node_path = zkutil::joinZooKeeperPath(queue_dir, node_name);

        Coordination::Stat stat;

        try
        {
            /// Already deleted
            if (!zookeeper->exists(node_path, &stat))
                continue;

            if (!canRemoveQueueEntry(node_name, stat))
                continue;

            /// At first we remove entry/active node to prevent staled hosts from executing entry concurrently
            auto rm_active_res = zookeeper->tryRemove(zkutil::joinZooKeeperPath(node_path, "active"));
            if (rm_active_res != Coordination::Error::ZOK && rm_active_res != Coordination::Error::ZNONODE)
            {
                if (rm_active_res == Coordination::Error::ZNOTEMPTY)
                    LOG_DEBUG(log, "Task {} should be deleted, but there are active workers. Skipping it.", node_name);
                else
                    LOG_WARNING(log, "Unexpected status code {} on attempt to remove {}/active", rm_active_res, node_name);
                continue;
            }

            /// Now we can safely delete entry
            LOG_INFO(log, "Task {} is outdated, deleting it", node_name);

            /// Ensure node_path/finished exists to prevent staled hosts from processing this entry.
            /// If a host calls createStatusDirs and finds that it created node_path/active
            /// but node_path/finished already exists, it will detect concurrent deletion and back off.
            /// This also handles the rare case when the initiator lost connection after enqueueing the entry
            /// and never created status dirs (node_path/finished didn't exist).
            zookeeper->tryCreate(zkutil::joinZooKeeperPath(node_path, "finished"), {}, zkutil::CreateMode::Persistent);

            /// We recursively delete all nodes except node_path/finished to prevent staled hosts from
            /// creating node_path/active node (see createStatusDirs(...))
            zookeeper->tryRemoveChildrenRecursive(node_path, /* probably_flat */ false, zkutil::RemoveException{"finished"});

            /// And then we remove node_path and node_path/finished in a single transaction
            Coordination::Requests ops;
            Coordination::Responses res;
            ops.emplace_back(zkutil::makeCheckRequest(node_path, -1));  /// See a comment below
            ops.emplace_back(zkutil::makeRemoveRequest(zkutil::joinZooKeeperPath(node_path, "finished"), -1));
            ops.emplace_back(zkutil::makeRemoveRequest(node_path, -1));
            auto rm_entry_res = zookeeper->tryMulti(ops, res);

            if (rm_entry_res == Coordination::Error::ZNONODE)
            {
                /// Most likely both node_path/finished and node_path were removed concurrently.
                continue;
            }
            zkutil::KeeperMultiException::check(rm_entry_res, ops, res);
            entries_to_skip.remove(node_name);
        }
        catch (...)
        {
            LOG_INFO(log, "An error occurred while checking and cleaning task {} from queue: {}", node_name, getCurrentExceptionMessage(false));
        }
    }
}

bool DDLWorker::canRemoveQueueEntry(const String & entry_name, const Coordination::Stat & stat)
{
    /// Delete node if its lifetime is expired (according to task_max_lifetime parameter)
    constexpr UInt64 zookeeper_time_resolution = 1000;
    Int64 zookeeper_time_seconds = stat.ctime / zookeeper_time_resolution;
    bool node_lifetime_is_expired = zookeeper_time_seconds + task_max_lifetime < Poco::Timestamp().epochTime();

    /// If too many nodes in task queue (> max_tasks_in_queue), delete oldest one
    UInt32 entry_number = DDLTaskBase::getLogEntryNumber(entry_name);
    /// Subtract rather than add, so that a huge `max_tasks_in_queue` does not wrap around.
    const UInt32 current_max_id = max_id.load(std::memory_order_relaxed);
    bool node_is_outside_max_window = entry_number < current_max_id && current_max_id - entry_number > max_tasks_in_queue;

    return node_lifetime_is_expired || node_is_outside_max_window;
}

/// Try to create nonexisting "status" dirs for a node
void DDLWorker::createStatusDirs(const std::string & node_path, const ZooKeeperPtr & zookeeper)
{
    Coordination::Requests ops;
    ops.emplace_back(zkutil::makeCreateRequest(zkutil::joinZooKeeperPath(node_path, "active"), {}, zkutil::CreateMode::Persistent));
    ops.emplace_back(zkutil::makeCreateRequest(zkutil::joinZooKeeperPath(node_path, "finished"), {}, zkutil::CreateMode::Persistent));

    Coordination::Responses responses;
    Coordination::Error code = zookeeper->tryMulti(ops, responses);

    bool both_created = code == Coordination::Error::ZOK;

    /// Failed on attempt to create node_path/active because it exists, so node_path/finished must exist too
    bool both_already_exists = responses.size() == 2 && responses[0]->error == Coordination::Error::ZNODEEXISTS
                                                     && responses[1]->error == Coordination::Error::ZRUNTIMEINCONSISTENCY;
    chassert(!both_already_exists || (zookeeper->exists(zkutil::joinZooKeeperPath(node_path, "active")) && zookeeper->exists(zkutil::joinZooKeeperPath(node_path, "finished"))));

    /// Failed on attempt to create node_path/finished, but node_path/active does not exist
    bool is_currently_deleting = responses.size() == 2 && responses[0]->error == Coordination::Error::ZOK
                                                       && responses[1]->error == Coordination::Error::ZNODEEXISTS;
    if (both_created || both_already_exists)
        return;

    if (is_currently_deleting)
    {
        cleanup_event->set();
        throw Exception(ErrorCodes::UNFINISHED, "Cannot create znodes (status) for {} in [Zoo]Keeper, "
                        "most likely because someone is deleting it concurrently", node_path);
    }

    /// Connection lost or entry was removed
    chassert(Coordination::isHardwareError(code) || code == Coordination::Error::ZNONODE);
    zkutil::KeeperMultiException::check(code, ops, responses);
}


String DDLWorker::enqueueQuery(DDLLogEntry & entry, const ZooKeeperRetriesInfo & retries_info)
{
    auto component_guard = Coordination::setCurrentComponent("DDLWorker::enqueueQuery");
    if (stop_flag)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Can't enqueue a query after shutdown");

    if (entry.hosts.empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Empty host list in a distributed DDL task");

    String node_path;
    if (retries_info.max_retries > 0)
    {
        ZooKeeperRetriesControl retries_ctl{"DDLWorker::enqueueQuery", log, retries_info};
        retries_ctl.retryLoop([&]{
            node_path = enqueueQueryAttempt(entry);
        });
    }
    else
    {
        node_path = enqueueQueryAttempt(entry);
    }
    return node_path;
}


String DDLWorker::enqueueQueryAttempt(DDLLogEntry & entry)
{
    auto zookeeper = getZooKeeperFromContext();

    String query_path_prefix = zkutil::joinZooKeeperPath(queue_dir, "query-");
    zookeeper->createAncestors(query_path_prefix);

    NameSet host_ids;
    for (const HostID & host : entry.hosts)
        host_ids.emplace(host.toString());
    createReplicaDirs(zookeeper, host_ids);

    String node_path = zookeeper->create(query_path_prefix, entry.toString(), zkutil::CreateMode::PersistentSequential);
    if (max_pushed_entry_metric)
    {
        String str_buf = node_path.substr(query_path_prefix.length());
        DB::ReadBufferFromString in(str_buf);
        CurrentMetrics::Value pushed_entry = 0;
        readText(pushed_entry, in);
        pushed_entry = std::max(CurrentMetrics::get(*max_pushed_entry_metric), pushed_entry);
        CurrentMetrics::set(*max_pushed_entry_metric, pushed_entry);
    }

    /// We cannot create status dirs in a single transaction with previous request,
    /// because we don't know node_path until previous request is executed.
    /// Se we try to create status dirs here or later when we will execute entry.
    try
    {
        createStatusDirs(node_path, zookeeper);
    }
    catch (...)
    {
        LOG_INFO(log, "An error occurred while creating auxiliary ZooKeeper directories in {} . They will be created later. Error : {}", node_path, getCurrentExceptionMessage(true));
    }

    return node_path;
}


bool DDLWorker::initializeMainThread()
{
    chassert(!initialized);
    DB::setThreadName(ThreadName::DDL_WORKER);
    LOG_DEBUG(log, "Initializing DDLWorker thread");

    auto component_guard = Coordination::setCurrentComponent("DDLWorker::initializeMainThread");
    while (!stop_flag)
    {
        try
        {
            auto zookeeper = getAndSetZooKeeper();
            zookeeper->createAncestors(queue_dir + "/");
            initializeReplication();
            markReplicasActive(/*reinitialized=*/true);
            initialized = true;
            return true;
        }
        catch (const Coordination::Exception & e)
        {
            if (!Coordination::isHardwareError(e.code))
            {
                /// A logical error.
                LOG_ERROR(log, "ZooKeeper error: {}. Failed to start DDLWorker.", getCurrentExceptionMessage(true));
                chassert(false);  /// Catch such failures in tests with debug build
            }

            tryLogCurrentException(__PRETTY_FUNCTION__);
        }
        catch (...)
        {
            tryLogCurrentException(log, "Cannot initialize DDL queue.");
        }

        /// Avoid busy loop when ZooKeeper is not available.
        /// Use an interruptible wait so that shutdown() can wake us up immediately
        /// instead of waiting for the full sleep duration.
        queue_updated_event->tryWait(5000);
    }

    return false;
}

void DDLWorker::runMainThread()
{
    auto mark_reinitializing = [&]()
    {
        LOG_INFO(log, "Marking reinitializing");
        initialized = false;
        /// It will wait for all threads in pool to finish and will not rethrow exceptions (if any).
        /// We create new thread pool to forget previous exceptions.
        if (1 < pool_size)
            worker_pool = std::make_unique<ThreadPool>(
                CurrentMetrics::DDLWorkerThreads,
                CurrentMetrics::DDLWorkerThreadsActive,
                CurrentMetrics::DDLWorkerThreadsScheduled,
                pool_size);
    };

    auto reset_state = [&]()
    {
        mark_reinitializing();
        /// Clear other in-memory state, like server just started.
        current_tasks.clear();
        first_failed_task_name.reset();
        last_skipped_entry_name.reset();
        max_id = 0;
        LOG_INFO(log, "Cleaned DDLWorker state");
    };


    DB::setThreadName(ThreadName::DDL_WORKER);
    LOG_INFO(log, "Starting DDLWorker thread");
    auto component_guard = Coordination::setCurrentComponent("DDLWorker::runMainThread");
    const Int32 dns_cache_update_period = context->getServerSettings()[ServerSetting::dns_cache_update_period];
    const long release_non_local_host_ids_period_ms = std::max(1, dns_cache_update_period) * 1000L;
    while (!stop_flag)
    {
        try
        {
            if (reset_state_requested.exchange(false))
            {
                LOG_INFO(log, "Resetting state as requested");
                reset_state();
            }

            bool reinitialized = !initialized;

            /// Reinitialize DDLWorker state (including ZooKeeper connection) if required
            if (reinitialized)
            {
                /// Stopped
                if (!initializeMainThread())
                    break;

                LOG_DEBUG(log, "Initialized DDLWorker thread");
            }

            if (host_ids_updated.exchange(false))
                markReplicasActive(/*reinitialized=*/false);

            cleanup_event->set();
            scheduleTasks(reinitialized);
            subsequent_errors_count = 0;

            LOG_DEBUG(log, "Waiting for queue updates");
            while (!queue_updated_event->tryWait(release_non_local_host_ids_period_ms))
                releaseNonLocalHostIDs();
        }
        catch (const Coordination::Exception & e)
        {
            subsequent_errors_count = 0;
            if (Coordination::isHardwareError(e.code))
            {
                mark_reinitializing();
                LOG_INFO(log, "Lost ZooKeeper connection, will try to connect again: {}", getCurrentExceptionMessage(true));
            }
            else
            {
                LOG_ERROR(log, "Unexpected ZooKeeper error, will try to restart main thread: {}", getCurrentExceptionMessage(true));
                reset_state();
            }
            queue_updated_event->tryWait(1000);
        }
        catch (...)
        {
            String message = getCurrentExceptionMessage(/*with_stacktrace*/ true);
            if (subsequent_errors_count)
            {
                if (last_unexpected_error == message)
                {
                    ++subsequent_errors_count;
                }
                else
                {
                    subsequent_errors_count = 1;
                    last_unexpected_error = message;
                }
            }
            else
            {
                subsequent_errors_count = 1;
                last_unexpected_error = message;
            }

            LOG_ERROR(log, "Unexpected error ({} times in a row), will try to restart main thread: {}", subsequent_errors_count.load(), message);

            /// Sleep before retrying, but use an interruptible wait
            /// so that shutdown() can wake us up promptly.
            queue_updated_event->tryWait(5000);
            /// Reset state after sleeping, so DatabaseReplicated::canExecuteReplicatedMetadataAlter()
            /// will have a chance even when the database got stuck in infinite retries
            reset_state();
        }
    }
}

void DDLWorker::initializeReplication()
{
    auto zookeeper = getZooKeeper();
    zookeeper->createAncestors(replicas_dir + "/");
}

void DDLWorker::createReplicaDirs(const ZooKeeperPtr & zookeeper, const NameSet & host_ids)
{
    auto component_guard = Coordination::setCurrentComponent("DDLWorker::createReplicaDirs");
    for (const auto & host_id : host_ids)
    {
        LOG_INFO(log, "Creating replica dir for host id {}", host_id);
        zookeeper->createAncestors(zkutil::joinZooKeeperPath(replicas_dir, host_id) + "/");
    }
}

void DDLWorker::markReplicasActive(bool reinitialized)
{
    auto zookeeper = getZooKeeper();
    const auto maybe_secure_port = context->getTCPPortSecure();
    const auto port = context->getTCPPort();

    auto all_host_ids = getAllHostIDsFromClusters();

    // Add interserver IO host IDs for Replicated DBs
    try
    {
        auto host_port = context->getInterserverIOAddress();
        HostID interserver_io_host_id = {host_port.first, port};
        all_host_ids.emplace(interserver_io_host_id.toString());
        LOG_INFO(log, "Add interserver IO host ID {}", interserver_io_host_id.toString());
        if (maybe_secure_port)
        {
            HostID interserver_io_secure_host_id = {host_port.first, *maybe_secure_port};
            all_host_ids.emplace(interserver_io_secure_host_id.toString());
            LOG_INFO(log, "Add interserver IO secure host ID {}", interserver_io_secure_host_id.toString());
        }
    }
    catch (const Exception & e)
    {
        LOG_INFO(log, "Unable to get interserver IO address, error {}", e.what());
    }

    createReplicaDirs(zookeeper, all_host_ids);

    if (reinitialized)
    {
        // Reset all active_node_holders
        for (auto & it : active_node_holders)
        {
            auto & active_node_holder = it.second.second;
            if (active_node_holder)
                active_node_holder->setAlreadyRemoved();
            active_node_holder.reset();
        }
        active_node_holders.clear();
    }


    Coordination::Stat replicas_stat;
    Strings host_ids = zookeeper->getChildren(replicas_dir, &replicas_stat);
    NameSet local_host_ids;
    NameSet checking_host_ids;
    checking_host_ids.reserve(host_ids.size());
    for (const auto & host_id : host_ids)
    {
        bool is_self_host = false;
        try
        {
            HostID host = HostID::fromString(host_id);
            checking_host_ids.insert(host.toString());

            is_self_host = DDLTask::isSelfHostID(log, host, maybe_secure_port, port);
        }
        catch (const Exception & e)
        {
            LOG_WARNING(log, "Unable to check if host {} is a local address, exception: {}", host_id, e.displayText());
            continue;
        }

        LOG_INFO(log, "Self host_id ({}) = {}", host_id, is_self_host);
        if (is_self_host)
        {
            local_host_ids.emplace(host_id);
            continue;
        }

        if (!reinitialized)
        {
            /// Remove this host_id from active_node_holders
            auto it = active_node_holders.find(host_id);
            if (it != active_node_holders.end())
            {
                auto & active_node_holder = it->second.second;
                if (active_node_holder)
                    active_node_holder->setAlreadyRemoved();
                active_node_holder.reset();

                active_node_holders.erase(it);
            }
            continue;
        }
    }

    for (const auto & host_id : local_host_ids)
    {
        auto it = active_node_holders.find(host_id);
        if (it != active_node_holders.end())
            continue;

        String active_path = zkutil::joinZooKeeperPath(replicas_dir, host_id, "active");
        String active_id = toString(ServerUUID::get());

        LOG_TRACE(log, "Trying to mark a replica active: active_path={}, active_id={}", active_path, active_id);
        if (HostID::fromString(host_id).isLoopbackHost())
        {
            String content;
            Coordination::Stat stat;
            if (zookeeper->tryGet(active_path, content, &stat))
            {
                // For a loopback host, many replicas might try to claim it as their own host.
                // If the host is claimed by a replica, we skip it.
                // Loopback host is supposed to be used in test environment.
                if (content != active_id)
                {
                    LOG_TRACE(log, "HostID {} is a loopback host which is claimed by another replica {}", host_id, content);
                    continue;
                }

                auto code = zookeeper->tryRemove(active_path, stat.version);
                if (code == Coordination::Error::ZBADVERSION)
                {
                    // The node was rewritten after it was read, so the check above no longer describes it.
                    LOG_TRACE(log, "Loopback host {} was rewritten while it was being claimed, skipping it", host_id);
                    continue;
                }
                if (code != Coordination::Error::ZOK && code != Coordination::Error::ZNONODE)
                    throw Coordination::Exception::fromPath(code, active_path);
            }
        }
        else
        {
            zookeeper->deleteEphemeralNodeIfContentMatches(active_path, active_id);
        }
        Coordination::Requests ops;
        Coordination::Responses res;
        ops.emplace_back(zkutil::makeCreateRequest(active_path, active_id, zkutil::CreateMode::Ephemeral));
        /// To bump node mtime
        ops.emplace_back(zkutil::makeSetRequest(zkutil::joinZooKeeperPath(replicas_dir, host_id), "", -1));
        auto code = zookeeper->tryMulti(ops, res);

        /// Another server's `cleanupStaleReplicas` can remove the empty replica dir after `createReplicaDirs`.
        while (code == Coordination::Error::ZNONODE)
        {
            LOG_INFO(log, "Replica dir for host id {} was removed while marking it active, creating it again", host_id);
            createReplicaDirs(zookeeper, {host_id});
            code = zookeeper->tryMulti(ops, res);
        }

        /// We have this tryMulti for a very weird edge case when it's related to localhost.
        /// Each replica may have a localhost as hostid and if we configured multiple replicas to add their
        /// localhosts to some clusters multiple of them may think that they must mark it as active.
        if (code != Coordination::Error::ZOK)
        {
            LOG_WARNING(log, "Cannot mark a replica active: active_path={}, active_id={}, code={}", active_path, active_id, Coordination::errorMessage(code));
            continue;
        }
        else
        {
            LOG_INFO(log, "Marked a replica active: active_path={}, active_id={}", active_path, active_id);
        }

        auto active_node_holder_zookeeper = zookeeper;
        auto active_node_holder = zkutil::EphemeralNodeHolder::existing(active_path, *active_node_holder_zookeeper);
        active_node_holders[host_id] = {active_node_holder_zookeeper, active_node_holder};
    }

    {
        std::lock_guard lock{checked_host_id_set_mutex};
        checked_host_id_set = checking_host_ids;
    }
}

void DDLWorker::releaseNonLocalHostIDs()
{
    if (active_node_holders.empty())
        return;

    const auto maybe_secure_port = context->getTCPPortSecure();
    const auto port = context->getTCPPort();
    const String own_fqdn = getFQDNOrHostName();
    const String active_id = toString(ServerUUID::get());
    auto & resolver = DNSResolver::instance();
    auto zookeeper = getZooKeeper();

    for (auto it = active_node_holders.begin(); it != active_node_holders.end();)
    {
        const String & host_id = it->first;
        HostID host = HostID::fromString(host_id);
        if (host.host_name == own_fqdn || host.isLoopbackHost())
        {
            ++it;
            continue;
        }

        Poco::Net::SocketAddress address;
        try
        {
            resolver.removeHostFromCache(host.host_name);
            address = resolver.resolveAddress(host.host_name, host.port);
        }
        catch (const NetException & e)
        {
            LOG_WARNING(log, "Cannot resolve claimed host ID {}, keeping it: {}", host_id, e.displayText());
            ++it;
            continue;
        }
        catch (const Poco::Net::NetException & e)
        {
            LOG_WARNING(log, "Cannot resolve claimed host ID {}, keeping it: {}", host_id, e.displayText());
            ++it;
            continue;
        }

        if ((maybe_secure_port && isLocalAddress(address, *maybe_secure_port)) || isLocalAddress(address, port))
        {
            ++it;
            continue;
        }

        /// Remove the node only if it is still ours.
        String active_path = fs::path(replicas_dir) / host_id / "active";
        String content;
        Coordination::Stat stat;
        if (zookeeper->tryGet(active_path, content, &stat) && content == active_id)
        {
            auto code = zookeeper->tryRemove(active_path, stat.version);
            if (code != Coordination::Error::ZOK && code != Coordination::Error::ZNONODE && code != Coordination::Error::ZBADVERSION)
                throw Coordination::Exception::fromPath(code, active_path);
        }

        LOG_INFO(log, "Host ID {} resolves to {}, which is not local any more. Released its active node", host_id, address.toString());
        if (auto & holder = it->second.second)
            holder->setAlreadyRemoved();
        it = active_node_holders.erase(it);
    }
}

void DDLWorker::cleanupStaleReplicas(Int64 current_time_seconds, const ZooKeeperPtr & zookeeper)
{
    /// Without `CheckStat` the removal cannot tell the node that was read from a node created again in its place.
    if (!zookeeper->isFeatureEnabled(KeeperFeatureFlag::CHECK_STAT))
        return;

    auto replicas = zookeeper->getChildren(replicas_dir);
    static constexpr Int64 REPLICA_MAX_INACTIVE_SECONDS = 86400;
    UnorderedMapWithMemoryTracking<String, InactiveReplica> still_inactive_replicas;
    for (const auto & replica : replicas)
    {
        const String replica_path = zkutil::joinZooKeeperPath(replicas_dir, replica);
        auto responses = zookeeper->tryGet({replica_path, zkutil::joinZooKeeperPath(replica_path, "active")});
        /// Already removed, e.g. by the cleanup thread of another server
        if (responses[0].error != Coordination::Error::ZOK)
            continue;

        /// Replica not active
        if (responses[1].error == Coordination::Error::ZNONODE)
        {
            const auto & stat = responses[0].stat;
            /// The node's mtime is the time of its last claim, not of the loss of `active`. Any claim changes the stat.
            Int64 first_seen_seconds = current_time_seconds;
            if (auto it = inactive_replicas.find(replica); it != inactive_replicas.end() && it->second.stat == stat)
                first_seen_seconds = it->second.first_seen_seconds;

            /// Replica was not active for too long, let's cleanup to avoid polluting Keeper with
            /// removed replicas
            if (first_seen_seconds + REPLICA_MAX_INACTIVE_SECONDS < current_time_seconds)
            {
                LOG_INFO(log, "Replica {} is stale, removing it", replica);
                Coordination::Requests ops;
                /// Only the node that was read: not created again (czxid), not claimed since (version, cversion).
                ops.emplace_back(zkutil::makeCheckRequest(replica_path, stat.version, /*not_exists=*/ false, Coordination::Stat{
                    .czxid = stat.czxid, .mzxid = -1, .ctime = -1, .mtime = -1, .version = -1, .cversion = stat.cversion,
                    .aversion = -1, .ephemeralOwner = -1, .dataLength = -1, .numChildren = -1, .pzxid = -1}));
                ops.emplace_back(zkutil::makeRemoveRequest(replica_path, stat.version));
                Coordination::Responses remove_responses;
                auto code = zookeeper->tryMulti(ops, remove_responses);
                if (code != Coordination::Error::ZOK)
                    LOG_WARNING(log, "Cannot remove stale replica {}, code {}", replica, Coordination::errorMessage(code));
            }
            else
            {
                still_inactive_replicas.emplace(replica, InactiveReplica{stat, first_seen_seconds});
            }
        }
    }
    inactive_replicas = std::move(still_inactive_replicas);
}

void DDLWorker::runCleanupThread()
{
    DB::setThreadName(ThreadName::DDL_WORKER_CLEANUP);
    LOG_DEBUG(log, "Started DDLWorker cleanup thread");

    auto component_guard = Coordination::setCurrentComponent("DDLWorker::cleanupThread");
    Int64 last_cleanup_time_seconds = 0;
    while (!stop_flag)
    {
        try
        {
            cleanup_event->wait();
            if (stop_flag)
                break;

            Int64 current_time_seconds = Poco::Timestamp().epochTime();
            if (last_cleanup_time_seconds && current_time_seconds < last_cleanup_time_seconds + cleanup_delay_period)
            {
                LOG_TRACE(log, "Too early to clean queue, will do it later.");
                continue;
            }

            /// ZooKeeper connection is recovered by main thread. We will wait for it on cleanup_event.
            auto zookeeper = getZooKeeper();
            if (zookeeper->expired())
                continue;

            cleanupQueue(current_time_seconds, zookeeper);
            cleanupStaleReplicas(current_time_seconds, zookeeper);
            /// A lost session can leave an entry half-deleted, and a host that starts from it is stuck until it is deleted.
            if (zookeeper->expired())
                continue;

            last_cleanup_time_seconds = current_time_seconds;
        }
        catch (...)
        {
            tryLogCurrentException(log, __PRETTY_FUNCTION__);
        }
    }
}

NameSet DDLWorker::getAllHostIDsFromClusters() const
{
    NameSet host_id_set;
    for (const auto & it : context->getClusters())
    {
        auto cluster = it.second;
        for (const auto & host_ids : cluster->getHostIDs())
            for (const auto & host_id : host_ids)
                host_id_set.emplace(host_id);
    }
    return host_id_set;
}
}
