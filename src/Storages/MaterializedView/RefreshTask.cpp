#include <base/pathToString.h>
#include <algorithm>
#include <limits>
#include <thread>
#include <Storages/MaterializedView/RefreshTask.h>

#include <Core/BackgroundSchedulePool.h>
#include <Core/ServerSettings.h>
#include <Core/ServerUUID.h>
#include <Core/Settings.h>
#include <Databases/DatabaseReplicated.h>
#include <Databases/DatabasesCommon.h>
#include <Disks/IDisk.h>
#include <IO/Operators.h>
#include <IO/ReadBufferFromString.h>
#include <Interpreters/Cache/QueryResultCache.h>
#include <Interpreters/Context.h>
#include <Interpreters/QueryConsumedObjectSets.h>
#include <Storages/ObjectStorage/StorageObjectStorage.h>

#include <Core/Streaming/CursorTree.h>
#include <Core/Streaming/QuerySnapshots/Local/LocalQuerySnapshotCoordinator.h>
#include <Core/Streaming/QuerySnapshots/Local/LocalQuerySnapshotParticipant.h>
#include <Core/Streaming/QuerySnapshots/Local/LocalQuerySnapshotStore.h>
#include <IO/WriteBufferFromString.h>
#include <IO/ReadHelpers.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/InterpreterInsertQuery.h>
#include <Interpreters/InterpreterSetQuery.h>
#include <Interpreters/SystemCommands/SystemCommandsReplication.h>
#include <Interpreters/OpenTelemetrySpanLog.h>
#include <Interpreters/ProcessList.h>
#include <Interpreters/executeQuery.h>
#include <Parsers/ASTCreateQuery.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/queryNormalization.h>
#include <Processors/Executors/CompletedPipelineExecutor.h>
#include <QueryPipeline/ReadProgressCallback.h>
#include <Storages/StorageInMemoryMetadata.h>
#include <Storages/MergeTree/StreamFromMergeTreeSnapshot.h>
#include <Storages/StorageMaterializedView.h>
#include <Storages/StorageProxy.h>
#include <base/EnumReflection.h>
#include <base/scope_guard.h>
#include <Common/CurrentMetrics.h>
#include <Common/Hex.h>
#include <Common/SipHash.h>
#include <Common/QueryScope.h>
#include <Common/FailPoint.h>
#include <Common/Macros.h>
#include <Common/ZooKeeper/ZooKeeper.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/thread_local_rng.h>


namespace CurrentMetrics
{
    extern const Metric RefreshingViews;
}

namespace ProfileEvents
{
    extern const Event RefreshableViewRefreshSuccess;
    extern const Event RefreshableViewRefreshFailed;
    extern const Event RefreshableViewStatePersistFailed;
    extern const Event RefreshableViewSyncReplicaSuccess;
    extern const Event RefreshableViewSyncReplicaRetry;
    extern const Event RefreshableViewLockTableRetry;
    extern const Event ZooKeeperWatchTriggeredMaterializedViewRefresh;
}

namespace DB
{
namespace Setting
{
    extern const SettingsBool fsync_metadata;
    extern const SettingsUInt64 log_queries_cut_to_length;
    extern const SettingsBool stop_refreshable_materialized_views_on_startup;
    extern const SettingsSeconds lock_acquire_timeout;
}

namespace ServerSetting
{
    extern const ServerSettingsString default_replica_name;
    extern const ServerSettingsString default_replica_path;
    extern const ServerSettingsBool disable_insertion_and_mutation;
}

namespace RefreshSetting
{
    extern const RefreshSettingsBool all_replicas;
    extern const RefreshSettingsBool allow_refresh;
    extern const RefreshSettingsUInt64 refresh_coordination_jitter_ms;
    extern const RefreshSettingsInt64 refresh_retries;
    extern const RefreshSettingsUInt64 refresh_retry_initial_backoff_ms;
    extern const RefreshSettingsUInt64 refresh_retry_max_backoff_ms;
}

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int INCORRECT_DATA;
    extern const int LOGICAL_ERROR;
    extern const int QUERY_WAS_CANCELLED;
    extern const int REFRESH_FAILED;
    extern const int TABLE_IS_DROPPED;
    extern const int NOT_IMPLEMENTED;
    extern const int INCORRECT_QUERY;
    extern const int ABORTED;
    extern const int TABLE_UUID_MISMATCH;
    extern const int KEEPER_EXCEPTION;
}

namespace FailPoints
{
    /// Simulates the Keeper feature-flag propagation race on attach: makes the constructor's
    /// up-front MULTI_READ / CREATE_IF_NOT_EXISTS check behave as if the flags were present, even
    /// when the Keeper actually lacks them. Used to test that doScheduling re-detects the missing
    /// flags and stops the view gracefully instead of crashing the scheduling thread.
    extern const char refresh_mv_skip_attach_feature_flag_check[];
    /// Forces the doScheduling re-check to see the Keeper feature flags as missing, even on a Keeper
    /// that has them. Used to test that a scheduling pass which discovers missing flags while a
    /// refresh is already in flight cancels the local refresh before giving up coordination,
    /// instead of leaving Keeper thinking the refresh is still running.
    extern const char refresh_mv_force_scheduling_feature_flags_missing[];
    /// Pauses the refresh thread after the executor is published to execution.executor and
    /// executor_mutex is released, but before it starts, so a test can cancel a refresh that has a
    /// live executor to interrupt. This is the refresh (BackgroundSchedulePool) thread, not a
    /// pipeline worker: no IProcessor::work() frame exists yet, so nothing waits inside work().
    extern const char refresh_mv_pause_after_executor_published[];
    /// Pauses the refresh thread after the insert pipeline finished but before the target-table
    /// exchange, so a test can deterministically hit the post-insert window where the executor is
    /// already gone and only the interrupt_execution flag can stop the exchange.
    /// Throws after an incremental refresh appends its snapshot but before the cursor is persisted, to exercise at-least-once replay.
    extern const char refresh_mv_incremental_fail_after_append[];
    extern const char refresh_mv_pause_before_exchange[];
    /// Pauses the refresh thread AFTER the pre-exchange interrupt re-check has already passed (the
    /// executor_mutex was read and released) but BEFORE the exchange, so a test can deterministically
    /// hit the window where a scheduling pass that gives up coordination must not still cause the
    /// exchange to be lost / the view to be disabled mid-flight.
    extern const char refresh_mv_pause_after_interrupt_check[];
    /// Forces the feature-flags-missing give-up path to use a stale coordination version, so the
    /// reconciling set() is rejected with ZBADVERSION. Simulates another replica advancing the
    /// coordination znode after this replica lost its Keeper session mid-refresh. Used to test that
    /// the lost-ownership conflict is treated as terminal (the view converges to Disabled) instead
    /// of retrying with the same stale version and looping in Scheduling forever.
    extern const char refresh_mv_force_coordination_version_conflict[];
    /// Deletes the ephemeral '/running' znode just before the feature-flags-missing give-up path
    /// reconciles, so the reconciling multi's `remove` gets a real `ZNONODE` back from Keeper. This is
    /// the other shape of the same lost-ownership race (a Keeper session loss drops '/running'
    /// without necessarily advancing the root znode version), used to test that it is terminal too.
    extern const char refresh_mv_force_coordination_running_znode_lost[];
    /// Makes the execution task return immediately without starting the refresh, so a test can hold
    /// the "scheduled but never started" state (execution.state == Requested) that shutdown has to
    /// normalize before giving up coordination.
    extern const char refresh_mv_skip_execution[];
    /// Fails every read of the coordination znodes, to check that `wait` reports it instead of hanging.
    extern const char refresh_mv_fail_znodes_read[];
    /// Pauses the scheduling thread after Keeper recorded that this replica runs a refresh and before
    /// `mutex` is locked again, so a test can stop or cancel the view while the refresh is being started.
    extern const char refresh_mv_pause_after_running_written[];
}

namespace
{

/// Draw a random number for RANDOMIZE FOR. The range matches what addRandomSpread expects.
Int64 drawRandomness()
{
    return std::uniform_int_distribution<Int64>(Int64(-1e9), Int64(1e9))(thread_local_rng);
}

/// Draw the delay before trying to start a coordinated refresh, see `refresh_coordination_jitter_ms`.
/// Capped at a day so that steady_clock arithmetic can't overflow.
std::chrono::milliseconds drawCoordinationJitter(UInt64 max_ms)
{
    max_ms = std::min<UInt64>(max_ms, 24 * 3600 * 1000);
    return std::chrono::milliseconds(std::uniform_int_distribution<UInt64>(0, max_ms)(thread_local_rng));
}

/// Whether the Keeper this view is coordinated through is missing a feature flag that coordination
/// requires (MULTI_READ, CREATE_IF_NOT_EXISTS). readZnodesIfNeeded uses multi-read on the
/// scheduling thread, where a throw aborts the whole server, so this must be detected up front and
/// turned into a graceful permanent stop instead.
bool coordinationFeatureFlagsMissing(const zkutil::ZooKeeper & zookeeper)
{
    return !zookeeper.isFeatureEnabled(KeeperFeatureFlag::MULTI_READ) ||
        !zookeeper.isFeatureEnabled(KeeperFeatureFlag::CREATE_IF_NOT_EXISTS);
}

/// Build the dependency StorageIDs, resolving unqualified names against the view's database.
/// An empty database would later throw from StorageID::getFullTableName() during scheduling.
std::vector<StorageID> parseRefreshDependencies(const ASTRefreshStrategy & strategy, const String & default_database)
{
    std::vector<StorageID> deps;
    if (!strategy.dependencies)
        return deps;
    for (auto && dependency : strategy.dependencies->children)
    {
        StorageID id = dependency->as<const ASTTableIdentifier &>();
        if (id.database_name.empty() && !default_database.empty())
            id.database_name = default_database;
        deps.push_back(std::move(id));
    }
    return deps;
}

/// Hash of the parts of the view definition that decide what a refresh reads and produces: the
/// `SELECT` query, the mode and `IF CHANGED` of the refresh strategy (not its schedule, dependencies
/// or refresh settings, see `ASTRefreshStrategy::updateHashOfRowAffectingPart`), the effective SQL
/// security, and the settings of the refresh context that can
/// affect the rows the refresh `SELECT` produces. Used to tell whether a persisted
/// `REFRESH ... IF CHANGED` source hash was produced by the definition and settings the view has
/// now, or by an older one that an `ALTER` or a settings-profile update has since replaced.
UInt128 computeViewDefinitionHash(const StorageInMemoryMetadata & metadata, const ContextPtr & refresh_context)
{
    /// `StorageMaterializedView::prepareRefresh` applies the stored query's own `SETTINGS` on top of the
    /// refresh context, so hash the settings the refresh actually runs with: a definer-profile change of a
    /// setting that the query overrides anyway (e.g. `max_rows_to_read`) does not change what the refresh
    /// produces and must not discard the watermark of an `APPEND` view.
    ContextPtr effective_context = refresh_context;
    if (metadata.select.select_query)
    {
        auto query_context = Context::createCopy(refresh_context);
        InterpreterSetQuery::applySettingsFromQuery(metadata.select.select_query->clone(), query_context);
        effective_context = query_context;
    }

    /// The `additional_table_filters` entries keyed by a table the refresh never reads are left out.
    std::optional<NameSet> additional_table_filters_matchable_names;
    if (metadata.select.select_query)
        additional_table_filters_matchable_names = collectNamesMatchableByAdditionalTableFilters(metadata.select.select_query, effective_context);

    SipHash hash;
    /// The operational entries of the query's own `SETTINGS` are left out, like those of the refresh
    /// context below, so that an `ALTER TABLE ... MODIFY QUERY` that only adds, say,
    /// `SETTINGS use_query_cache = 1` does not discard the watermark of an `APPEND` view.
    if (metadata.select.select_query)
        updateHashWithQueryIgnoringOperationalSettings(
            hash,
            *metadata.select.select_query,
            additional_table_filters_matchable_names ? &*additional_table_filters_matchable_names : nullptr);
    if (metadata.refresh)
        metadata.refresh->as<const ASTRefreshStrategy &>().updateHashOfRowAffectingPart(hash);
    /// Canonicalized, so that a security change the refresh never acts on - spelling out the
    /// default `INVOKER`, or a `MODIFY DEFINER` under `INVOKER` / `NONE`, which
    /// `getSQLSecurityOverriddenContext` does not read - does not invalidate the watermark and make
    /// an `APPEND` view append a duplicate copy of unchanged rows.
    updateHashWithEffectiveSQLSecurity(hash, metadata);
    /// Only the settings that can affect the produced rows: per-attempt diagnostics such as
    /// `log_comment` and a definer profile's operational settings must not move the hash, or a
    /// watermark written by one attempt would be ignored by the next one. Likewise an
    /// `additional_table_filters` entry for a table the refresh does not read.
    updateHashWithRowAffectingSettings(
        hash,
        effective_context->getSettingsRef(),
        additional_table_filters_matchable_names ? &*additional_table_filters_matchable_names : nullptr);
    return hash.get128();
}

}

RefreshTask::RefreshTask(
    StorageMaterializedView * view_, ContextPtr context, const DB::ASTRefreshStrategy & strategy, SettingsChanges settings_overrides_, std::vector<StorageID> initial_dependencies_, bool attach, bool coordinated, bool empty, bool start_paused_, bool is_restore_from_backup)
    : view(view_)
    , refresh_schedule(strategy)
    , settings_overrides(std::move(settings_overrides_))
    , initial_dependencies(std::move(initial_dependencies_))
    , refresh_mode(strategy.mode)
    , start_paused(start_paused_)
{
    createLogger(view->getStorageID());

    refresh_if_changed = strategy.if_changed;

    auto component_guard = Coordination::setCurrentComponent("RefreshTask::RefreshTask");
    if (strategy.settings != nullptr)
        definition_settings = strategy.settings->changes;
    refresh_settings.applyChanges(definition_settings);
    refresh_settings.applyChanges(settings_overrides);

    /// The first znode write has to carry a random offset for replicas running older versions.
    coordination.root_znode.randomness_obsolete = drawRandomness();

    /// randomness_drawn_for_timeslot and last_completed_timeslot are both zero until the first
    /// successful refresh, so the redraw keyed on that timeslot doesn't happen before then.
    scheduling.randomness = drawRandomness();

    if (empty)
    {
        /// To skip initial refresh, set the initial scheduling-related state as if this view was just refreshed.

        coordination.root_znode.last_completed_timeslot = std::chrono::floor<std::chrono::seconds>(currentTime());

        if (coordinated || !attach)
        {
            /// We want `CREATE ... REFRESH DEPENDS ON ... EMPTY` to do first refresh after
            /// dependencies' *next* refresh after this view is created.
            AllDependenciesInfo dependencies;
            collectDependencyStatesUnlocked(dependencies, initial_dependencies);
            coordination.root_znode.last_success_dependencies = dependencies;
        }
    }
    if (coordinated)
    {
        coordination.coordinated = true;

        const auto & server_settings = context->getServerSettings();
        const auto macros = context->getMacros();
        Macros::MacroExpansionInfo info;
        info.table_id = view->getStorageID();
        coordination.path = macros->expand(server_settings[ServerSetting::default_replica_path], info);
        coordination.replica_name = context->getMacros()->expand(server_settings[ServerSetting::default_replica_name], info);

        try
        {
            auto zookeeper = context->getZooKeeper();

            /// Coordination needs these Keeper feature flags on every path: readZnodesIfNeeded uses
            /// multi-read on the scheduling thread, where a throw aborts the whole server.
            /// (It would be possible to avoid using these features, if needed.)
            bool feature_flags_missing = coordinationFeatureFlagsMissing(*zookeeper);
            /// The flags are read once per Keeper connection, when the connection is established. Right
            /// after a (re)start the freshly-attached view may read them before the connection settles
            /// on the current Keeper, so this up-front check is not authoritative: doScheduling
            /// re-checks before touching Keeper and stops the view gracefully if they turn out missing.
            fiu_do_on(FailPoints::refresh_mv_skip_attach_feature_flag_check, { feature_flags_missing = false; });
            if (feature_flags_missing)
            {
                /// Fresh CREATE rejects. ATTACH/restore must not throw (it would fail server startup),
                /// so enter a permanent non-resumable "coordination unavailable" state instead.
                if (!attach && !is_restore_from_backup)
                    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Keeper server doesn't have all feature flags required by refreshable MV: MULTI_READ, CREATE_IF_NOT_EXISTS");

                markCoordinationUnavailable();
                return;
            }

            createCoordinationZnodesIfNeeded(*zookeeper, coordination.root_znode.toString(), is_restore_from_backup);
        }
        catch (const Coordination::Exception & e)
        {
            /// Server startup must not depend on Keeper being reachable; `doScheduling` retries.
            if (!attach || is_restore_from_backup || !Coordination::isHardwareError(e.code))
                throw;
            LOG_WARNING(getLogger(), "Keeper is unavailable, will set up refresh coordination when it is reachable: {}", e.message());
            coordination.znodes_setup_pending = true;
        }

        if (server_settings[ServerSetting::disable_insertion_and_mutation])
            coordination.read_only = true;
    }
    else
    {
        if (is_restore_from_backup)
            scheduling.stop_requested = true;
    }
}

void RefreshTask::markCoordinationUnavailable()
{
    /// Enter a permanent, non-resumable "coordination unavailable" state. `coordinated` is left
    /// true so the view never degrades into an uncoordinated local refresh (that would corrupt the
    /// replicated target table); `unavailable` keeps it Disabled and makes start() /
    /// finalizeRestoreFromBackup() refuse to resume it.
    LOG_ERROR(getLogger(), "Keeper server doesn't have all feature flags required by refreshable MV: MULTI_READ, CREATE_IF_NOT_EXISTS. The view is stopped.");
    coordination.unavailable = true;
    scheduling.stop_requested = true;
    scheduling.unexpected_error = "Keeper server doesn't have all feature flags required by refreshable materialized view: MULTI_READ, CREATE_IF_NOT_EXISTS. The view is stopped.";
}

void RefreshTask::createCoordinationZnodesIfNeeded(zkutil::ZooKeeper & zookeeper, const String & root_znode_data, bool is_restore_from_backup) const
{
    String replica_path = coordination.path + "/replicas/" + coordination.replica_name;
    if (zookeeper.exists(replica_path))
        return;

    /// Create znodes even if it's ATTACH query. This seems weird, possibly incorrect, but
    /// currently both DatabaseReplicated and DatabaseShared seem to require this behavior.
    zookeeper.createAncestors(coordination.path);
    Coordination::Requests ops;
    ops.emplace_back(zkutil::makeCreateRequest(coordination.path, root_znode_data, zkutil::CreateMode::Persistent, /*ignore_if_exists*/ true));
    ops.emplace_back(zkutil::makeCreateRequest(coordination.path + "/replicas", "", zkutil::CreateMode::Persistent, true));
    ops.emplace_back(zkutil::makeCreateRequest(replica_path, "", zkutil::CreateMode::Persistent));

    /// When restoring multiple tables from backup (e.g. a RESTORE DATABASE), the restored
    /// refreshable materialized views shouldn't start refreshing on any replica until all
    /// tables and their data is restored on all replicas. Otherwise things break:
    ///  * Refresh may EXCHANGE+DROP a table before its data is restored. The restore will
    ///    then fail when trying to write to a dropped table.
    ///  * Refresh may see empty source table before they're restored, producing empty
    ///    refresh result.
    ///
    /// Note that with replicated catalog a replicated database may be restored
    /// by a RESTORE running on just one replica, so one replica needs to be able to unpause
    /// refreshes on all replicas. This is the only reason why "paused" znode is a thing,
    /// otherwise we could just use stop_requested.
    if (is_restore_from_backup)
        ops.emplace_back(zkutil::makeCreateRequest(coordination.path + "/paused", "restored from backup", zkutil::CreateMode::Persistent, /*ignore_if_exists*/ true));

    zookeeper.multi(ops);
}

void RefreshTask::createLogger(const StorageID & storage_id)
{
    std::lock_guard lock(logger_mutex);
    current_logger = ::getLogger(fmt::format("RefreshTask({})", storage_id.getFullTableName()));
}

LoggerPtr RefreshTask::getLogger()
{
    std::lock_guard lock(logger_mutex);
    return current_logger;
}

OwnedRefreshTask RefreshTask::create(
    StorageMaterializedView * view,
    ContextMutablePtr context,
    const DB::ASTRefreshStrategy & strategy,
    SettingsChanges settings_overrides,
    bool attach,
    bool coordinated,
    bool empty,
    bool start_paused,
    bool is_restore_from_backup)
{
    std::vector<StorageID> deps = parseRefreshDependencies(strategy, view->getStorageID().database_name);

    auto task = std::make_shared<RefreshTask>(view, context, strategy, std::move(settings_overrides), std::move(deps), attach, coordinated, empty, start_paused, is_restore_from_backup);

    task->scheduling_task = context->getSchedulePool()->createTask(view->getStorageID(), "RefreshSched",
        [self = task.get()] { self->doScheduling(/*is_shutdown=*/ false); });
    task->execution_task = context->getSchedulePool()->createTask(view->getStorageID(), "RefreshExec",
        [self = task.get()] { self->executeRefresh(); });

    task->watch_callback = std::make_shared<Coordination::WatchCallback>([w = task->coordination.watches, task_waker = task->scheduling_task->getWatchCallback()](const Coordination::WatchResponse & response)
    {
        w->should_reread_znodes.store(true);
        (*task_waker)(response);
    });

    return OwnedRefreshTask(task);
}

bool RefreshTask::canCreateOrDropOtherTables() const
{
    return !isAppend();
}

void RefreshTask::applyLoadedLocalState(LoadedLocalState loaded, const std::unique_lock<std::mutex> &)
{
    if (loaded.znode)
    {
        coordination.root_znode = std::move(*loaded.znode);
        coordination.root_znode.version = -1;
    }
    else if (loaded.unusable)
    {
        scheduling.stop_requested = true;
        scheduling.unexpected_error = fmt::format(
            "Could not read the persisted refresh state '{}'. Refreshing now could stampede, so the "
            "view is stopped; SYSTEM START VIEW resumes it.", local_state.path);
    }
    else if (!local_state.path.empty())
    {
        /// Nothing is persisted yet. `doScheduling` writes the initial state before any refresh.
        scheduling.local_state_save_pending = true;
    }
}

void RefreshTask::startup(std::optional<bool> target_keeps_data_only_in_memory)
{
    /// The schedule of an uncoordinated view is kept on the database disk, whose metadata may be in Keeper.
    auto component_guard = Coordination::setCurrentComponent("RefreshTask::startup");

    ContextMutablePtr context;
    StorageID view_id = StorageID::createEmpty();
    {
        std::unique_lock guard(mutex);

        /// shutdown() is allowed to run before or during startup() (see its declaration) and nulls `view`.
        if (!view)
            return;

        context = view->getContext();
        view_id = view->getStorageID();

        if (start_paused || context->getSettingsRef()[Setting::stop_refreshable_materialized_views_on_startup])
            scheduling.stop_requested = true;

        if (!coordination.coordinated && !target_keeps_data_only_in_memory.has_value())
        {
            /// Neither load the state nor refresh without it: `doScheduling` retries the decision.
            scheduling.target_durability_pending = true;
            LOG_INFO(getLogger(), "Whether the target table keeps its data across a restart is not known yet, "
                "because a cluster of a Distributed table is not known yet or a table is not loaded yet. "
                "Refreshes wait until it is.");
        }
        else
        {
            persist_local_state = !coordination.coordinated && !*target_keeps_data_only_in_memory;
            if (persist_local_state)
                local_state = resolveLocalStateLocation(view_id, context);

            applyLoadedLocalState(local_state.path.empty() ? LoadedLocalState{} : loadLocalCoordinationState(local_state), guard);
            if (scheduling.local_state_save_pending)
                scheduling.local_state_save_pending = !saveLocalCoordinationState(context, local_state, coordination.root_znode.toString());
        }

        auto inner_table_id = isAppend() ? std::nullopt : std::make_optional(view->getTargetTableId());

        /// `set_handle` is not thread safe and shutdown() resets it under `mutex`.
        context->getRefreshSet().emplace(view_id, inner_table_id, initial_dependencies, shared_from_this());

        if (state != RefreshState::Running)
            state = RefreshState::Scheduling;
        scheduling_task->schedule();
    }

    /// Outside `mutex`: notifying a dependent view locks that view's own task mutex.
    context->getRefreshSet().notifyDependents(view_id);
}

void RefreshTask::finalizeRestoreFromBackup()
{
    /// Both `start` and `startReplicated` refuse to resume a view whose coordination is permanently
    /// unavailable, each checking under `mutex`. Checking it here too would only be a racy
    /// duplicate: `unavailable` is also written by the scheduling thread
    /// (markCoordinationUnavailable), so it can be set right after an unlocked read here.
    if (coordination.coordinated)
        startReplicated();
    else
        start();
}

void RefreshTask::shutdown()
{
    {
        std::lock_guard guard(mutex);

        if (view == nullptr)
            return; // already shut down

        scheduling.stop_requested = true;
        interruptExecution();
    }

    /// If we're in DatabaseReplicated, interrupt replicated CREATE/EXCHANGE/DROP queries in refresh task.
    /// Without this we can deadlock waiting for execution_task because this shutdown happens from the same DDL thread for which CREATE/EXCHANGE/DROP wait.
    execution.cancel_ddl_queries.request_stop();

    /// Wait for the tasks to return and prevent them from being scheduled in future.
    scheduling_task->deactivate();
    execution_task->deactivate();

    /// Best-effort final update of information in zookeeper, to reflect that this replica is not
    /// running a refresh anymore.
    try
    {
        doScheduling(/*is_shutdown=*/ true);
    }
    catch (...)
    {
        /// Avoid throwing from shutdown().
        /// If we failed to write to zookeeper, other replicas won't start refresh until our
        /// zookeeper session expires (+ grace period). This is not a problem if this
        /// shutdown() is caused by server shutdown or by table DROP, but may be bad if it's a DETACH
        /// (and we'll hold on to the session indefinitely).
        tryLogCurrentException(getLogger(), "Keeper error during RMV shutdown");
    }

    /// Remove from RefreshSet on DROP, without waiting for the IStorage to be destroyed.
    /// This matters because a table may get dropped and immediately created again with the same name,
    /// while the old table's IStorage still exists (pinned by ongoing queries).
    /// (Also, RefreshSet holds a shared_ptr to us.)
    ContextPtr context;
    StorageID storage_id = StorageID::createEmpty();
    {
        std::lock_guard guard(mutex);
        storage_id = set_handle.getID();
        set_handle.reset();
        if (view)
            context = view->getContext();
        view = nullptr;
    }

    /// Wake up any threads blocked in wait(), so they can see !view and throw TABLE_IS_DROPPED.
    /// Without this, wait() would block forever after deactivate() prevents the background task
    /// from running (and therefore from ever notifying wait_cv).
    wait_cv.notify_all();

    if (context)
        /// If another view DEPENDS ON this one, let it know that its dependency is missing now.
        context->getRefreshSet().notifyDependents(storage_id);
}

void RefreshTask::drop(ContextPtr context, bool is_shared_db)
{
    if (!coordination.coordinated)
        return;

    auto component_guard = Coordination::setCurrentComponent("RefreshTask::drop");
    auto zookeeper = context->getZooKeeper();

    zookeeper->tryRemove(coordination.path + "/replicas/" + coordination.replica_name);

    /// If no replicas left, remove the coordination znode.
    /// In Shared DB, let SharedDatabaseCatalog handle it.
    if (is_shared_db)
        return;

    /// If no replicas left, remove the coordination znode.
    Coordination::Requests ops;
    ops.emplace_back(zkutil::makeRemoveRequest(coordination.path + "/replicas", -1));
    String paused_path = coordination.path + "/paused";
    if (zookeeper->exists(paused_path))
        ops.emplace_back(zkutil::makeRemoveRequest(paused_path, -1));
    String running_path = coordination.path + "/running";
    if (zookeeper->exists(running_path))
    {
        /// shutdown() was supposed to delete it.
        LOG_ERROR(getLogger(), "Unexpected 'running' znode when dropping refreshable materialized view.");
        ops.emplace_back(zkutil::makeRemoveRequest(running_path, -1));
    }
    Strings children;
    zookeeper->tryGetChildren(coordination.path, children);
    for (const String & child : children)
        if (child.starts_with(request_znode_prefix))
            ops.emplace_back(zkutil::makeRemoveRequest(coordination.path + "/" + child, -1));
    ops.emplace_back(zkutil::makeRemoveRequest(coordination.path, -1));
    Coordination::Responses responses;
    auto code = zookeeper->tryMulti(ops, responses);
    if (responses[0]->error != Coordination::Error::ZNOTEMPTY && responses[0]->error != Coordination::Error::ZNONODE)
        zkutil::KeeperMultiException::check(code, ops, responses);
}

void RefreshTask::rename(const StorageID & new_id, StorageID new_inner_table_id)
{
    ContextPtr context;
    StorageID old_id = StorageID::createEmpty();
    bool persist = false;
    {
        std::lock_guard guard(mutex);
        createLogger(new_id);
        if (set_handle)
        {
            old_id = set_handle.getID();
            set_handle.rename(new_id, isAppend() ? std::nullopt : std::make_optional(new_inner_table_id));
        }
        if (view)
        {
            context = view->getContext();
            persist = persist_local_state;
        }
    }
    if (context)
    {
        if (persist)
        {
            /// An Ordinary database gives its tables no UUID, so a view migrated out of one becomes
            /// persistable only here. Resolved outside `mutex`: it reads the database catalog.
            auto location = resolveLocalStateLocation(new_id, context);
            std::lock_guard guard(mutex);
            local_state = std::move(location);
            /// A running refresh is persisted by its finish transition instead.
            scheduling.local_state_save_pending = !local_state.path.empty() && !coordination.root_znode.refresh_running;
            if (scheduling.local_state_save_pending)
                scheduling_task->schedule();
        }

        /// If another view DEPENDS ON the new name of this view, let it know that a view with such
        /// name now exists.
        context->getRefreshSet().notifyDependents(new_id);
        if (!old_id.empty())
            context->getRefreshSet().notifyDependents(old_id);
    }
}

void RefreshTask::checkAlterIsPossible(const DB::ASTRefreshStrategy & new_strategy)
{
    RefreshSettings s;
    if (new_strategy.settings)
        s.applyChanges(new_strategy.settings->changes);
    if (s[RefreshSetting::all_replicas] != refresh_settings[RefreshSetting::all_replicas])
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Altering setting 'all_replicas' is not supported.");
    if (new_strategy.mode != refresh_mode)
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Changing APPEND or INCREMENTAL is not supported.");
}

void RefreshTask::alterRefreshParams(const DB::ASTRefreshStrategy & new_strategy, bool invalidate_watermark)
{
    StorageID view_storage_id = StorageID::createEmpty();

    {
        std::lock_guard guard(mutex);

        refresh_schedule = RefreshSchedule(new_strategy);
        refresh_if_changed = new_strategy.if_changed;
        /// The remembered source hash refers to the previous refresh's query. After changing the refresh
        /// params (including toggling IF CHANGED, or changing the query via separate ALTER) it may no longer
        /// correspond to the target's current contents, so forget it and let the next refresh recompute.
        /// An `ALTER` that changes only when and how refreshes run (the schedule, the dependencies, the
        /// refresh settings) keeps it: it is still correct, and in `APPEND` mode a refresh that is not
        /// skipped appends a duplicate copy of unchanged rows.
        if (invalidate_watermark)
        {
            last_refresh_source_hash.reset();
            ++refresh_params_version;
        }
        std::vector<StorageID> deps = parseRefreshDependencies(
            new_strategy, view ? view->getStorageID().database_name : String{});

        /// Update dependency graph.
        if (set_handle)
            set_handle.changeDependencies(deps);

        scheduleRefresh(guard);

        definition_settings = new_strategy.settings != nullptr ? new_strategy.settings->changes : SettingsChanges{};
        refresh_settings = {};
        refresh_settings.applyChanges(definition_settings);
        refresh_settings.applyChanges(settings_overrides);
        /// Redraw a pending `refresh_coordination_jitter_ms` delay with the new settings.
        scheduling.jitter_drawn_for_version = -1;

        if (view)
            view_storage_id = view->getStorageID();
    }

    /// In case refresh period changed.
    if (view_storage_id)
    {
        const auto & refresh_set = Context::getGlobalContextInstance()->getRefreshSet();
        refresh_set.notifyDependents(view_storage_id);
    }
}

void RefreshTask::setSettingsOverrides(SettingsChanges overrides, bool apply)
{
    std::lock_guard guard(mutex);
    settings_overrides = std::move(overrides);
    if (!apply)
        return;

    refresh_settings = {};
    refresh_settings.applyChanges(definition_settings);
    refresh_settings.applyChanges(settings_overrides);
    /// Redraw a pending `refresh_coordination_jitter_ms` delay with the new settings.
    scheduling.jitter_drawn_for_version = -1;
    scheduleRefresh(guard);
}

RefreshTask::Info RefreshTask::getInfo() const
{
    std::lock_guard guard(mutex);
    return Info {.view_id = set_handle.getID(), .state = state, .next_refresh_time = next_refresh_time, .znode = coordination.root_znode, .replica_name = coordination.replica_name, .refresh_running = coordination.root_znode.refresh_running, .progress = execution.progress.getValues(),
        .unexpected_error = scheduling.unexpected_error || !scheduling.target_durability_pending
            ? scheduling.unexpected_error
            : std::make_optional<String>("Refreshes wait until every table that the view writes to can be loaded "
                "and the cluster of each Distributed one is known.")};
}

void RefreshTask::start()
{
    std::lock_guard guard(mutex);
    if (coordination.unavailable)
        /// Coordination is permanently unavailable for this coordinated view. Refuse to resume:
        /// running it now would be an uncoordinated local refresh that corrupts the replicated
        /// target table. The view stays Disabled until the table is re-created on a capable Keeper.
        return;
    if (!std::exchange(scheduling.stop_requested, false))
        return;
    scheduling.unexpected_error = std::nullopt;
    scheduleRefresh(guard);
}

void RefreshTask::stop()
{
    std::lock_guard guard(mutex);
    bool was_already_stopped = std::exchange(scheduling.stop_requested, true);
    /// Always interrupt the in-flight refresh. This matters in the PAUSE-then-STOP sequence:
    /// `SYSTEM PAUSE VIEW` leaves the running refresh alone but sets `stop_requested`, and a
    /// subsequent `SYSTEM STOP VIEW` must still cancel it. `interruptExecution` is idempotent
    /// (guarded by `execution.interrupt_execution`) so repeated calls are safe.
    interruptExecution();
    if (!was_already_stopped)
        scheduleRefresh(guard);
}

void RefreshTask::pause()
{
    std::lock_guard guard(mutex);
    /// Do NOT interrupt the currently running refresh. Only prevent future refreshes.
    /// If `stop_requested` was already set (e.g. by `SYSTEM STOP VIEW`), this is a no-op.
    if (std::exchange(scheduling.stop_requested, true))
        return;
    scheduleRefresh(guard);
}

void RefreshTask::startReplicated()
{
    auto component_guard = Coordination::setCurrentComponent("RefreshTask::startReplicated");
    if (!coordination.coordinated)
        throw Exception(ErrorCodes::INCORRECT_QUERY, "Refreshable materialized view is not coordinated.");

    const auto zookeeper = [this]() -> std::shared_ptr<zkutil::ZooKeeper>
    {
        std::lock_guard guard(mutex);
        if (!view)
            throw Exception(ErrorCodes::TABLE_IS_DROPPED, "The table was dropped or detached");
        if (coordination.unavailable)
            /// Coordination is permanently unavailable (Keeper lacks the required feature flags), so
            /// this view can never refresh again. Removing '/paused' would unpause it on every
            /// replica while this one stays Disabled. Refuse, like `start` does.
            return nullptr;
        return view->getContext()->getZooKeeper();
    }();
    if (!zookeeper)
        return;

    /// `coordination.unavailable` is only set once doScheduling has re-checked the flags, and that
    /// pass is scheduled asynchronously - so on the restore path it can still be false here while
    /// this connection already shows the flags missing. Removing `/paused` would unpause the view on
    /// every replica moments before this one is disabled permanently, so check the connection too.
    if (coordinationFeatureFlagsMissing(*zookeeper))
    {
        LOG_INFO(getLogger(), "Not unpausing the refreshable materialized view: this Keeper is missing feature flags required for coordination (MULTI_READ, CREATE_IF_NOT_EXISTS).");
        return;
    }

    String path = coordination.path + "/paused";
    auto code = zookeeper->tryRemove(path);
    if (code != Coordination::Error::ZOK && code != Coordination::Error::ZNONODE)
        throw Coordination::Exception::fromPath(code, path);
}

void RefreshTask::stopReplicated(const String & reason)
{
    if (!coordination.coordinated)
        throw Exception(ErrorCodes::INCORRECT_QUERY, "Refreshable materialized view is not coordinated.");

    auto component_guard = Coordination::setCurrentComponent("RefreshTask::stopReplicated");
    const auto zookeeper = [this]()
    {
        std::lock_guard guard(mutex);
        if (!view)
            throw Exception(ErrorCodes::TABLE_IS_DROPPED, "The table was dropped or detached");
        return view->getContext()->getZooKeeper();
    }();

    String path = coordination.path + "/paused";
    auto code = zookeeper->tryCreate(path, reason, zkutil::CreateMode::Persistent);
    if (code != Coordination::Error::ZOK && code != Coordination::Error::ZNODEEXISTS)
        throw Coordination::Exception::fromPath(code, path);
}

void RefreshTask::run()
{
    ContextPtr context;
    {
        std::lock_guard guard(mutex);
        if (coordination.coordinated && !coordination.unavailable && view)
            context = view->getContext();
    }
    if (context)
    {
        /// Recorded in Keeper before being accepted, so that `SYSTEM WAIT VIEW` on any replica sees it. Persistent: the refresh
        /// stays owed across a Keeper session loss or restart. One per replica, so repeats coalesce; any replica may run it.
        auto component_guard = Coordination::setCurrentComponent("RefreshTask::run");
        String path = coordination.path + "/" + requestZnodeName();
        auto code = context->getZooKeeper()->tryCreate(path, "1", zkutil::CreateMode::Persistent);
        if (code != Coordination::Error::ZOK && code != Coordination::Error::ZNODEEXISTS)
            throw Coordination::Exception::fromPath(code, path);
    }

    std::lock_guard guard(mutex);
    /// The scheduling pass mirrors the znode into `pending_requests` when it reads it.
    if (context)
        coordination.watches->should_reread_znodes.store(true);
    else if (!coordination.pending_requests.try_emplace(requestZnodeName()).second)
        return;
    scheduleRefresh(guard);
}

void RefreshTask::cancel()
{
    std::lock_guard guard(mutex);
    interruptExecution();
    scheduleRefresh(guard);
}

void RefreshTask::wait(const ContextPtr & context)
{
    std::unique_lock lock(mutex);

    /// Complicated wait logic to make sure SYSTEM WAIT VIEW behaves intuitively in various cases, e.g.:
    ///  * After SYSTEM REFRESH VIEW - wait for the requested refresh (pending_requests).
    ///     - If SYSTEM REFRESH VIEW happened when another refresh was in progress, wait for both
    ///       refreshes. (That's why there are two wait_cv.wait calls here.)
    ///  * After SYSTEM START VIEW - if it starts a refresh right away (e.g. the view was paused for
    ///    longer than refresh period), wait for that refresh.
    ///    (That's why we set state to Scheduling in start().)
    ///  * If a refresh finished (successfully or not) and another one started immediately, stop
    ///    waiting (except in the pending_requests case per above).
    ///    (That's why we check for last_success_end_time and attempt_number change.)
    /// Perhaps this could be simplified e.g. by adding a global refresh attempt counter; but note
    /// that we'd still need two wait_cv.wait calls.

    /// Also honours KILL QUERY and (throwing) time limits: some of the waits below are unbounded, e.g. for a request
    /// that no replica starts because refreshing is stopped everywhere.
    const auto process_list_element = context->getProcessListElement();
    const auto wait_until = [&](auto && ready)
    {
        while (!wait_cv.wait_for(lock, std::chrono::seconds(1), ready))
            if (process_list_element)
                process_list_element->checkTimeLimit();
    };

    /// A request made on another replica is in Keeper, and the copy here may predate it. Have the scheduling
    /// pass, the only reader of the znodes, read them once more, and fail rather than hang if Keeper is unreachable.
    if (coordination.coordinated && !coordination.unavailable)
    {
        const UInt64 seen_reads = coordination.znode_reads_started;
        const UInt64 seen_errors = coordination.scheduling_keeper_errors;
        ++coordination.syncs_requested;
        coordination.watches->should_reread_znodes.store(true);
        scheduling_task->schedule();
        wait_until([&]
            {
                return coordination.znode_reads_finished > seen_reads || coordination.scheduling_keeper_errors != seen_errors
                    || !view || coordination.unavailable;
            });
        if (coordination.znode_reads_finished <= seen_reads && view && !coordination.unavailable)
            throw Exception(ErrorCodes::KEEPER_EXCEPTION, "Failed to read the refresh coordination state from Keeper, see the server log");
    }

    /// If out-of-schedule refreshes were requested, on any replica, wait for the last of them to *start*
    /// (or for the view to be shut down, or stopped where that means the request won't start).
    wait_until([&]
        {
            if (!view || coordination.pending_requests.empty())
                return true;
            /// A coordinated view's request is run by any replica, so being unable to refresh here doesn't rule it out.
            return (state == RefreshState::Disabled || state == RefreshState::RefreshNotAllowed)
                && (!coordination.coordinated || coordination.unavailable || coordination.paused_znode_exists);
        });
    /// Wait for currently running refresh to complete.
    auto seen_success_end_time = coordination.root_znode.last_success_end_time;
    wait_until([&] {
        if (!view)
            /// Table was dropped, or server shutdown. Stop waiting.
            return true;
        if (coordination.root_znode.last_success_end_time > seen_success_end_time)
            /// Refresh completed. Another one may have started already, or be about to start after
            /// its `refresh_coordination_jitter_ms` delay; don't wait for it.
            return true;
        if (state == RefreshState::Scheduling)
            /// We're not sure whether refresh is running. Keep waiting.
            return false;
        if (state == RefreshState::Running || state == RefreshState::RunningOnAnotherReplica)
            /// Wait for refresh to complete.
            return false;
        /// No refresh running.
        return true;
    });

    if (!view)
        throw Exception(ErrorCodes::TABLE_IS_DROPPED, "The table was dropped or detached");
    if (state == RefreshState::Disabled)
        return;
    if (!coordination.root_znode.refresh_running && !coordination.root_znode.last_attempt_succeeded && coordination.root_znode.last_attempt_time.time_since_epoch().count() != 0)
        throw Exception(ErrorCodes::REFRESH_FAILED,
            "Refresh failed{}: {}", coordination.coordinated ? " (on replica " + coordination.root_znode.last_attempt_replica + ")" : "",
            coordination.root_znode.last_attempt_error.empty() ? "Replica went away" : coordination.root_znode.last_attempt_error);
    if (coordination.root_znode.refresh_running && !coordination.root_znode.previous_attempt_error.empty())
        throw Exception(ErrorCodes::REFRESH_FAILED,
            "Refresh failed: {}", coordination.root_znode.previous_attempt_error);

    lock.unlock();

    if (coordination.coordinated && !isAppend())
        waitForLatestTargetTable(context);
}

void RefreshTask::waitForLatestTargetTable(const ContextPtr & context)
{
    chassert(coordination.coordinated);
    chassert(!isAppend());

    UInt64 backoff_ms = 100;
    const UInt64 max_backoff_ms = 1000;
    const int max_attempts = 10;
    auto start_time = std::chrono::steady_clock::now();

    UUID expected_table_uuid {};
    std::optional<UUID> found_table_uuid;

    for (int attempt = 0; attempt < max_attempts; ++attempt)
    {
        if (attempt > 0)
        {
            std::this_thread::sleep_for(std::chrono::milliseconds(backoff_ms));
            backoff_ms = std::min(backoff_ms * 2, max_backoff_ms);
        }

        std::unique_lock lock(mutex);

        if (coordination.root_znode.last_success_time.time_since_epoch().count() == 0)
            return; // no refreshes happened yet, nothing to sync
        if (!view)
            throw Exception(ErrorCodes::TABLE_IS_DROPPED, "The table was dropped or detached");

        expected_table_uuid = coordination.root_znode.last_success_table_uuid;
        StorageID storage_id = view->getTargetTableId();

        lock.unlock();

        /// (Can't use `view` here because shutdown() may unset it in parallel with us.)
        StoragePtr storage = DatabaseCatalog::instance().tryGetTable(storage_id, context);
        if (!storage)
            continue;
        found_table_uuid = storage->getStorageID().uuid;
        if (found_table_uuid == expected_table_uuid)
            return;
    }

    throw Exception(ErrorCodes::TABLE_UUID_MISMATCH,
        "Table with UUID {} produced by latest refresh hasn't appeared on this replica for {:.3}s. {}",
        expected_table_uuid, std::chrono::duration_cast<std::chrono::duration<double>>(std::chrono::steady_clock::now() - start_time).count(),
        found_table_uuid.has_value() ? fmt::format("Saw table with UUID {} instead.", *found_table_uuid) : String("There's no table at all, on this replica."));
}

bool RefreshTask::tryJoinBackgroundTask(std::chrono::steady_clock::time_point deadline)
{
    std::unique_lock lock(mutex);

    execution.cancel_ddl_queries.request_stop();

    auto duration = deadline - std::chrono::steady_clock::now();
    /// (Manually clamping to 0 because the standard library used to have (and possibly still has?)
    ///  a bug that wait_until would wait forever if the timestamp is in the past.)
    duration = std::max(duration, std::chrono::steady_clock::duration(0));
    return wait_cv.wait_for(lock, duration, [&]
        {
            return state != RefreshState::Running && state != RefreshState::Scheduling;
        });
}

RefreshTask::DependencyRefreshInfo RefreshTask::getInfoForDependentViewsLocked(const std::unique_lock<std::mutex> &) const
{
    DependencyRefreshInfo info;
    info.last_success_end_time = coordination.root_znode.last_success_end_time;
    if (refresh_schedule.kind == RefreshScheduleKind::EVERY)
        info.next_refresh_timeslot = refresh_schedule.advance(coordination.root_znode.last_completed_timeslot);
    return info;
}

RefreshTask::DependencyRefreshInfo RefreshTask::getInfoForDependentViews() const
{
    std::unique_lock lock(mutex);
    return getInfoForDependentViewsLocked(lock);
}

void RefreshTask::notify()
{
    std::lock_guard guard(mutex);
    scheduleRefresh(guard);
}

void RefreshTask::setFakeTime(std::optional<Int64> t)
{
    std::unique_lock lock(mutex);
    Int64 val = t.value_or(INT64_MIN);
    LOG_INFO(getLogger(), "Set fake time: {}", val);
    scheduling.fake_clock.store(val, std::memory_order_relaxed);
    /// Reschedule task with shorter delay if currently scheduled.
    scheduling_task->scheduleAfter(100, /*overwrite*/ true, /*only_if_scheduled*/ true);
}

void RefreshTask::doScheduling(bool is_shutdown)
{
    auto component_guard = Coordination::setCurrentComponent("RefreshTask::doScheduling");
    std::unique_lock lock(mutex);

    /// shutdown() runs doScheduling(is_shutdown=true) without holding the mutex, so a parallel
    /// shutdown() can null `view` before we enter. Bail before dereferencing it below.
    if (!view)
        return;

    /// The way this function generally works is:
    ///  * Look at state in zookeeper and in memory and at current time.
    ///  * If some change is needed (e.g. write to zookeeper or start a refresh), make that change,
    ///    do scheduling_task->schedule() (to inspect the new state after the change), and return.
    ///    (We avoid making multiple changes in one iteration because that just adds more
    ///     opportunities for bugs. This function should be able to pick up from ~any state anyway.)
    ///  * If no change is needed, we setState, optionally scheduling_task->scheduleAfter, and return.
    ///  * On error, we scheduling_task->schedule/scheduleAfter and return.

    try
    {
        setState(RefreshState::Scheduling, lock);

        if (coordination.unavailable)
        {
            /// Coordination is permanently unavailable (Keeper lacks required feature flags, detected
            /// on attach/restore). Never touch Keeper here: readZnodesIfNeeded would throw on the
            /// scheduling thread and the catch-all below would abort the server. Stay Disabled.
            setState(RefreshState::Disabled, lock);
            return;
        }

        if (scheduling.target_durability_pending && !is_shutdown)
        {
            /// The decision stays pending: `start` and `setRefreshesStopped(false)` schedule this task again.
            if (scheduling.stop_requested || view->getContext()->getRefreshSet().refreshesStopped())
            {
                setState(RefreshState::Disabled, lock);
                return;
            }

            /// The cluster of a `Distributed` table in the target was not known when the view started up,
            /// which is the case for a cluster from cluster discovery. A refresh cannot insert into such a
            /// table either, so wait for the cluster instead of refreshing without the persisted state.
            /// The same holds for a table in the target that is not loaded yet.
            /// `shutdown` waits for this task before the view is destroyed, so `view_ptr` stays valid
            /// while `mutex` is released.
            const StorageMaterializedView * view_ptr = view;
            auto context = view->getContext();
            const StorageID view_id = view->getStorageID();
            lock.unlock();
            /// These read the database catalog and the disk, so `mutex` is released.
            const std::optional<bool> keeps_data_only_in_memory = view_ptr->refreshTargetKeepsDataOnlyInMemory(DeferredTable::Load);
            LocalStateLocation location;
            LoadedLocalState loaded;
            if (keeps_data_only_in_memory.has_value() && !*keeps_data_only_in_memory)
            {
                location = resolveLocalStateLocation(view_id, context);
                if (!location.path.empty())
                    loaded = loadLocalCoordinationState(location);
            }
            lock.lock();
            if (!view)
                return;
            /// A rename can give the view another UUID, and with it another state file.
            if (!keeps_data_only_in_memory.has_value() || view->getStorageID().uuid != view_id.uuid)
            {
                scheduling_task->scheduleAfter(1000);
                return;
            }
            scheduling.target_durability_pending = false;
            persist_local_state = !*keeps_data_only_in_memory;
            local_state = std::move(location);
            applyLoadedLocalState(std::move(loaded), lock);
            wait_cv.notify_all();
            notifyDependentsIfNeeded(lock);
            if (!view)
                return;
        }

        if (scheduling.local_state_save_pending)
        {
            const String data = coordination.root_znode.toString();
            const LocalStateLocation location = local_state;
            /// shutdown() nulls `view` under `mutex`, so take the context first and re-check after.
            auto context = view->getContext();
            lock.unlock();
            const bool saved = saveLocalCoordinationState(context, location, data);
            lock.lock();
            if (!view)
                return;
            if (!saved)
            {
                retryLocalStateSave(context, lock);
                return;
            }
            scheduling.local_state_save_pending = false;
        }

        std::shared_ptr<zkutil::ZooKeeper> zookeeper;
        if (coordination.coordinated)
        {
            zookeeper = view->getContext()->getZooKeeper();

            /// Re-check the Keeper feature flags the constructor checked on attach. The flags are
            /// read once per Keeper connection, so a view attached during a (re)start can read them
            /// before the connection settles on the current Keeper and miss that coordination is
            /// actually unavailable. If we proceeded, readZnodesIfNeeded below would throw
            /// NOT_IMPLEMENTED on this scheduling thread and the catch-all would abort the server.
            /// Detect it here and stop the view gracefully, same as the constructor does on attach.
            bool feature_flags_missing = coordinationFeatureFlagsMissing(*zookeeper);
            fiu_do_on(FailPoints::refresh_mv_force_scheduling_feature_flags_missing, { feature_flags_missing = true; });
            if (feature_flags_missing)
            {
                /// An in-flight refresh must NOT set coordination.unavailable yet: a later
                /// `doScheduling` would then bail at the top before the attempt is reconciled, and
                /// `interruptExecution` can lose the race against the exchange step (which runs with
                /// `mutex` released). Only interrupt, and let the attempt reach Finished; the next
                /// pass (Finished -> None below) gives up coordination. `executeRefresh` schedules
                /// that pass when it sets Finished. Under shutdown there is no next pass, so the
                /// give-up happens here.
                if (!is_shutdown
                    && (execution.state == ExecutionState::State::Requested
                        || execution.state == ExecutionState::State::Running))
                {
                    interruptExecution();
                    setState(RefreshState::Running, lock);
                    return;
                }

                if (is_shutdown)
                {
                    /// execution_task is already deactivated, so a Requested attempt will never run
                    /// and `interruptExecution` would only set a flag nobody reads. Normalize it to
                    /// Finished (same as the is_shutdown block after readZnodesIfNeeded) so the
                    /// reconciliation below actually clears `refresh_running` and `/running`.
                    chassert(execution.state != ExecutionState::State::Running);
                    if (execution.state == ExecutionState::State::Requested)
                    {
                        execution.znode.last_attempt_error = "shutdown";
                        execution.znode.refresh_running = false;
                        execution.state = ExecutionState::State::Finished;
                    }
                }

                if (execution.state == ExecutionState::State::Finished)
                {
                    /// Reconcile the finished attempt in Keeper before giving up coordination, so
                    /// '/running' and last_* do not keep claiming a refresh is in progress here.
                    /// updateCoordinationState only does set + optional remove, so it needs neither
                    /// MULTI_READ nor CREATE_IF_NOT_EXISTS and works on this downgraded Keeper.
                    ///
                    /// That is a multi of a version-checked `set` plus a `remove` of `/running`, so
                    /// lost ownership surfaces as `ZBADVERSION` (someone advanced the znode) or `ZNONODE`
                    /// (`/running` already gone). Neither can be retried here: this path returns
                    /// before readZnodesIfNeeded, the only place a fresh version is read, so a retry
                    /// reuses the same stale state and loops in Scheduling forever. Both are terminal
                    /// anyway, so converge to Disabled.
                    fiu_do_on(FailPoints::refresh_mv_force_coordination_version_conflict, {
                        /// Make the cached version stale so the `set` below is rejected with
                        /// `ZBADVERSION`. `max` keeps it a real version, never the -1 "any" sentinel.
                        execution.znode.version = std::max(execution.znode.version - 1, 0);
                        coordination.root_znode.version = std::max(coordination.root_znode.version - 1, 0);
                    });
                    fiu_do_on(FailPoints::refresh_mv_force_coordination_running_znode_lost, {
                        /// Drop the real `/running` znode while `running_znode_exists` stays cached
                        /// true, so the multi's `remove` gets a genuine `ZNONODE` back from Keeper.
                        zookeeper->tryRemove(coordination.path + "/running");
                    });

                    /// Only reconcile while this replica still owns the coordination state - the same
                    /// condition the normal path requires before touching it. A reconnect re-reads the
                    /// root, so the cached copy can already belong to another replica that took the
                    /// lock over while our execution was in flight; clearing `refresh_running` or
                    /// removing `/running` would then cancel THEIR active refresh. Our own result is
                    /// worthless in that case anyway.
                    if (!coordination.root_znode.refresh_running
                        || coordination.root_znode.last_attempt_replica != coordination.replica_name)
                    {
                        LOG_INFO(getLogger(), "Replica '{}' owns the refresh coordination state now, discarding the local result while giving up coordination on this Keeper.", coordination.root_znode.last_attempt_replica);
                        execution.state = ExecutionState::State::None;
                        markCoordinationUnavailable();
                        setState(RefreshState::Disabled, lock);
                        return;
                    }

                    try
                    {
                        if (execution.znode.version == coordination.root_znode.version)
                        {
                            if (!updateCoordinationState(execution.znode, /*running=*/ false, zookeeper, lock))
                                return;
                        }
                        else
                        {
                            CoordinationZnode znode = coordination.root_znode;
                            znode.refresh_running = false;
                            updateCoordinationState(znode, /*running=*/ false, zookeeper, lock);
                        }
                    }
                    catch (const Coordination::Exception & e)
                    {
                        if (e.code != Coordination::Error::ZBADVERSION && e.code != Coordination::Error::ZNONODE)
                            throw;
                        if (!lock.owns_lock())
                            lock.lock();
                        /// `magic_enum` gives the error's symbolic name (`ZBADVERSION` / `ZNONODE`); the
                        /// `fmt` formatter for `Coordination::Error` would print `errorMessage`'s prose
                        /// instead, which is harder to grep for and to match against Keeper docs.
                        LOG_INFO(getLogger(), "Lost the refresh coordination lock ({}) while giving up coordination on this Keeper. Treating as terminal and stopping the view.", magic_enum::enum_name(e.code));

                        /// A multi is atomic, so if only the `/running` removal failed (`ZNONODE`, the
                        /// znode is already gone) the root update was rolled back even though its
                        /// version check passed - which would silently discard this attempt's result
                        /// (last_success_*/last_attempt_*) and leave persistent `refresh_running`
                        /// set. `/running` being absent is the state we wanted anyway, so redo the
                        /// root update alone. `ZBADVERSION` means someone else owns the state now, so
                        /// there is nothing of ours left to write.
                        const auto * multi = dynamic_cast<const zkutil::KeeperMultiException *>(&e);
                        if (e.code == Coordination::Error::ZNONODE && multi != nullptr && multi->failed_op_index > 0)
                        {
                            coordination.running_znode_exists = false;
                            try
                            {
                                CoordinationZnode znode = execution.znode.version == coordination.root_znode.version
                                    ? execution.znode
                                    : coordination.root_znode;
                                znode.refresh_running = false;
                                updateCoordinationState(znode, /*running=*/ false, zookeeper, lock);
                            }
                            catch (const Coordination::Exception & retry_error)
                            {
                                if (retry_error.code != Coordination::Error::ZBADVERSION)
                                    throw;
                                if (!lock.owns_lock())
                                    lock.lock();
                                LOG_INFO(getLogger(), "Lost the refresh coordination lock (ZBADVERSION) while recording the finished refresh. Treating as terminal and stopping the view.");
                            }
                        }
                    }
                    execution.state = ExecutionState::State::None;
                }
                else if (execution.state != ExecutionState::State::None)
                    interruptExecution();

                markCoordinationUnavailable();
                setState(RefreshState::Disabled, lock);
                return;
            }

            if (coordination.znodes_setup_pending)
            {
                String root_znode_data = coordination.root_znode.toString();
                lock.unlock();
                createCoordinationZnodesIfNeeded(*zookeeper, root_znode_data, /*is_restore_from_backup=*/ false);
                lock.lock();
                coordination.znodes_setup_pending = false;
            }
        }
        readZnodesIfNeeded(zookeeper, lock);
        chassert(lock.owns_lock());

        /// Sync 3 pieces of information about currently running refresh:
        ///  * coordination.root_znode.refresh_running
        ///  * coordination.running_znode_exists
        ///  * execution.state
        /// (Why are there as many as 3? We need an ephemeral znode to notice server crashes, a
        ///  non-ephemeral znode to tolerate brief zookeeper connection loss, and in-memory state to
        ///  communicate with the thread that executes refresh.)

        auto running_znode_missing_since = coordination.running_znode_missing_since;
        coordination.running_znode_missing_since.reset(); // reassigned below if still missing

        if (coordination.root_znode.refresh_running && coordination.root_znode.last_attempt_replica == coordination.replica_name)
        {
            /// Our replica is allegedly running a refresh.

            if (is_shutdown)
            {
                chassert(execution.state != ExecutionState::State::Running);
                if (execution.state == ExecutionState::State::Requested)
                {
                    /// execution_task was deactivated by shutdown before refresh started.
                    execution.znode.last_attempt_error = "shutdown";
                    execution.znode.refresh_running = false;
                    execution.state = ExecutionState::State::Finished;
                }
            }

            switch (execution.state)
            {
                case ExecutionState::State::None:
                {
                    LOG_WARNING(getLogger(), "RMV znode says this replica is running refresh, but it isn't. Maybe we crashed and restarted recently, and the state is left over from the crashed run?");
                    CoordinationZnode znode = coordination.root_znode;
                    znode.refresh_running = false;
                    updateCoordinationState(znode, /*running=*/ false, zookeeper, lock);
                    scheduling_task->schedule();
                    break;
                }
                case ExecutionState::State::Finished:
                {
                    /// Report refresh completion (successful or not) to the znode.
                    if (execution.znode.version == coordination.root_znode.version)
                    {
                        if (!updateCoordinationState(execution.znode, /*running=*/ false, zookeeper, lock))
                            return;
                        chassert(!coordination.root_znode.refresh_running);
                    }
                    else
                    {
                        LOG_ERROR(getLogger(), "RMV znode was updated (version {} -> {}) while refresh was running (without changing refresh_running and last_attempt_replica). This should only be possible if another server has the same replica name as me.", execution.znode.version, coordination.root_znode.version);
                        CoordinationZnode znode = coordination.root_znode;
                        znode.refresh_running = false;
                        updateCoordinationState(znode, /*running=*/ false, zookeeper, lock);
                    }

                    chassert(lock.owns_lock());
                    execution.state = ExecutionState::State::None;
                    scheduling_task->schedule();
                    break;
                }
                case ExecutionState::State::Requested:
                case ExecutionState::State::Running:
                {
                    if (!coordination.running_znode_exists)
                    {
                        LOG_WARNING(getLogger(), "Re-creating ephemeral znode '{}', presumably lost on zookeeper reconnect.", coordination.path + "/running");
                        updateCoordinationState(coordination.root_znode, /*running=*/ true, zookeeper, lock, /*only_running_znode=*/ true);
                    }

                    if (view->getContext()->getRefreshSet().refreshesStopped())
                        interruptExecution();

                    setState(RefreshState::Running, lock);
                    break;
                }
            }

            return;
        }
        else
        {
            if (execution.state != ExecutionState::State::None)
            {
                LOG_ERROR(getLogger(), "RMV refresh is running locally, but keeper says there's no running refresh on this replica. This should only be possible after keeper was unavailable for a while (over 1-2 minutes).");
                if (execution.state != ExecutionState::State::Finished)
                {
                    /// Starting another refresh has to wait until this attempt reaches Finished.
                    interruptExecution();
                    setState(RefreshState::Running, lock);
                    return;
                }
                execution.state = ExecutionState::State::None;
            }

            if (coordination.root_znode.refresh_running)
            {
                /// Another replica is allegedly running a refresh.

                if (!coordination.running_znode_exists)
                {
                    /// If ephemeral znode unexpectedly disappears, wait for this long to give the
                    /// owner of the znode a chance to re-create it.
                    /// Currently hard-coded as 1.25x the keeper session timeout, but it doesn't
                    /// necessarily need to be longer than session timeout, since the grace period
                    /// starts after the session already expired.
                    UInt64 grace_period_ms = zookeeper->getSessionTimeoutMS();
                    grace_period_ms += grace_period_ms / 4;

                    std::chrono::system_clock::time_point now = currentTime();
                    if (!running_znode_missing_since.has_value())
                    {
                        LOG_INFO(getLogger(), "RMV coordination znode says refresh is running on replica '{}', but there's no corresponding ephemeral znode. Waiting for {} ms before assuming that the replica crashed.", coordination.root_znode.last_attempt_replica, grace_period_ms);
                        running_znode_missing_since = now;
                    }
                    coordination.running_znode_missing_since = running_znode_missing_since;

                    std::chrono::system_clock::time_point deadline = *coordination.running_znode_missing_since + std::chrono::milliseconds(grace_period_ms);
                    if (now >= deadline)
                    {
                        LOG_WARNING(getLogger(), "Replica '{}' appears to have crashed while executing a refresh. Clearing the lock in zookeeper to allow another replica to start a new refresh.", coordination.root_znode.last_attempt_replica);

                        CoordinationZnode znode = coordination.root_znode;
                        chassert(znode.refresh_running);
                        znode.refresh_running = false;
                        updateCoordinationState(znode, /*running=*/ false, zookeeper, lock);
                        scheduling_task->schedule();
                        return;
                    }
                    else
                    {
                        scheduling_task->scheduleAfter(std::chrono::duration_cast<std::chrono::milliseconds>(deadline - now).count());
                    }
                }

                setState(RefreshState::RunningOnAnotherReplica, lock);
                return;
            }
            else if (coordination.running_znode_exists)
            {
                LOG_ERROR(getLogger(), "RMV coordination znode says no refresh is running, but the ephemeral 'running' znode exists. This should be impossible.");
                chassert(false);
                updateCoordinationState(coordination.root_znode, /*running=*/ false, zookeeper, lock);
                scheduling_task->schedule();
                return;
            }
        }

        if (is_shutdown)
            return; // we just needed to propagate information into zookeeper

        /// Decide when to do the next refresh.

        if (scheduling.stop_requested || coordination.paused_znode_exists || view->getContext()->getRefreshSet().refreshesStopped() || coordination.read_only)
        {
            setState(RefreshState::Disabled, lock);
            return;
        }

        if (!refresh_settings[RefreshSetting::allow_refresh])
        {
            /// Bookkeeping above still observes a refresh running on another replica.
            setState(RefreshState::RefreshNotAllowed, lock);
            return;
        }

        /// A refresh may be started below, and `mutex` is released on the way: to collect the states of the
        /// dependencies and to write to Keeper. `stop`, `cancel` and `shutdown` which come in between interrupt
        /// the refresh that is being started. So forget the interruption of the previous refresh here, in the
        /// same critical section as the check above, and not when the refresh is dispatched: that would lose
        /// them, and the refresh would run to the end in a view that has been stopped.
        /// Not while a refresh is in flight: an interrupted one stays interrupted until it finishes.
        if (execution.state == ExecutionState::State::None)
            execution.interrupt_execution.store(false);

        AllDependenciesInfo dependencies;
        bool dependencies_ok = collectDependencyStates(dependencies, lock);
        chassert(lock.owns_lock());

        auto start_time = currentTime();
        auto [when, waiting_for_dependencies, start_znode] = determineNextRefreshTime(start_time, dependencies, lock);
        next_refresh_time = when;
        bool out_of_schedule = coordination.pending_requests.contains(requestZnodeName());
        String request_znode = out_of_schedule ? requestZnodeName() : String();
        auto takeover_deadline = std::chrono::system_clock::time_point::max();
        if (!out_of_schedule)
        {
            for (auto & [znode, request] : coordination.pending_requests)
            {
                /// The requesting replica starts its refresh itself, unless a Keeper session timeout has passed since this replica
                /// first saw the request pending with nothing running (e.g. it's stopped, read-only or gone): then any replica does. Wake up then.
                if (!request.pending_since)
                    request.pending_since = start_time;
                auto deadline = *request.pending_since + std::chrono::milliseconds(zookeeper->getSessionTimeoutMS());
                if (deadline < takeover_deadline)
                {
                    takeover_deadline = deadline;
                    request_znode = znode;
                }
            }
            out_of_schedule = start_time >= takeover_deadline;
            if (!out_of_schedule && !request_znode.empty())
            {
                scheduling_task->scheduleAfter(
                    std::chrono::duration_cast<std::chrono::milliseconds>(takeover_deadline - start_time).count());
                request_znode.clear();
            }
        }
        if (out_of_schedule)
        {
            chassert(start_znode.attempt_number > 0);
            start_znode.attempt_number -= 1;
        }
        else if (start_time < when || waiting_for_dependencies)
        {
            /// If we're not refreshing for two reasons at once (dependencies not satisfied,
            /// scheduled time not arrived yet), we'd like system.view_refreshes to show
            /// state Scheduled rather than WaitingForDependencies.
            if (when == std::chrono::system_clock::time_point::max() || start_time >= when || !dependencies_ok)
            {
                if (dependencies_ok)
                    setState(RefreshState::WaitingForDependencies, lock);
                else
                    setState(RefreshState::MissingDependencies, lock);
            }
            else
            {
                /// Not later than the takeover check above, as this timer overwrites the one set there.
                size_t delay_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                    std::min(when, takeover_deadline) - start_time).count();
                /// If we're in a test that fakes the clock, poll every 100ms.
                if (scheduling.fake_clock.load(std::memory_order_relaxed) != INT64_MIN)
                    delay_ms = 100;
                scheduling_task->scheduleAfter(delay_ms);
                setState(RefreshState::Scheduled, lock);
            }
            return;
        }

        /// Wait a random delay before racing the other replicas to start the refresh, otherwise the
        /// replica with the lowest latency to the Keeper leader would win nearly every time.
        if (coordination.coordinated && !out_of_schedule)
        {
            auto now = std::chrono::steady_clock::now();
            if (scheduling.jitter_drawn_for_version != coordination.root_znode.version)
            {
                scheduling.jitter_drawn_for_version = coordination.root_znode.version;
                scheduling.jitter_deadline = now + drawCoordinationJitter(refresh_settings[RefreshSetting::refresh_coordination_jitter_ms]);
            }
            if (now < scheduling.jitter_deadline)
            {
                auto delay = std::chrono::ceil<std::chrono::milliseconds>(scheduling.jitter_deadline - now);
                /// Not later than the takeover check above, as this timer overwrites the one set there.
                if (takeover_deadline != std::chrono::system_clock::time_point::max())
                    delay = std::min(delay, std::chrono::ceil<std::chrono::milliseconds>(takeover_deadline - start_time));
                scheduling_task->scheduleAfter(delay.count());
                /// Not Scheduled: the refresh is due, so SYSTEM WAIT VIEW should keep waiting for it.
                setState(RefreshState::Scheduling, lock);
                return;
            }
        }

        /// The time to start next refresh is now!

        /// Write to keeper.
        if (!updateCoordinationState(start_znode, /*running=*/ true, zookeeper, lock, /*only_running_znode=*/ false, request_znode))
            return;
        chassert(lock.owns_lock());

        chassert(execution.state == ExecutionState::State::None);
        execution.znode = coordination.root_znode;
        execution.start_time = start_time;
        execution.dependencies = std::move(dependencies);
        execution.out_of_schedule = out_of_schedule;
        execution.state = ExecutionState::State::Requested;

        execution_task->schedule();
        setState(RefreshState::Running, lock);
    }
    catch (const Coordination::Exception & e)
    {
        tryLogCurrentException(getLogger(), "Keeper error");
        if (!lock.owns_lock())
            lock.lock();

        chassert(state == RefreshState::Scheduling);
        coordination.watches->should_reread_znodes.store(true);
        /// Lets `wait` fail instead of waiting for a read that may never complete: on a Keeper failure, or if the read itself
        /// failed for another reason. Not on a lost race (e.g. ZBADVERSION) after a completed read; the retry resolves that.
        if (Coordination::isHardwareError(e.code) || coordination.znode_reads_started != coordination.znode_reads_finished)
            ++coordination.scheduling_keeper_errors;
        wait_cv.notify_all();
        scheduling_task->scheduleAfter(5000);
    }
    catch (...)
    {
        if (!lock.owns_lock())
            lock.lock();
        scheduling.stop_requested = true;
        scheduling.unexpected_error = getCurrentExceptionMessage(true);
        coordination.watches->should_reread_znodes.store(true);
        /// A failed read makes `wait` fail too, like in the Keeper catch above.
        if (coordination.znode_reads_started != coordination.znode_reads_finished)
            ++coordination.scheduling_keeper_errors;
        wait_cv.notify_all();
        interruptExecution();
        setState(RefreshState::Scheduling, lock);
        scheduling_task->schedule();

        tryLogCurrentException(getLogger(),
            "Unexpected exception in refresh scheduling. The view will be stopped.");
#ifdef DEBUG_OR_SANITIZER_BUILD
        abortOnFailedAssertion("Unexpected exception in refresh scheduling");
#endif
    }
}

void RefreshTask::executeRefresh()
{
    /// Returns before touching `mutex` or execution.state, so the attempt stays Requested exactly as
    /// if the execution task had never been dispatched. Lets a test hold the state the normal path
    /// calls "execution_task was deactivated by shutdown before refresh started", which is otherwise
    /// only reachable through a background-pool dispatch race. Returning (rather than pausing) also
    /// keeps shutdown unblocked: execution_task->deactivate() waits for this callback to return.
    fiu_do_on(FailPoints::refresh_mv_skip_execution, { return; });

    std::unique_lock lock(mutex);

    chassert(execution.state == ExecutionState::State::Requested);
    execution.state = ExecutionState::State::Running;

    Stopwatch stopwatch;
    int32_t root_znode_version = execution.znode.version;
    String error_message;
    CursorTreeNodePtr cursor_after_refresh;
    std::optional<UUID> new_table_uuid;

    String log_comment = fmt::format("refresh of {}", view->getStorageID().getFullTableName());
    if (execution.znode.attempt_number > 1)
    {
        Int64 retries = refresh_settings[RefreshSetting::refresh_retries];
        if (retries < 0)
            /// Infinite retries: no fixed total to show.
            log_comment += fmt::format(" (attempt {})", execution.znode.attempt_number);
        else
            /// Total attempts = retries + 1. Compute in UInt64 to avoid signed overflow at INT64_MAX.
            log_comment += fmt::format(" (attempt {}/{})", execution.znode.attempt_number, static_cast<UInt64>(retries) + 1);
    }

    std::vector<StorageID> deps = set_handle.getDependencies();
    bool out_of_schedule = execution.out_of_schedule;
    bool if_changed = refresh_if_changed;
    IfChangedWatermark watermark;
    watermark.local_source_hash = last_refresh_source_hash;
    watermark.persisted_source_hash = execution.znode.last_success_source_hash;
    watermark.persisted_definition_hash = execution.znode.last_success_definition_hash;
    UInt64 params_version_at_start = refresh_params_version;

    lock.unlock();
    bool unchanged = false;
    try
    {
        CurrentMetrics::Increment metric_inc(CurrentMetrics::RefreshingViews);
        new_table_uuid = executeRefreshUnlocked(root_znode_version, deps, log_comment, error_message, cursor_after_refresh, if_changed, out_of_schedule, watermark, unchanged);
    }
    catch (...)
    {
        tryLogCurrentException(getLogger(), "Unexpected exception during refresh");
        chassert(false);
        error_message = getCurrentExceptionMessage(true);
    }
    lock.lock();

    auto start_time_seconds = std::chrono::floor<std::chrono::seconds>(execution.start_time);
    auto now = currentTime();
    auto end_time_seconds = std::chrono::floor<std::chrono::seconds>(now);
    CoordinationZnode znode = execution.znode;
    znode.last_attempt_time = end_time_seconds;
    znode.last_attempt_error = error_message;
    znode.refresh_running = false;
    /// If an `ALTER ... MODIFY REFRESH` or `MODIFY QUERY` raced with this refresh, the run was built
    /// from the old definition, so its result must not be treated as a refresh of the new definition:
    /// don't mark the timeslot as completed (leaving `last_completed_timeslot` behind makes the
    /// scheduler start another refresh right away, under the new params), don't overwrite the
    /// dependency snapshot with the old definition's dependency set, and don't remember the source
    /// hash (the ALTER cleared it). The physical results of the run are still recorded below: the
    /// target table really was exchanged, and coordinated replicas sync to `last_success_table_uuid`
    /// when `last_success_end_time` advances, so those must reflect reality.
    bool params_changed_during_refresh = refresh_params_version != params_version_at_start;
    /// `unchanged` is the `REFRESH ... IF CHANGED` skip: the source data did not change, so we treat
    /// the timeslot as completed (advancing the schedule and resetting retries) and consume the
    /// dependency refreshes that triggered this run (`last_success_dependencies` is the scheduler
    /// watermark for `DEPENDS ON`; without advancing it the same dependency refresh would keep looking
    /// new and re-trigger an immediate skipped refresh forever), but do NOT touch the published
    /// last-success output (`last_success_time` / `last_success_table_uuid` / `last_success_end_time`) -
    /// the view's data is unchanged, so dependent views must not be triggered.
    if (new_table_uuid.has_value() || unchanged)
    {
        znode.last_attempt_succeeded = true;
        if (!params_changed_during_refresh)
        {
            znode.last_completed_timeslot = refresh_schedule.timeslotForCompletedRefresh(znode.last_completed_timeslot, start_time_seconds, end_time_seconds, execution.out_of_schedule);
            znode.last_success_dependencies = std::move(execution.dependencies);
            last_refresh_source_hash = watermark.source_hash;
            last_refresh_definition_hash = watermark.definition_hash;
            /// Persist the watermark too, so a restart or a handover to another replica does not lose
            /// it and re-run a refresh that should have been skipped. In `APPEND` mode such a re-run
            /// would append another copy of unchanged data.
            znode.last_success_source_hash = watermark.source_hash;
            znode.last_success_definition_hash = watermark.definition_hash;
        }
        else if (new_table_uuid.has_value())
        {
            /// The run published a target built from the old definition, so the persisted watermark
            /// no longer describes the target. Keeping it would let a later refresh under a definition
            /// that matches the watermark's (e.g. after the query was changed and changed back while
            /// this run was in flight) skip on an unchanged source and leave the old definition's rows.
            znode.last_success_source_hash.reset();
            znode.last_success_definition_hash = {};
        }
        znode.previous_attempt_error = "";
        znode.attempt_number = 0;
        znode.randomness_obsolete = drawRandomness();
    }
    if (new_table_uuid.has_value())
    {
        znode.last_success_time = start_time_seconds;
        znode.last_success_duration = std::chrono::milliseconds(stopwatch.elapsedMilliseconds());
        znode.last_success_table_uuid = *new_table_uuid;
        znode.cursor = cursor_after_refresh;
        if (now > znode.last_success_end_time)
            znode.last_success_end_time = now;
        else
            /// Must monotonically increase, dependencies rely on it.
            znode.last_success_end_time += std::chrono::nanoseconds(1);
    }
    else if (retriesExhausted(znode))
    {
        /// `determineNextRefreshTime` will skip to the next scheduled refresh as if this one succeeded.
        /// Consume the dependency refreshes this attempt ran after, as a success would. Otherwise they
        /// still look new, and a view without REFRESH EVERY starts another refresh right away, forever.
        znode.last_success_dependencies = std::move(execution.dependencies);
    }
    execution.znode = znode;

    chassert(execution.state == ExecutionState::State::Running);
    execution.state = ExecutionState::State::Finished;

    scheduling_task->schedule();
}

std::optional<UUID> RefreshTask::executeRefreshUnlocked(int32_t root_znode_version, const std::vector<StorageID> & deps, const String & log_comment, String & out_error_message, CursorTreeNodePtr & out_cursor, bool if_changed, bool out_of_schedule, IfChangedWatermark & watermark, bool & out_unchanged)
{
    execution.progress.reset();

    /// The refresh can be interrupted after the scheduling pass decided to start it and before it got here.
    /// Nothing has been created yet, so do not create the target table only to drop it.
    if (execution.interrupt_execution.load())
    {
        LOG_DEBUG(getLogger(), "The refresh was cancelled before it started");
        ProfileEvents::increment(ProfileEvents::RefreshableViewRefreshFailed);
        out_error_message = "cancelled";
        return std::nullopt;
    }

    StorageID view_storage_id = view->getStorageID();
    LOG_DEBUG(getLogger(), "Refreshing view");

    static constexpr bool internal = true;

    ContextMutablePtr refresh_context = view->getContext();
    ProcessList::EntryPtr process_list_entry;
    std::optional<StorageID> table_to_drop;
    SCOPE_EXIT({ execution.temp_table_created.store(false); });
    auto new_table_id = StorageID::createEmpty();

    std::optional<QueryLogElement> query_log_elem;
    boost::intrusive_ptr<ASTInsertQuery> refresh_query;
    String query_for_logging;
    UInt64 normalized_query_hash = 0;
    std::shared_ptr<OpenTelemetry::SpanHolder> query_span = std::make_shared<OpenTelemetry::SpanHolder>("query");
    Stopwatch stopwatch;

    /// Set for a transactional target (e.g. Iceberg) that commits the cursor with its data; the refresh
    /// then resumes from that cursor and does not also persist it in the Keeper znode.
    bool cursor_persisted_by_target = false;
    std::shared_ptr<LocalQuerySnapshotStore> query_snapshot_store;
    std::shared_ptr<LocalQuerySnapshotCoordinator> query_snapshot_coordinator;
    std::shared_ptr<LocalQuerySnapshotParticipant> query_snapshot_participant;

    try
    {
        refresh_context = view->createRefreshContext(log_comment);

        const bool incremental = isIncremental();

        /// For incremental refresh, resume the source stream from the last persisted cursor.
        CursorTreeNodePtr stream_cursor;
        if (incremental)
        {
            /// A transactional target commits the cursor with its data and is the source of truth on resume.
            stream_cursor = execution.znode.cursor;
            StoragePtr target_table = view->getTargetTable();
            if (auto * object_storage = castStorage<StorageObjectStorage>(target_table, DeferredTable::Load).get();
                object_storage && object_storage->isTransactionalRefreshTarget())
            {
                cursor_persisted_by_target = true;
                stream_cursor = object_storage->loadRefreshCursor(refresh_context);
            }

            query_snapshot_store = std::make_shared<LocalQuerySnapshotStore>();
            query_snapshot_coordinator = std::make_shared<LocalQuerySnapshotCoordinator>(query_snapshot_store);
            query_snapshot_participant = std::make_shared<LocalQuerySnapshotParticipant>(query_snapshot_coordinator);
            query_snapshot_coordinator->setParticipant(query_snapshot_participant);
        }

        syncDependenciesForRefresh(deps, refresh_context);

        /// `REFRESH ... IF CHANGED`: if none of the tables the view reads from changed since the last
        /// refresh that rebuilt the view, skip this refresh entirely. An explicit `SYSTEM REFRESH VIEW`
        /// (out_of_schedule) always rebuilds, ignoring this check.
        if (if_changed)
        {
            auto view_metadata = view->getInMemoryMetadataPtr(refresh_context, false);
            watermark.definition_hash = computeViewDefinitionHash(*view_metadata, refresh_context);
            if (auto select_ast = view_metadata->select.select_query)
            {
                /// Hash the sources under the settings the refresh reads them with: `prepareRefresh` applies the
                /// stored query's own `SETTINGS` to `refresh_context` before the read and the post-read hash,
                /// and a source view folds its effective settings into its hash. Hashing them under the bare
                /// refresh context here would make the two hashes differ on every refresh of
                /// `... FROM v SETTINGS max_threads = 1`, and an `APPEND` view would append unchanged rows.
                auto source_hash_context = Context::createCopy(refresh_context);
                InterpreterSetQuery::applySettingsFromQuery(select_ast->clone(), source_hash_context);
                watermark.source_hash = computeQueryReferencedTablesModificationHash(select_ast, source_hash_context);
            }

            /// The watermark of the last refresh that rebuilt the view. With coordination it is the one
            /// persisted in the coordination state: every replica writes it there on its own successful
            /// refresh, so it is the newest one, while the in-memory copy of this replica lags behind
            /// after another replica refreshed (preferring it would make a replica that last rebuilt at
            /// `H0` treat an unchanged `H1` as changed, and an `APPEND` view would append duplicate
            /// rows). Without coordination it is the one this replica remembers in memory, or - after a
            /// server restart - the persisted one.
            /// A watermark counts only if the view definition has not changed since it was written: an
            /// `ALTER ... MODIFY QUERY`, `MODIFY REFRESH`, or `MODIFY SQL SECURITY` makes the old source
            /// hash meaningless for the new definition, and this way every replica ignores it without
            /// needing a separate Keeper write.
            std::optional<UInt128> previous_source_hash;
            if (!coordination.coordinated && last_refresh_definition_hash == watermark.definition_hash)
                previous_source_hash = watermark.local_source_hash;
            if (!previous_source_hash.has_value() && watermark.persisted_definition_hash == watermark.definition_hash)
                previous_source_hash = watermark.persisted_source_hash;

            /// An explicit `SYSTEM REFRESH VIEW` (out_of_schedule) always rebuilds, but we still recompute
            /// the source hash above so that subsequent scheduled refreshes can be skipped.
            if (!out_of_schedule && watermark.source_hash.has_value() && previous_source_hash.has_value()
                && *watermark.source_hash == *previous_source_hash)
            {
                LOG_DEBUG(getLogger(), "Skipping refresh because none of the source tables changed (REFRESH ... IF CHANGED)");
                out_unchanged = true;
                return std::nullopt;
            }

            /// Proceeding to rebuild: record the object-storage object set the read below actually
            /// consumes, so the post-read source hash reflects exactly what was read rather than a fresh
            /// listing that could differ under a concurrent change (closes a listing `A -> B -> A` race
            /// for object-storage sources). See `QueryConsumedObjectSets`.
            refresh_context->setQueryConsumedObjectSets(std::make_shared<QueryConsumedObjectSets>());
        }

        if (!isAppend())
        {
            refresh_context->setParentTable(view_storage_id.hasUUID() ? view_storage_id.uuid : UUIDHelpers::generateV4());
            refresh_context->setDDLQueryCancellation(execution.cancel_ddl_queries.get_token());
            if (root_znode_version != -1)
                refresh_context->setDDLAdditionalChecksOnEnqueue({zkutil::makeCheckRequest(coordination.path, root_znode_version)});
        }

        {
            /// Create a table.
            query_for_logging = "(create target table)";
            normalized_query_hash = normalizedQueryHash(query_for_logging, false);
            QueryScope query_scope;
            std::tie(refresh_query, query_scope) = view->prepareRefresh(refresh_mode, refresh_context, table_to_drop, stream_cursor);
            new_table_id = refresh_query->table_id;
            if (table_to_drop.has_value())
                execution.temp_table_created.store(true);

            /// Add the query to system.processes and allow it to be killed with KILL QUERY.
            query_for_logging = refresh_query->formatForLogging(
                refresh_context->getSettingsRef()[Setting::log_queries_cut_to_length]);
            normalized_query_hash = normalizedQueryHash(query_for_logging, false);

            process_list_entry = refresh_context->getProcessList().insert(
                query_for_logging, normalized_query_hash, refresh_query.get(), refresh_context, Stopwatch{CLOCK_MONOTONIC}.getStart(), internal);

            refresh_context->setProcessListElement(process_list_entry->getQueryStatus());

            /// Publish the query status before interpreting the query, not just around the pipeline executor
            /// below: planning runs nested pipelines for `IN (subquery)` sets, and only the status cancels those.
            {
                std::unique_lock exec_lock(execution.executor_mutex);
                if (execution.interrupt_execution.load())
                    throw Exception(ErrorCodes::QUERY_WAS_CANCELLED, "Refresh for view {} cancelled", view_storage_id.getFullTableName());
                execution.executing_query_status = process_list_entry->getQueryStatus();
            }
            SCOPE_EXIT({
                std::unique_lock exec_lock(execution.executor_mutex);
                execution.executing_query_status = nullptr;
            });

            /// Carry the refresh query's normalized hash so that `NORMALIZED_QUERY_HASH` quotas account
            /// the refresh write (`WRITTEN_ROWS`/`WRITTEN_BYTES` pre-check and `CountingTransform`) to the refresh
            /// pattern's bucket instead of the shared hash-0 bucket.
            refresh_context->setNormalizedQueryHash(normalized_query_hash);
            refresh_context->setProgressCallback([this](const Progress & prog)
            {
                execution.progress.incrementPiecewiseAtomically(prog);
            });

            /// Run the query.

            InterpreterInsertQuery interpreter(
                refresh_query,
                refresh_context,
                /* allow_materialized */ false,
                /* no_squash */ false,
                /* no_destination */ false,
                /* async_isnert */ false,
                /* is_initial_insert */ false,
                /* positional_arguments_already_resolved */ false,
                query_snapshot_store,
                query_snapshot_participant);
            BlockIO block_io = interpreter.execute();
            QueryPipeline & pipeline = block_io.pipeline;

            pipeline.setProcessListElement(process_list_entry->getQueryStatus());
            if (query_snapshot_coordinator)
                query_snapshot_coordinator->startSnapshot();

            /// We log the refresh as one INSERT SELECT query, but the timespan and exceptions also
            /// cover the surrounding CREATE, EXCHANGE, and DROP queries.
            query_log_elem = logQueryStart(
                currentTime(), refresh_context, query_for_logging, normalized_query_hash, refresh_query, pipeline,
                &interpreter, /*internal*/ internal, /*log_as_internal*/ internal, view_storage_id.database_name,
                view_storage_id.table_name, /*async_insert*/ false);

            if (!pipeline.completed())
                throw Exception(
                    ErrorCodes::LOGICAL_ERROR, "Pipeline for view {} refresh must be completed", view_storage_id.getFullTableName());

            {
                CompletedPipelineExecutor executor(pipeline);
                executor.initialize();

                {
                    std::unique_lock exec_lock(execution.executor_mutex);
                    if (execution.interrupt_execution.load())
                        throw Exception(ErrorCodes::QUERY_WAS_CANCELLED, "Refresh for view {} cancelled", view_storage_id.getFullTableName());
                    execution.executor = &executor;
                }
                SCOPE_EXIT({
                    std::unique_lock exec_lock(execution.executor_mutex);
                    execution.executor = nullptr;
                });

                FailPointInjection::pauseFailPoint(FailPoints::refresh_mv_pause_after_executor_published);

                executor.execute();

                /// A cancelled PipelineExecutor may return without exception but with incomplete results.
                /// In this case make sure to:
                ///  * report exception rather than success,
                ///  * do it before destroying the QueryPipeline; otherwise it may fail assertions about
                ///    being unexpectedly destroyed before completion and without uncaught exception
                ///    (specifically, the assert in ~WriteBuffer()).
                if (execution.interrupt_execution.load())
                    throw Exception(ErrorCodes::QUERY_WAS_CANCELLED, "Refresh for view {} cancelled", view_storage_id.getFullTableName());

                if (query_snapshot_store && !query_snapshot_store->getLastCommittedSnapshot())
                    throw Exception(ErrorCodes::BAD_ARGUMENTS, "Refresh for view {} has no query snapshot, because the read of its source did not come to its end", view_storage_id.getFullTableName());

                /// `executor` must be destroyed before `pipeline`!
            }

            /// Recompute the source hash now that the refresh query has finished reading the source, and only
            /// remember it for the next IF CHANGED comparison if it is unchanged across the whole read.
            ///
            /// `watermark.source_hash` currently holds the pre-read value (sampled above, before the INSERT SELECT).
            /// If a source insert commits after the read finished but before this recompute, the new table was
            /// built from the old source state while the hash would already reflect the new one; storing that
            /// would make the next scheduled IF CHANGED refresh wrongly skip, leaving the view stale. So we
            /// keep the hash only when the pre-read and post-read values are both present and equal (the source
            /// was stable across the read); otherwise we clear it, forcing the next refresh to run.
            if (if_changed)
            {
                const std::optional<UInt128> pre_read_source_hash = watermark.source_hash;
                std::optional<UInt128> post_read_source_hash;
                auto view_metadata = view->getInMemoryMetadataPtr(refresh_context, false);
                if (auto select_ast = view_metadata->select.select_query)
                    post_read_source_hash = computeQueryReferencedTablesModificationHash(select_ast, refresh_context);

                if (pre_read_source_hash.has_value() && post_read_source_hash.has_value()
                    && *pre_read_source_hash == *post_read_source_hash)
                    watermark.source_hash = post_read_source_hash;
                else
                    watermark.source_hash = std::nullopt;
            }

            logQueryFinish(*query_log_elem, refresh_context, refresh_query, std::move(pipeline), /*pulling_pipeline=*/false, query_span, QueryResultCacheUsage::None, /*internal=*/internal, /*log_as_internal=*/internal);
            query_log_elem = std::nullopt;
            query_span = nullptr;
        }

        fiu_do_on(FailPoints::refresh_mv_incremental_fail_after_append,
        {
            /// ABORTED (not LOGICAL_ERROR): must fail the refresh gracefully, not trip abort_on_logical_error.
            if (incremental)
                throw Exception(ErrorCodes::ABORTED, "Injected failure after incremental append (test)");
        });

        /// Exchange tables.
        if (!isAppend())
        {
            /// The executor is gone once its block above returns, so interruptExecution() is a no-op
            /// past this point. The exchange is the destructive coordinated step, so re-check the
            /// interrupt flag here: a cancellation that lands in this post-pipeline window must still
            /// skip the exchange, not swap the target table after the refresh was cancelled.
            FailPointInjection::pauseFailPoint(FailPoints::refresh_mv_pause_before_exchange);
            {
                std::unique_lock exec_lock(execution.executor_mutex);
                if (execution.interrupt_execution.load())
                    throw Exception(ErrorCodes::QUERY_WAS_CANCELLED, "Refresh for view {} cancelled", view_storage_id.getFullTableName());
            }

            /// The interrupt flag was just read and executor_mutex released, but the exchange has not
            /// started. A scheduling pass that gives up coordination can land in exactly this window;
            /// this pause lets a test reproduce it deterministically. It is safe for the exchange to
            /// win this race: doScheduling only interrupts (does not disable) while the refresh is in
            /// flight, so the attempt still reaches Finished and is reconciled by the next pass.
            FailPointInjection::pauseFailPoint(FailPoints::refresh_mv_pause_after_interrupt_check);

            query_for_logging = "(exchange tables)";
            normalized_query_hash = normalizedQueryHash(query_for_logging, false);
            table_to_drop = view->exchangeTargetTable(new_table_id, refresh_context);
        }
    }
    catch (...)
    {
        ProfileEvents::increment(ProfileEvents::RefreshableViewRefreshFailed);

        bool cancelled = execution.interrupt_execution.load();

        if (table_to_drop.has_value())
        {
            String discard_error_message;
            view->dropTempTable(table_to_drop.value(), refresh_context, discard_error_message);
        }

        if (cancelled)
            out_error_message = "cancelled";
        else
            out_error_message = getCurrentExceptionMessage(true);

        /// Logging the failure needs the refresh context's access rights (`getQuota`), which is exactly
        /// what may be missing here: under `SQL SECURITY DEFINER` the definer can be dropped after the
        /// refresh context was created and before the refresh first uses it, and then the read above
        /// fails with `ACCESS_ENTITY_NOT_FOUND`. The failure itself is reported and retried through
        /// `out_error_message`; a second exception from the logging must not escape this handler, where
        /// the caller treats it as a logical error.
        try
        {
            if (query_log_elem.has_value())
            {
                logQueryException(*query_log_elem, refresh_context, stopwatch, refresh_query, query_span, /*internal*/ internal, /*log_as_internal*/ internal, /*log_error*/ !cancelled);
            }
            else
            {
                /// Failed before the refresh query started (e.g. while creating the new table or checking
                /// whether the sources changed) or while swapping tables.
                logExceptionBeforeStart(query_for_logging, normalized_query_hash, refresh_context,
                                        /*ast*/ nullptr, query_span, stopwatch.elapsedMilliseconds(), /*internal*/ internal, /*log_as_internal*/ internal);
            }
        }
        catch (...)
        {
            tryLogCurrentException(getLogger(), "Failed to log the refresh failure to the query log");
        }

        return std::nullopt;
    }

    ProfileEvents::increment(ProfileEvents::RefreshableViewRefreshSuccess);

    if (table_to_drop.has_value())
        view->dropTempTable(table_to_drop.value(), refresh_context, out_error_message);

    /// Persist the cursor the streaming source advanced to.
    if (query_snapshot_store && !cursor_persisted_by_target)
        out_cursor = getStreamCursor(*query_snapshot_store->getLastCommittedSnapshot());

    return new_table_id.uuid;
}

void RefreshTask::notifyDependentsIfNeeded(std::unique_lock<std::mutex> & lock)
{
    chassert(lock.owns_lock());
    auto info = getInfoForDependentViewsLocked(lock);
    if (info != coordination.notified_dependents)
    {
        /// Our callers (readZnodesIfNeeded, updateCoordinationState) release the mutex before
        /// reaching here, so a parallel shutdown() may have nulled `view`. Bail in that case
        /// (shutdown() does its own final notifyDependents()), and snapshot the accessors before
        /// unlocking so they can't turn into a null deref while we are unlocked.
        if (!view)
            return;
        coordination.notified_dependents = info;
        ContextPtr context = view->getContext();
        StorageID view_storage_id = view->getStorageID();
        lock.unlock();
        context->getRefreshSet().notifyDependents(view_storage_id);
        lock.lock();
    }
}

bool RefreshTask::collectDependencyStates(AllDependenciesInfo & out, std::unique_lock<std::mutex> & lock)
{
    chassert(lock.owns_lock());
    AllDependenciesInfo res;
    auto deps = set_handle.getDependencies();
    if (deps.empty())
        return true;

    lock.unlock();
    bool ok = collectDependencyStatesUnlocked(out, deps);
    lock.lock();

    return ok;
}

bool RefreshTask::collectDependencyStatesUnlocked(AllDependenciesInfo & out, const std::vector<StorageID> & deps)
{
    const RefreshSet & set = view->getContext()->getRefreshSet();
    bool all_found = true;
    for (const StorageID & id : deps)
    {
        DependencyRefreshInfo info;
        auto tasks = set.findTasks(id);
        if (tasks.empty())
        {
            all_found = false;
        }
        else
        {
            info = (*tasks.begin())->getInfoForDependentViews();
        }
        info.database_and_table = id.getFullTableName();
        out.tables.push_back(std::move(info));
    }

    return all_found;
}

void RefreshTask::syncDependenciesForRefresh(const std::vector<StorageID> & deps, const ContextPtr & context)
{
    const RefreshSet & set = view->getContext()->getRefreshSet();
    for (const StorageID & id : deps)
    {
        auto tasks = set.findTasks(id);
        if (!tasks.empty())
            (*tasks.begin())->syncForDependentRefresh(context);
    }
}

/// The retry instant is widened s -> ms -> us -> ns, so it must fit every unit. 9e11 s (year ~30489)
/// also keeps CalendarTimeInterval::floor within std::chrono::year, which holds a short.
static constexpr std::chrono::seconds::rep max_last_attempt_seconds = 900'000'000'000;
static constexpr std::chrono::milliseconds::rep max_delay_ms = 3'000'000'000'000;
static constexpr std::chrono::milliseconds::rep max_when_ms = max_last_attempt_seconds * 1000 + max_delay_ms;
static_assert(max_when_ms <= std::numeric_limits<std::chrono::milliseconds::rep>::max() / 1000);
static_assert(max_when_ms * 1000 <= std::numeric_limits<std::chrono::system_clock::rep>::max());
static_assert(max_delay_ms * 1'000'000 <= std::numeric_limits<std::chrono::nanoseconds::rep>::max());

bool RefreshTask::retriesExhausted(const CoordinationZnode & znode) const
{
    Int64 retries = refresh_settings[RefreshSetting::refresh_retries];
    return retries >= 0 && znode.attempt_number > retries;
}

static std::chrono::milliseconds backoff(Int64 retry_idx, const RefreshSettings & refresh_settings)
{
    UInt64 delay_ms = 0;
    UInt64 multiplier = UInt64(1) << std::min(retry_idx, Int64(62));
    /// Overflow check: a*b <= c iff a <= c/b iff a <= floor(c/b).
    if (refresh_settings[RefreshSetting::refresh_retry_initial_backoff_ms] <= refresh_settings[RefreshSetting::refresh_retry_max_backoff_ms] / multiplier)
        delay_ms = refresh_settings[RefreshSetting::refresh_retry_initial_backoff_ms] * multiplier;
    else
        delay_ms = refresh_settings[RefreshSetting::refresh_retry_max_backoff_ms];
    /// Either branch can return an arbitrary setting value; clamp while it is still unsigned.
    return std::chrono::milliseconds(std::min(delay_ms, UInt64(max_delay_ms)));
}

std::tuple<std::chrono::system_clock::time_point, bool /*waiting_for_dependencies*/, RefreshTask::CoordinationZnode>
RefreshTask::determineNextRefreshTime(std::chrono::system_clock::time_point now, const AllDependenciesInfo & dependencies, const std::unique_lock<std::mutex> & lock)
{
    chassert(lock.owns_lock());
    auto znode = coordination.root_znode;
    /// last_attempt_time comes from Keeper unvalidated.
    znode.last_attempt_time = std::chrono::sys_seconds(std::chrono::seconds(std::clamp(
        znode.last_attempt_time.time_since_epoch().count(), -max_last_attempt_seconds, max_last_attempt_seconds)));
    if (retriesExhausted(znode))
    {
        /// Skip to the next scheduled refresh, as if a refresh succeeded.
        znode.last_completed_timeslot = refresh_schedule.timeslotForCompletedRefresh(znode.last_completed_timeslot, znode.last_attempt_time, znode.last_attempt_time, false);
        znode.attempt_number = 0;
    }

    std::chrono::system_clock::time_point when = std::chrono::system_clock::time_point::max();
    bool waiting_for_dependencies = false;
    if (znode.attempt_number != 0)
    {
        /// Retrying refresh. Ignore schedule and dependencies.
        when = znode.last_attempt_time + backoff(znode.attempt_number - 1, refresh_settings);
    }
    else if (dependencies.tables.empty())
    {
        /// No dependencies, use schedule.
        when = refresh_schedule.advance(znode.last_completed_timeslot);
    }
    else
    {
        std::unordered_map<String, std::chrono::sys_time<std::chrono::nanoseconds>> last_refresh_deps;
        for (const DependencyRefreshInfo & info : znode.last_success_dependencies.tables)
            last_refresh_deps[info.database_and_table] = info.last_success_end_time;

        /// Trigger refresh if all dependencies refreshed at least once since our last refresh.
        bool all_advanced = true;
        bool all_kind_every = true;
        std::chrono::sys_time<std::chrono::nanoseconds> max_time {};
        auto min_next_refresh_timeslot = std::chrono::sys_seconds::max();
        for (const DependencyRefreshInfo & info : dependencies.tables)
        {
            if (info.next_refresh_timeslot.has_value())
                min_next_refresh_timeslot = std::min(min_next_refresh_timeslot, *info.next_refresh_timeslot);
            else
                all_kind_every = false;

            auto threshold = last_refresh_deps[info.database_and_table];
            auto current = info.last_success_end_time;
            if (current > threshold)
            {
                /// The dependency has refreshed since our last refresh.
                auto & seen = scheduling.seen_dep_refresh_times[info.database_and_table];
                if (seen > threshold)
                    /// If the dependency refreshed more than once, use the oldest of these refresh times,
                    /// to avoid waiting for REFRESH AFTER indefinitely if dependency keeps refreshing.
                    current = seen;
                else
                    seen = current;
                max_time = std::max(max_time, seen);
            }
            else
            {
                all_advanced = false;
            }
        }

        /// Dependency semantics are awkward. Two different behaviors:
        ///  1. If both dependency and dependent use REFRESH EVERY, align their timeslots.
        ///     Start refresh for a given timeslot only after all dependencies moved past that timeslot.
        ///  2. Otherwise start refresh if all dependencies refreshed at least once since our last refresh.
        if (refresh_schedule.kind == RefreshScheduleKind::EVERY)
        {
            auto timeslot = refresh_schedule.advance(znode.last_completed_timeslot);
            when = timeslot;
            if (all_kind_every)
                waiting_for_dependencies = min_next_refresh_timeslot <= timeslot;
            else
                waiting_for_dependencies = !all_advanced;
        }
        else
        {
            if (all_advanced)
            {
                if (refresh_schedule.period.maxSeconds() == 0)
                    /// (Unnecessary pedantic special case: use `now` instead of `max_time` to
                    ///  refresh right away even if `max_time` is in the future because of clock skew.)
                    when = now;
                else
                    when = refresh_schedule.period.advance(std::chrono::floor<std::chrono::system_clock::duration>(max_time));
            }
        }
    }

    if (when == std::chrono::system_clock::time_point::max())
        waiting_for_dependencies = true;
    else
    {
        if (znode.last_completed_timeslot != scheduling.randomness_drawn_for_timeslot)
        {
            scheduling.randomness_drawn_for_timeslot = znode.last_completed_timeslot;
            scheduling.randomness = drawRandomness();
        }
        when = refresh_schedule.addRandomSpread(when, scheduling.randomness);
    }

    znode.previous_attempt_error = "";
    if (!znode.last_attempt_succeeded && znode.last_attempt_time.time_since_epoch().count() != 0)
    {
        if (znode.last_attempt_error.empty())
            znode.previous_attempt_error = fmt::format("Replica '{}' went away", znode.last_attempt_replica);
        else
            znode.previous_attempt_error = znode.last_attempt_error;
    }

    znode.attempt_number += 1;
    znode.last_attempt_time = std::chrono::floor<std::chrono::seconds>(now);
    znode.last_attempt_replica = coordination.replica_name;
    znode.last_attempt_error = "";
    znode.last_attempt_succeeded = false;
    znode.refresh_running = true;

    return {when, waiting_for_dependencies, znode};
}

void RefreshTask::scheduleRefresh(std::lock_guard<std::mutex> &)
{
    if (state != RefreshState::Running)
        state = RefreshState::Scheduling;
    scheduling_task->schedule();
}

void RefreshTask::setState(RefreshState s, std::unique_lock<std::mutex> & lock)
{
    chassert(lock.owns_lock());
    state = s;
    if (s != RefreshState::Scheduling)
        wait_cv.notify_all();
}

void RefreshTask::readZnodesIfNeeded(std::shared_ptr<zkutil::ZooKeeper> zookeeper, std::unique_lock<std::mutex> & lock)
{
    chassert(lock.owns_lock());
    if (!coordination.coordinated || !coordination.watches->should_reread_znodes.load())
        return;

    coordination.watches->should_reread_znodes.store(false);
    ++coordination.znode_reads_started;
    const UInt64 read_number = coordination.znode_reads_started;
    const UInt64 syncs_requested = coordination.syncs_requested;

    lock.unlock();

    fiu_do_on(FailPoints::refresh_mv_fail_znodes_read, {
        throw Coordination::Exception::fromMessage(Coordination::Error::ZCONNECTIONLOSS, "Injected by refresh_mv_fail_znodes_read");
    });
    if (!zookeeper->isFeatureEnabled(KeeperFeatureFlag::MULTI_READ))
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Keeper server doesn't support multi-reads. Refreshable materialized views won't work.");

    /// The read that `wait` asked for syncs with the Keeper leader first, to see a request just made through another replica.
    if (syncs_requested)
        zookeeper->sync(coordination.path);

    /// Do separate requests just to add watches. The children listed here name the "requested-*" znodes, see `run`.
    Coordination::WatchCallbackPtrOrEventPtr labelled_watch{
        watch_callback, ProfileEvents::ZooKeeperWatchTriggeredMaterializedViewRefresh};
    zookeeper->existsWatch(coordination.path, nullptr, labelled_watch);
    Strings children = zookeeper->getChildrenWatch(coordination.path, nullptr, labelled_watch);

    /// Do an atomic multi-read, with those znodes: a re-created one has a new czxid, i.e. is a new request.
    Strings paths {coordination.path, coordination.path + "/running", coordination.path + "/paused"};
    Strings request_znodes;
    for (const String & child : children)
        if (child.starts_with(request_znode_prefix))
        {
            request_znodes.push_back(child);
            paths.push_back(coordination.path + "/" + child);
        }
    auto responses = zookeeper->tryGet(paths.begin(), paths.end());

    if (responses[0].error != Coordination::Error::ZOK)
        throw Coordination::Exception::fromPath(responses[0].error, paths[0]);
    for (size_t i = 1; i < paths.size(); ++i)
        if (responses[i].error != Coordination::Error::ZOK && responses[i].error != Coordination::Error::ZNONODE)
            throw Coordination::Exception::fromPath(responses[i].error, paths[i]);

    bool running_znode_exists = responses[1].error == Coordination::Error::ZOK;
    CoordinationZnode znode;
    znode.parse(responses[0].data, running_znode_exists, getLogger());

    lock.lock();

    coordination.root_znode = znode;
    coordination.root_znode.version = responses[0].stat.version;
    coordination.running_znode_exists = running_znode_exists;
    coordination.paused_znode_exists = responses[2].error == Coordination::Error::ZOK;
    decltype(coordination.pending_requests) pending_requests;
    for (size_t i = 0; i < request_znodes.size(); ++i)
    {
        const auto & response = responses[3 + i];
        if (response.error != Coordination::Error::ZOK)
            continue;
        CoordinationState::PendingRequest request {.czxid = response.stat.czxid};
        auto it = coordination.pending_requests.find(request_znodes[i]);
        if (it != coordination.pending_requests.end() && it->second.czxid == request.czxid)
            request.pending_since = it->second.pending_since;
        pending_requests.emplace(request_znodes[i], request);
    }
    coordination.pending_requests = std::move(pending_requests);
    coordination.znode_reads_finished = read_number;
    coordination.syncs_requested -= syncs_requested;

    notifyDependentsIfNeeded(lock);
    wait_cv.notify_all();
}

bool RefreshTask::updateCoordinationState(CoordinationZnode root, bool running, std::shared_ptr<zkutil::ZooKeeper> zookeeper, std::unique_lock<std::mutex> & lock, bool only_running_znode, const String & request_znode)
{
    chassert(lock.owns_lock());
    int32_t version = -1;
    if (coordination.coordinated)
    {
        Coordination::Requests ops;
        if (only_running_znode)
            ops.emplace_back(zkutil::makeCheckRequest(coordination.path, root.version));
        else
            ops.emplace_back(zkutil::makeSetRequest(coordination.path, root.toString(), root.version));
        if (running)
        {
            ops.emplace_back(
                zkutil::makeCreateRequest(coordination.path + "/running", coordination.replica_name, zkutil::CreateMode::Ephemeral, /*ignore_if_exists=*/ true));
            /// Consume the request in the same multi, so that nobody sees it gone with no refresh running.
            if (!request_znode.empty())
                ops.emplace_back(zkutil::makeRemoveRequest(coordination.path + "/" + request_znode, -1));
        }
        else
        {
            /// (Avoid `try_remove = true` because it requires a keeper feature flag TRY_REMOVE that we're otherwise not using.)
            if (coordination.running_znode_exists)
                ops.emplace_back(zkutil::makeRemoveRequest(coordination.path + "/running", -1));
        }

        Coordination::Responses responses;

        lock.unlock();
        auto code = zookeeper->tryMulti(ops, responses);
        if (running && !only_running_znode)
            FailPointInjection::pauseFailPoint(FailPoints::refresh_mv_pause_after_running_written);
        lock.lock();

        if (running && responses[0]->error == Coordination::Error::ZBADVERSION)
        {
            /// Lost the race, this is normal, don't log a stack trace.
            /// Trigger a re-read of znodes just in case, though it shouldn't be necessary because of watches.
            /// (Can we get into a situation where such re-reads keep returning stale data, and
            ///  write attempts keep failing with version mismatch, and we keep needlessly
            ///  busy-waiting and DOSing keeper?
            ///  Based on how keeper server works, this shouldn't happen: keeper provides
            ///  read-after-write consistency within a session even for failed writes. The next read
            ///  should always see the newer znode version that caused the conflict. Idk whether
            ///  this is the case in vanilla zookeeper as well.)
            coordination.watches->should_reread_znodes.store(true);
            scheduling_task->schedule();
            return false;
        }
        zkutil::KeeperMultiException::check(code, ops, responses);
        if (only_running_znode)
            version = root.version;
        else
            version = dynamic_cast<Coordination::SetResponse &>(*responses[0]).stat.version;
    }
    else if (!local_state.path.empty() && !running)
    {
        const String data = root.toString();
        const LocalStateLocation location = local_state;
        /// Taken before unlocking: shutdown() nulls `view` under `mutex`.
        auto context = view->getContext();
        lock.unlock();
        const bool saved = saveLocalCoordinationState(context, location, data);
        lock.lock();
        if (!saved)
        {
            retryLocalStateSave(context, lock);
            return false;
        }
    }
    coordination.root_znode = root;
    coordination.root_znode.version = version;
    coordination.running_znode_exists = running;
    coordination.pending_requests.erase(request_znode);

    notifyDependentsIfNeeded(lock);
    wait_cv.notify_all();

    return true;
}

RefreshTask::LocalStateLocation RefreshTask::resolveLocalStateLocation(const StorageID & id, const ContextPtr & context) const
{
    /// tryGet, not get: get() throws LOGICAL_ERROR until the server UUID is loaded.
    const UUID server_uuid = ServerUUID::tryGet();
    if (id.uuid == UUIDHelpers::Nil || server_uuid == UUIDHelpers::Nil)
        return {};

    /// `SETTINGS disk` can point a database's metadata disk away from the server-global one.
    auto database = DatabaseCatalog::instance().tryGetDatabase(id.database_name);
    auto disk = database ? database->getDisk() : context->getDatabaseDisk();
    /// DiskLocal marks itself read-only without failing startup, so this is a live configuration.
    if (!disk || disk->isReadOnly() || disk->isWriteOnce())
        return {};

    /// Replicas sharing an object-storage database disk hold the same view UUID, yet schedule separately.
    const String path = pathToGenericString(DatabaseCatalog::getStoreDirPath(id.uuid) / fmt::format("refresh_state.{}.txt", server_uuid));
    return {std::move(disk), path};
}

RefreshTask::LoadedLocalState RefreshTask::loadLocalCoordinationState(const LocalStateLocation & location)
{
    LoadedLocalState result;
    try
    {
        /// existsFile is false for a directory, which would read as absent.
        if (!location.disk->existsFileOrDirectory(location.path))
            return result;

        if (location.disk->existsFile(location.path))
        {
            CoordinationZnode znode;
            znode.parse(readMetadataFile(location.disk, location.path), /*running_znode_exists=*/ false, getLogger());
            /// No refresh survives a restart.
            znode.refresh_running = false;
            result.znode = std::move(znode);
            return result;
        }
    }
    catch (...)
    {
        tryLogCurrentException(getLogger(), fmt::format("Failed to read persisted refresh state '{}'", location.path));
        result.znode.reset();
    }
    result.unusable = true;
    return result;
}

bool RefreshTask::saveLocalCoordinationState(const ContextPtr & context, const LocalStateLocation & location, const String & data)
{
    const String tmp_path = location.path + ".tmp";
    try
    {
        location.disk->createDirectories(pathToGenericString(pathFromString(location.path).parent_path()));
        writeMetadataFile(location.disk, tmp_path, data, context->getSettingsRef()[Setting::fsync_metadata]);
        try
        {
            location.disk->replaceFile(tmp_path, location.path);
        }
        catch (...)
        {
            location.disk->removeFileIfExists(tmp_path);
            throw;
        }
        return true;
    }
    catch (...)
    {
        /// Throwing here would reach doScheduling's catch-all, which aborts debug builds.
        tryLogCurrentException(getLogger(), fmt::format("Failed to persist refresh state '{}'", location.path));
        ProfileEvents::increment(ProfileEvents::RefreshableViewStatePersistFailed);
        return false;
    }
}

void RefreshTask::retryLocalStateSave(const ContextPtr & context, std::unique_lock<std::mutex> & lock)
{
    /// A stopped view keeps retrying, but must not stay in `Scheduling`: shutdown waits for that to end.
    if (scheduling.stop_requested || context->getRefreshSet().refreshesStopped())
        setState(RefreshState::Disabled, lock);
    scheduling_task->scheduleAfter(5000);
}

void RefreshTask::interruptExecution()
{
    chassert(!mutex.try_lock());
    std::shared_ptr<QueryStatus> query_status;
    {
        std::unique_lock lock(execution.executor_mutex);
        if (execution.interrupt_execution.exchange(true))
            return;
        query_status = execution.executing_query_status;
        if (execution.executor)
        {
            execution.executor->cancel();
            LOG_DEBUG(getLogger(), "Cancelling refresh in {}", set_handle.getID().getFullNameNotQuoted());
        }
    }

    /// Also mark the refresh query killed, not just cancel the pipeline: a refresh blocked in I/O
    /// (e.g. a filesystem-cache download wait) doesn't observe pipeline cancellation and would keep
    /// running, so shutdown()'s deactivate() — and any DROP / SYSTEM STOP VIEW driving it — would
    /// block until the I/O returned on its own. Done outside executor_mutex because cancelQuery()
    /// cancels registered executors, which take their own locks.
    if (query_status)
        query_status->cancelQuery(CancelReason::CANCELLED_BY_USER);
}

std::tuple<StoragePtr, TableLockHolder> RefreshTask::getAndLockTargetTable(const StorageID & storage_id, const ContextPtr & context)
{
    ///  1. Get table by name.
    ///  2. Check that it's not dropped locally.
    ///     (After that, it can't be dropped during the query because we're holding StoragePtr and
    ///      TableLockHolder.)
    ///     If this fails, retry and expect to see a different table by the same name.
    ///  3. Do SYSTEM SYNC REPLICA. May fail if the table is being dropped.
    ///     If this fails, retry until we see a different table by the same name.

    StoragePtr prev_storage;
    bool prev_table_dropped_locally = false;
    std::exception_ptr exception;

    UInt64 backoff_ms = 100;
    const UInt64 max_backoff_ms = 1000;
    const int max_attempts = 10;

    for (int attempt = 0; attempt < max_attempts; ++attempt)
    {
        if (attempt > 0)
        {
            if (prev_table_dropped_locally)
            {
                ProfileEvents::increment(ProfileEvents::RefreshableViewLockTableRetry);
            }
            else
            {
                /// We're waiting for DatabaseReplicated to catch up and see the new table.
                ProfileEvents::increment(ProfileEvents::RefreshableViewSyncReplicaRetry);
                std::this_thread::sleep_for(std::chrono::milliseconds(backoff_ms));
                backoff_ms = std::min(backoff_ms * 2, max_backoff_ms);
            }
        }

        StoragePtr storage = DatabaseCatalog::instance().getTable(storage_id, context);

        if (storage == prev_storage)
        {
            if (prev_table_dropped_locally)
                // Table was dropped but is still accessible in DatabaseCatalog.
                // Either ABA problem or something's broken. Don't retry.
                break;
            continue;
        }
        prev_storage = storage;

        TableLockHolder storage_lock = storage->tryLockForShare(context->getCurrentQueryId(), context->getSettingsRef()[Setting::lock_acquire_timeout]);
        if (!storage_lock)
        {
            prev_table_dropped_locally = true;
            continue;
        }

        if (coordination.coordinated)
        {
            std::lock_guard sync_lock(replica_sync_mutex);
            UUID uuid = storage->getStorageID().uuid;
            if (uuid != last_synced_inner_uuid)
            {
                try
                {
                    trySyncReplica(storage, SyncReplicaMode::DEFAULT, {}, context);
                    ProfileEvents::increment(ProfileEvents::RefreshableViewSyncReplicaSuccess);
                }
                catch (Exception & e)
                {
                    if (e.code() != ErrorCodes::ABORTED)
                        throw;

                    /// Work around this race condition:
                    ///  1. Another replica does a refresh: create table X, insert, rename.
                    ///  2. This replica sees table X, but not its data yet.
                    ///  3. Another replica does another refresh: create table Y, insert, rename,
                    ///     drop table X.
                    ///  4. This replica's DatabaseReplicated shuts down table X, and the
                    ///     trySyncReplica fails with "Shutdown is called for table" exception.
                    ///     X may still not have all data. ReplicatedMergeTree shutdown stops
                    ///     data part exchange, so there's no hope of getting all data out of X.
                    /// In this case we retry table lookup in hopes of seeing the new table Y.
                    LOG_DEBUG(getLogger(), "Retrying after exception when syncing replica: {}", e.message());
                    exception = std::current_exception();
                    prev_table_dropped_locally = false;
                    /// Otherwise getTable() keeps returning X from this query's storage cache, and we never see Y.
                    if (context->hasQueryContext())
                        context->getQueryContext()->dropStorageCacheEntry(storage_id);
                    continue;
                }

                /// (Race condition: this may revert from a newer uuid to an older one. This doesn't
                ///  break anything, just causes an unnecessary sync. Should be rare.)
                last_synced_inner_uuid = uuid;
            }
        }

        return {storage, storage_lock};
    }

    if (prev_table_dropped_locally)
        throw Exception(ErrorCodes::TABLE_IS_DROPPED, "Table {} is dropped or detached", storage_id.getFullNameNotQuoted());
    else
        std::rethrow_exception(exception);
}

void RefreshTask::syncForDependentRefresh(const ContextPtr & context)
{
    if (!coordination.coordinated)
        return;

    if (isAppend())
    {
        /// Do a SYNC REPLICA to make sure dependent refresh sees the rows appended by the latest dependency refresh.

        std::unique_lock lock(mutex);

        if (!view)
            throw Exception(ErrorCodes::TABLE_IS_DROPPED, "Dependency's table was dropped or detached");

        auto last_success_end_time = coordination.root_znode.last_success_end_time;
        StorageID storage_id = view->getTargetTableId();

        lock.unlock();

        if (last_success_end_time.time_since_epoch().count() == 0)
            return; // never refreshed

        StoragePtr storage = DatabaseCatalog::instance().tryGetTable(storage_id, context);
        if (!storage)
            return;

        std::lock_guard sync_lock(replica_sync_mutex);

        if (last_success_end_time == last_synced_refresh_end_time)
            /// There was no refresh since last sync. Don't sync again.
            /// Useful if there are many dependent views.
            return;

        trySyncReplica(storage, SyncReplicaMode::DEFAULT, {}, context);
        ProfileEvents::increment(ProfileEvents::RefreshableViewSyncReplicaSuccess);

        last_synced_refresh_end_time = last_success_end_time;
    }
    else
    {
        /// Wait until we see the table produced by the latest refresh.
        /// No need to SYNC REPLICA because getAndLockTargetTable will do that, as part of SELECT.
        /// (Alternatively, we could do waitForLatestTargetTable() in getAndLockTargetTable. But it
        ///  doesn't seem useful there for anything other than DEPENDS ON, because the
        ///  `root_znode.last_success_table_uuid` may itself be stale. For dependent refresh we know
        ///  it's not stale because the refresh is triggered based on the same `root_znode` contents.)
        waitForLatestTargetTable(context);
    }
}

std::chrono::system_clock::time_point RefreshTask::currentTime() const
{
    Int64 fake = scheduling.fake_clock.load(std::memory_order::relaxed);
    if (fake == INT64_MIN)
        return std::chrono::system_clock::now();
    return std::chrono::system_clock::time_point(std::chrono::seconds(fake));
}

void RefreshTask::setRefreshSetHandleUnlock(RefreshSet::Handle && set_handle_)
{
    set_handle = std::move(set_handle_);
}

void RefreshTask::AllDependenciesInfo::writeText(WriteBuffer & out) const
{
    static FormatSettings format_settings;

    /// One line, formatted like this (subset of json):
    /// {"foo.bar": {"last_success_end_time_ns": 123456, "unrecognized_ignored_field": 42, "unrecognized_ignored_quoted_string": "cat says: \"meow\"!"}, "xx.yy": {"last_success_end_time_ns": 654321}}
    /// For compatibility, only string and int fields can be added, see AllDependenciesInfo::readText.
    out << "{";
    bool first = true;
    for (const DependencyRefreshInfo & t : tables)
    {
        if (!first)
            out << ", ";
        first = false;
        writeJSONString(t.database_and_table, out, format_settings);
        out << ": {\"last_success_end_time_ns\": " << Int64(t.last_success_end_time.time_since_epoch().count()) << "}";
    }
    out << "}";
}

void RefreshTask::AllDependenciesInfo::readText(ReadBuffer & in)
{
    static FormatSettings::JSON json_settings;

    /// Don't be picky about whitespace, in case someone edits the znode contents by hand and assumes it's just json.
    /// (Maybe we should use a full json parser at this point.)
    skipWhitespaceIfAny(in, /*one_line=*/ true);
    in >> "{";
    skipWhitespaceIfAny(in, /*one_line=*/ true);
    while (!checkChar('}', in))
    {
        /// {"foo.bar": {
        DependencyRefreshInfo t;
        readJSONString(t.database_and_table, in, json_settings);
        skipWhitespaceIfAny(in, /*one_line=*/ true);
        in >> ":";
        skipWhitespaceIfAny(in, /*one_line=*/ true);
        in >> "{";

        while (!checkChar('}', in))
        {
            /// "field_name":
            String field_name;
            readJSONString(field_name, in, json_settings);
            skipWhitespaceIfAny(in, /*one_line=*/ true);
            in >> ":";
            skipWhitespaceIfAny(in, /*one_line=*/ true);

            /// Unquoted int or quoted json string.
            Int64 int_val = 0;
            String string_val;
            char c = 0;
            if (in.peek(c) && c != '"')
                in >> int_val;
            else
                readJSONString(string_val, in, json_settings);

            skipWhitespaceIfAny(in, /*one_line=*/ true);
            checkChar(',', in);
            skipWhitespaceIfAny(in, /*one_line=*/ true);

            if (field_name == "last_success_end_time_ns")
                t.last_success_end_time = std::chrono::sys_time<std::chrono::nanoseconds>(std::chrono::nanoseconds(int_val));
        }

        skipWhitespaceIfAny(in, /*one_line=*/ true);
        checkChar(',', in);
        skipWhitespaceIfAny(in, /*one_line=*/ true);

        tables.push_back(std::move(t));
    }
    skipWhitespaceIfAny(in, /*one_line=*/ true);
}

String RefreshTask::CoordinationZnode::toString() const
{
    /// "format version" should be incremented when making incompatible change, to make older
    /// servers refuse to parse it. We should probably never do that.
    ///
    /// For backwards compatible changes, just add new fields at the end (!), and old servers will
    /// ignore them.
    ///
    /// Removing a field is complicated enough that maybe we should never do it. Procedure would be:
    ///  1. Make the field optional in `parse` but keep writing it here.
    ///  2. Update all servers and make sure they update all RMV znodes (e.g. do a refresh).
    ///  3. Stop writing the field here but keep recognizing (and ignoring) it in `parse`.
    ///  4. Update all servers etc.
    ///  5. Remove the field from `parse`.

    WriteBufferFromOwnString out;
    out << "format version: 1\n"
        << "last_completed_timeslot: " << Int64(last_completed_timeslot.time_since_epoch().count()) << "\n"
        << "last_success_time: " << Int64(last_success_time.time_since_epoch().count()) << "\n"
        << "last_success_duration_ms: " << Int64(last_success_duration.count()) << "\n"
        << "last_success_table_uuid: " << last_success_table_uuid << "\n"
        << "last_attempt_time: " << Int64(last_attempt_time.time_since_epoch().count()) << "\n"
        << "last_attempt_replica: " << escape << last_attempt_replica << "\n"
        << "last_attempt_error: " << escape << last_attempt_error << "\n"
        << "last_attempt_succeeded: " << last_attempt_succeeded << "\n"
        << "previous_attempt_error: " << escape << previous_attempt_error << "\n"
        << "attempt_number: " << attempt_number << "\n"
        << "randomness: " << randomness_obsolete << "\n"
        << "refresh_running: " << refresh_running << "\n"
        << "last_success_end_time_ns: " << Int64(last_success_end_time.time_since_epoch().count()) << "\n";

    out << "last_success_dependencies: ";
    last_success_dependencies.writeText(out);
    out << "\n";

    String cursor_serialized;
    if (cursor)
    {
        WriteBufferFromOwnString cursor_buf;
        writeFieldBinary(Field(cursorTreeToMap(cursor)), cursor_buf);
        cursor_serialized = cursor_buf.str();
    }
    out << "cursor: " << escape << cursor_serialized << "\n";

    /// The `REFRESH ... IF CHANGED` watermark. Hashes are written as hex strings; an empty string
    /// means "not known" (nullopt).
    out << "last_success_source_hash: " << escape
        << (last_success_source_hash.has_value() ? getHexUIntLowercase(*last_success_source_hash) : String()) << "\n"
        << "last_success_definition_hash: " << escape << getHexUIntLowercase(last_success_definition_hash) << "\n";

    return out.str();
}

void RefreshTask::CoordinationZnode::parse(const String & data, bool running_znode_exists, const LoggerPtr & log_)
{
    *this = {};

    ReadBufferFromString in(data);

    String next_field_name;
    auto advance_to_next_field = [&]
    {
        next_field_name.clear();
        if (in.eof())
            return;
        assertChar('\n', in);
        if (in.eof())
            return;
        readStringUntilColon(next_field_name, in);
        assertString(": ", in);
    };
    auto optional_field = [&](const char * name, auto & out) -> bool
    {
        using T = std::remove_reference_t<decltype(out)>;

        if (next_field_name != name)
            return false;

        if constexpr (std::is_same_v<T, std::string>)
        {
            in >> escape >> out;
        }
        else if constexpr (std::is_same_v<T, std::chrono::sys_seconds>)
        {
            Int64 v = 0;
            in >> v;
            out = std::chrono::sys_seconds(std::chrono::seconds(v));
        }
        else if constexpr (std::is_same_v<T, std::chrono::milliseconds>)
        {
            Int64 v = 0;
            in >> v;
            out = std::chrono::milliseconds(v);
        }
        else if constexpr (std::is_same_v<T, std::chrono::sys_time<std::chrono::nanoseconds>>)
        {
            Int64 v = 0;
            in >> v;
            out = std::chrono::sys_time<std::chrono::nanoseconds>(std::chrono::nanoseconds(v));
        }
        else if constexpr (std::is_same_v<T, AllDependenciesInfo>)
        {
            out.readText(in);
        }
        else
        {
            in >> out;
        }

        advance_to_next_field();
        return true;
    };

    auto required_field = [&](const char * name, auto & out)
    {
        if (!optional_field(name, out))
            throw Exception(ErrorCodes::INCORRECT_DATA, "RMV coordination znode fields are missing or reordered: not found field '{}'", name);
    };

    in >> "format version: 1";
    advance_to_next_field();

    required_field("last_completed_timeslot", last_completed_timeslot);
    required_field("last_success_time", last_success_time);
    required_field("last_success_duration_ms", last_success_duration);
    required_field("last_success_table_uuid", last_success_table_uuid);
    required_field("last_attempt_time", last_attempt_time);
    required_field("last_attempt_replica", last_attempt_replica);
    required_field("last_attempt_error", last_attempt_error);
    required_field("last_attempt_succeeded", last_attempt_succeeded);
    required_field("previous_attempt_error", previous_attempt_error);
    required_field("attempt_number", attempt_number);
    required_field("randomness", randomness_obsolete);

    refresh_running = running_znode_exists;
    optional_field("refresh_running", refresh_running);

    optional_field("last_success_end_time_ns", last_success_end_time);

    /// The timeslot is widened to microseconds; attempt_number and last_success_end_time grow by one per refresh.
    const Int64 timeslot = last_completed_timeslot.time_since_epoch().count();
    const Int64 end_time_ns = last_success_end_time.time_since_epoch().count();
    constexpr Int64 max_counter = std::numeric_limits<Int64>::max() / 2;
    if (attempt_number < 0 || attempt_number > max_counter || end_time_ns > max_counter
        || timeslot < -max_last_attempt_seconds || timeslot > max_last_attempt_seconds)
        throw Exception(ErrorCodes::INCORRECT_DATA,
            "RMV coordination znode has out-of-range values: attempt_number {}, last_completed_timeslot {}, last_success_end_time_ns {}",
            attempt_number, timeslot, end_time_ns);
    optional_field("last_success_dependencies", last_success_dependencies);
    String cursor_serialized;
    optional_field("cursor", cursor_serialized);
    if (!cursor_serialized.empty())
    {
        ReadBufferFromString cursor_buf(cursor_serialized);
        cursor = buildCursorTree(readFieldBinary(cursor_buf).safeGet<Map>());
    }

    /// The `REFRESH ... IF CHANGED` watermark, written as hex; an empty string means "not known".
    /// A hash of unexpected length is treated as "not known" too: the only effect of losing the
    /// watermark is one extra refresh, while a garbage value could skip a refresh that is due.
    auto parse_hash = [&](const char * name, auto && setter)
    {
        String hex;
        if (!optional_field(name, hex) || hex.empty())
            return;
        if (hex.size() != sizeof(UInt128) * 2)
        {
            LOG_WARNING(log_, "Unexpected length of field '{}' in RMV coordination znode: {}. Ignoring it.", name, hex.size());
            return;
        }
        setter(unhexUInt<UInt128>(hex.data()));
    };
    parse_hash("last_success_source_hash", [&](UInt128 v) { last_success_source_hash = v; });
    parse_hash("last_success_definition_hash", [&](UInt128 v) { last_success_definition_hash = v; });

    if (!next_field_name.empty())
    {
        LOG_INFO(log_, "Unrecognized field '{}' in RMV coordination znode. Maybe the znode was written by a newer version of the server that added this field, or maybe parsing is broken.", next_field_name);
    }
}

}
