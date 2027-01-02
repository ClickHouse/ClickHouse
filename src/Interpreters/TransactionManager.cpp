#include "config.h"

#include <Common/SipHash.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <numeric>
#include <unordered_set>
#include <Core/ServerUUID.h>
#include <Core/SettingsFields.h>
#include <IO/ReadBufferFromString.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>
#include <Interpreters/Context.h>
#include <Interpreters/TransactionManager.h>
#include <Interpreters/TransactionsInfoLog.h>
#if CLICKHOUSE_CLOUD
#include <Storages/StorageSharedMergeTree.h>
#endif
#include <base/defines.h>
#include <base/sort.h>
#include <fmt/ranges.h>
#include <Common/CurrentMetrics.h>
#include <Common/CurrentThread.h>
#include <Common/ElapsedTimeProfileEventIncrement.h>
#include <Common/Exception.h>
#include <Common/FailPoint.h>
#include <Common/ProfileEvents.h>
#include <Common/Stopwatch.h>
#include <Common/ThreadPool_fwd.h>
#include <Common/ThreadStatus.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Common/ZooKeeper/Types.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/ZooKeeper/ZooKeeperRetries.h>
#include <Common/ZooKeeper/ZooKeeperPathUtils.h>
#include <Common/logger_useful.h>
#include <Common/noexcept_scope.h>
#include <Common/threadPoolCallbackRunner.h>

#include <Poco/Util/LayeredConfiguration.h>


namespace ProfileEvents
{
    extern const Event TransactionBeginMicroseconds;
    extern const Event TransactionBegins;
    extern const Event TransactionBeginSnapshotBehindLatest;
    extern const Event TransactionCommitMicroseconds;
    extern const Event TransactionCommits;
    extern const Event TransactionCommitsWithCSN;
    extern const Event TransactionCommitAllocateCSNMicroseconds;
    extern const Event TransactionCommitAfterCSNMicroseconds;
    extern const Event TransactionCommitUnknownStatus;
    extern const Event TransactionCommitUnknownStatusWaitMicroseconds;
    extern const Event TransactionsCommitted;
    extern const Event TransactionsRolledBack;
    extern const Event TransactionCommitConflicts;
}

namespace CurrentMetrics
{
    extern const Metric TransactionsRunning;
}

namespace DB
{

std::atomic<Int64> TransactionManager::async_tables_loading_job_number{0};
std::atomic<bool> TransactionManager::transactions_allowed{false};

namespace ErrorCodes
{
    extern const int INVALID_TRANSACTION;
    extern const int KEEPER_EXCEPTION;
    extern const int LOGICAL_ERROR;
    extern const int SUPPORT_IS_DISABLED;
    extern const int UNKNOWN_STATUS_OF_TRANSACTION;
    extern const int SERIALIZATION_ERROR;
    extern const int TIMEOUT_EXCEEDED;
}

namespace FailPoints
{
    extern const char transaction_force_unknown_state_before_commit[];
    extern const char transaction_force_unknown_state_after_commit[];
    extern const char smt_force_txn_rollback_invalidation[];
    extern const char transaction_hold_unknown_state[];
    extern const char transaction_hold_snapshot[];
}

static constexpr size_t SUCCEEDED_JOBS_REMOVE_BATCH_SIZE = 1000;

static void tryWriteEventToSystemLog(LoggerPtr log, ContextPtr context,
                                     TransactionsInfoLogElement::Type type, const TransactionID & tid, CSN csn = Tx::UnknownCSN)
try
{
    auto system_log = context->getTransactionsInfoLog();
    if (!system_log)
        return;

    system_log->add([&](TransactionsInfoLogElement & element)
    {
        element.type = type;
        element.tid = tid;
        element.csn = csn;
        element.fillCommonFields(nullptr);
    });
}
catch (...)
{
    tryLogCurrentException(log);
}


TransactionManager::TransactionManager()
    : global_context(Context::getGlobalContextInstance())
    , log(getLogger("TransactionManager"))
    , zookeeper_path(global_context->getConfigRefSlow().getString("transaction_log.zookeeper_path", "/clickhouse/txn"))
    , zookeeper_path_replicas(zookeeper_path + "/replicas")
    , zookeeper_path_invalid_jobs(zookeeper_path + "/invalid_jobs")
    , zookeeper_path_succeeded_jobs(zookeeper_path + "/succeeded_jobs")
    , my_replica_id(ServerUUID::get())
    , session(
          zookeeper_path_replicas,
          zookeeper_path_invalid_jobs,
          zookeeper_path_succeeded_jobs,
          my_replica_id,
          global_context->getConfigRefSlow().getInt64("transaction_log.dead_replica_threshold_ms", 30'000),
          log)
    , txn_log(
          zookeeper_path,
          session,
          stop_flag,
          global_context->getConfigRefSlow().getUInt64("transaction_log.csn_log_retention", 1000),
          global_context->getConfigRefSlow().getInt64("transaction_log.stamp_cleanup_interval_seconds", 600),
          SettingFieldNonZeroUInt64(global_context->getConfigRefSlow().getUInt64("transaction_log.prune_probe_batch_size", 100)),
          SettingFieldNonZeroUInt64(global_context->getConfigRefSlow().getUInt64("transaction_log.load_batch_size", 100)),
          global_context->getConfigRefSlow().getUInt64("transaction_log.log_gap_check_interval_seconds", 180),
          log)
    , fault_probability_before_commit(global_context->getConfigRefSlow().getDouble("transaction_log.fault_probability_before_commit", 0))
    , fault_probability_after_commit(global_context->getConfigRefSlow().getDouble("transaction_log.fault_probability_after_commit", 0))
    , update_interval_ms(SettingFieldNonZeroUInt64(global_context->getConfigRefSlow().getUInt64("transaction_log.update_interval_ms", 1000)))
{
}

void TransactionManager::start()
{
    std::lock_guard lock{mutex};
    auto component_guard = Coordination::setCurrentComponent("TransactionManager::start");

    auto zk = global_context->getZooKeeper();
    if (!zk->isFeatureEnabled(KeeperFeatureFlag::LIST_WITH_STAT_AND_DATA)
        || !zk->isFeatureEnabled(KeeperFeatureFlag::FILTERED_LIST)
        || !zk->isFeatureEnabled(KeeperFeatureFlag::MULTI_READ)
        || !zk->isFeatureEnabled(KeeperFeatureFlag::CHECK_STAT)
        || !zk->isFeatureEnabled(KeeperFeatureFlag::CREATE_IF_NOT_EXISTS)
        || !zk->isFeatureEnabled(KeeperFeatureFlag::TRY_REMOVE))
    {
        throw Exception(
            ErrorCodes::SUPPORT_IS_DISABLED,
            "Transactions require Keeper to advertise `LIST_WITH_STAT_AND_DATA`, "
            "`FILTERED_LIST`, `MULTI_READ`, `CHECK_STAT`, `CREATE_IF_NOT_EXISTS` and `TRY_REMOVE` feature flags. "
            "Upgrade the Keeper cluster.");
    }

    loadLogFromZooKeeper();
    /// `reloadCSNLogs` sets no watch on `/log`: run the first pass at once, it sets one.
    txn_log.notifyUpdated();

    updating_thread = std::make_unique<ThreadFromGlobalPool>(&TransactionManager::runUpdatingThread, this);
}

TransactionManager::~TransactionManager()
{
    shutdown();
}

void TransactionManager::shutdown()
{
    if (stop_flag.exchange(true))
        return;
    txn_log.notifyUpdated();
    if (updating_thread)
        updating_thread->join();

    std::lock_guard lock{mutex};
    {
        auto component_guard = Coordination::setCurrentComponent("TransactionManager::shutdown");
        cleanup_lock_holder.reset();
        cleanup_lock_zookeeper.reset();
        session.releaseActiveNode();
    }
    /// Reset zookeeper last to avoid a race inside Poco::Logger (Coordination::ZooKeeper::log).
    zookeeper.reset();
}

ZooKeeperPtr TransactionManager::getZooKeeper() const
{
    {
        std::lock_guard lock{mutex};
        /// Null after `shutdown`.
        if (!zookeeper || !zookeeper->expired())
            return zookeeper;
    }
    /// Connect outside the lock, so other callers don't wait on it.
    const auto query_context = CurrentThread::tryGetQueryContext();
    auto new_zookeeper = query_context ? query_context->getZooKeeper() : global_context->getZooKeeper();
    std::lock_guard lock{mutex};
    if (zookeeper && zookeeper->expired())
    {
        zookeeper = new_zookeeper;
        session_renewal_pending = true;
    }
    return zookeeper;
}

String TransactionManager::cleanupLockPath() const { return zookeeper_path + "/cleanup_lock"; }

#if CLICKHOUSE_CLOUD
TransactionID TransactionManager::readLastCommittedTidStamp(const zkutil::ZooKeeperPtr & zookeeper, const StorageSharedMergeTree & storage)
{
    if (!storage.supportsTransactions())
        return Tx::EmptyTID;

    String data;
    if (!zookeeper->tryGet(instance().tableLastCommittedTidPath(storage.getCrossReplicaId()), data))
        return Tx::EmptyTID;

    return Tx::StampData::deserialize(data).tid;
}
#endif

bool TransactionManager::tryAcquireCleanupLock(const ZooKeeperPtr & current_zookeeper)
{
    if (current_zookeeper->exists(cleanupLockPath()))
    {
        LOG_TEST(log, "Another replica holds the cleanup lease — skipping cleanup on this replica");
        return false;
    }

    /// Single Multi with plain Create — the Multi's transaction zxid (echoed
    /// on each sub-response) equals the created znode's czxid, which we use
    /// to detect a peer's later re-create. Avoids the Create2 feature flag.
    auto create_request = zkutil::makeCreateRequest(cleanupLockPath(), toString(my_replica_id), zkutil::CreateMode::Ephemeral);

    Coordination::Requests requests{create_request};
    Coordination::Responses responses;
    /// Only a user error reaches here: `tryMulti` throws on hardware errors. A lost reply needs no
    /// recovery either — the session is finalized, so Keeper reaps the lease it may have created.
    const auto err = current_zookeeper->tryMulti(requests, responses);
    if (err == Coordination::Error::ZNODEEXISTS)
    {
        LOG_DEBUG(log, "Another replica holds the cleanup lease — skipping cleanup on this replica");
        return false;
    }
    if (err != Coordination::Error::ZOK)
    {
        LOG_WARNING(log, "Could not acquire the cleanup lease ({}) — skipping cleanup on this replica", err);
        return false;
    }

    cleanup_lock_czxid = responses[0]->zxid;
    cleanup_lock_zookeeper = current_zookeeper;
    cleanup_lock_holder = zkutil::EphemeralNodeHolder::existing(cleanupLockPath(), *cleanup_lock_zookeeper);
    LOG_INFO(log, "Acquired cleanup lease — this replica will run dead-replica detection and log cleanup");
    return true;
}

void TransactionManager::initReplicaNodes()
{
    txn_log.initTableNodes(zookeeper);
    session.initJobStatusNodes(zookeeper);

    /// Its disappearance is what signals session loss to peers.
    session.createActiveNode(zookeeper);


    /// Initialize our own tail_ptr in Keeper if absent.
    zookeeper->tryCreate(session.replicaTailPtrPath(), Tx::serializeCSN(Tx::MaxReservedCSN), zkutil::CreateMode::Persistent);

    /// Try to become the designated cleaner. Exactly one replica holds the cleanup_lock
    /// ephemeral node at any time; others skip markDeadReplicas/removeOldEntries.
    tryAcquireCleanupLock(zookeeper);
}

void TransactionManager::initOwnReplicaState()
{
    txn_log.restoreOwnTailPtr(zookeeper);

    /// Publish the session first so a cleanup-owner peer includes us in
    /// `computeGlobalMinTailPtr` and won't prune past our floor.
    session.initSessionNode(zookeeper);
    initReplicaNodes();

    /// A peer's `markDeadReplicas` guards only on `_active`, so it could still mark us between
    /// the two calls above. Now that `_active` exists it cannot, so adopt whatever version is there.
    if (auto new_version = session.updateSessionVersionIfChanged(zookeeper, TransactionSession::SessionCheck::AtStartup))
        session.setVersion(*new_version);
}

void TransactionManager::loadLogFromZooKeeper()
{
    chassert(!zookeeper);
    zookeeper = global_context->getZooKeeper();

    txn_log.initLogRoot(zookeeper);

    initOwnReplicaState();

    publishLoadedSnapshot(txn_log.reloadCSNLogs(zookeeper));
    txn_log.assertLoaded();
    /// Both before the first `advanceOwnTailPtr`: seed live tables, drop blockers of dropped ones.
    txn_log.seedTableStampsFromKeeper(zookeeper);
    txn_log.pruneInMemoryStampOrphans(zookeeper);
}

std::optional<ZooKeeperNodeVersion> TransactionManager::handleReconnection(const ZooKeeperPtr & current_zookeeper)
{
    std::lock_guard lock{mutex};
    if (!session_renewal_pending)
        return std::nullopt;

    session.releaseActiveNode();
    cleanup_lock_holder.reset();
    cleanup_lock_zookeeper.reset();

    /// No `/log` fence: `reloadCSNLogs` is the only reader that can move the snapshot backwards,
    /// and it fences itself.
    auto new_session_version = session.renewSession(current_zookeeper);
    session_renewal_pending = false;
    if (new_session_version)
        csn_log_reload_pending = true;
    return new_session_version;
}

void TransactionManager::publishLoadedSnapshot(std::optional<CSN> new_snapshot)
{
    if (!new_snapshot)
        return;

    fiu_do_on(FailPoints::transaction_hold_snapshot, { return; });

    std::lock_guard lock{running_list_mutex};
    txn_log.publishSnapshot(*new_snapshot);
    local_tid_counter = Tx::MaxReservedLocalTID;
}

void TransactionManager::updateOwnTailPtr(const ZooKeeperPtr & current_zookeeper)
{
    if (!global_context->isServerCompletelyStarted())
        return;

    if (!updated_tail_ptr.load(std::memory_order_relaxed) && asyncTablesLoadingJobNumber() != 0)
    {
        LOG_TRACE(log, "There are running async tables loading jobs, skip updating tail_ptr");
        return;
    }
    updated_tail_ptr.store(true, std::memory_order_relaxed);

    /// Clamp by the oldest unfinalized-transaction start_csn so `assertTIDIsNotOutdated` in
    /// `tryFinalizeUnknownStateTransactions` cannot fire on entries still waiting to be processed.
    CSN oldest_unfinalized_start_csn = std::numeric_limits<CSN>::max();
    size_t unfinalized_count = 0;
    {
        std::lock_guard rlock{running_list_mutex};
        unfinalized_count = unknown_state_list.size() + unknown_state_list_loaded.size();
        for (const auto & [txn, _] : unknown_state_list)
            oldest_unfinalized_start_csn = std::min(oldest_unfinalized_start_csn, txn->tid.start_csn);
        for (const auto & [txn, _] : unknown_state_list_loaded)
            oldest_unfinalized_start_csn = std::min(oldest_unfinalized_start_csn, txn->tid.start_csn);
    }

    txn_log.advanceOwnTailPtr(current_zookeeper, getOldestSnapshot(), oldest_unfinalized_start_csn, unfinalized_count);
}

void TransactionManager::advanceSessionVersionAndRollbackStaleTxns(ZooKeeperNodeVersion new_session_v)
{
    std::vector<MergeTreeTransactionPtr> txns_to_rollback;
    {
        std::lock_guard lock{running_list_mutex};
        session.setVersion(new_session_v);

        /// An unknown-state txn may already be committed (CSN entry created, response lost),
        /// so don't roll it back by session version here. Leave it to
        /// tryFinalizeUnknownStateTransactions, which decides from the loaded CSN.
        std::unordered_set<TIDHash> in_unknown_state;
        for (const auto & [txn, _] : unknown_state_list)
            in_unknown_state.insert(txn->tid.getHash());
        for (const auto & [txn, _] : unknown_state_list_loaded)
            in_unknown_state.insert(txn->tid.getHash());

        for (const auto & [hash, txn] : running_list)
            if (ZooKeeperNodeVersion{txn->tid.session_node_version} < new_session_v && !in_unknown_state.contains(hash))
                txns_to_rollback.push_back(txn);
    }
    for (auto & txn : txns_to_rollback)
        rollbackTransaction(txn);
}

void TransactionManager::runUpdatingThread()
{
    auto component_guard = Coordination::setCurrentComponent("TransactionManager::runUpdatingThread");
    while (true)
    {
        try
        {
            /// Do not wait if we have some transactions to finalize. The wait is bounded, so the
            /// periodic tasks below still run on an idle cluster.
            if (TSA_READ_ONE_THREAD(unknown_state_list_loaded).empty())
                txn_log.waitForUpdate(update_interval_ms);

            if (stop_flag.load())
                return;

            /// One handle per iteration: `getZooKeeper` may swap it from any thread.
            const auto zk = getZooKeeper();
            if (auto new_session_ver = handleReconnection(zk))
                advanceSessionVersionAndRollbackStaleTxns(*new_session_ver);
            /// Log cleanup may have advanced past our `_tail_ptr` while dead.
            if (csn_log_reload_pending)
            {
                publishLoadedSnapshot(txn_log.reloadCSNLogs(zk));
                csn_log_reload_pending = false;
                last_housekeeping_time = {};
            }

            publishLoadedSnapshot(txn_log.loadNewEntries(zk));
            publishLoadedSnapshot(txn_log.checkLogGap(zk));
            tryFinalizeUnknownStateTransactions();

            /// Runs on every replica — durably persist locally-queued TID invalidations.
            session.storePendingInvalidTids(zk);
            settlePendingJobs();
            session.removeForgottenSucceededJobs(zk);
            removeEndedTransactionsJobs();

            /// The rest runs at most once per `update_interval_ms`.
            const auto now = std::chrono::steady_clock::now();
            if (now - last_housekeeping_time < std::chrono::milliseconds(update_interval_ms))
                continue;
            last_housekeeping_time = now;

            session.loadReplicaMap(zk);
            session.loadInvalidTids(zk);
            updateOwnTailPtr(zk);

            /// Only the replica holding the cleanup_lock ephemeral runs dead-replica detection
            /// and log cleanup. If the lease holder dies its session expires, the ephemeral
            /// disappears, and any other replica can claim it on the next iteration.
            bool is_cleanup_owner{false};
            {
                std::lock_guard lock{mutex};
                is_cleanup_owner = cleanup_lock_holder != nullptr || tryAcquireCleanupLock(zk);
            }

            if (is_cleanup_owner)
            {
                session.markDeadReplicas(zk);
                int64_t lease_czxid = 0;
                {
                    std::lock_guard lock{mutex};
                    lease_czxid = cleanup_lock_czxid;
                }
                txn_log.removeOldEntries(zk, cleanupLockPath(), lease_czxid);
                session.evictInvalidTids(zk);

                if (txn_log.stampCleanupDue())
                    txn_log.cleanupOrphanStampZnodes(zk);
            }

            /// On every replica: each one has its own in-memory maps.
            if (txn_log.stampOrphanPruneDue())
                txn_log.pruneInMemoryStampOrphans(zk);

            /// Same, for `tid_to_csn`.
            txn_log.pruneInMemoryEntriesRemovedFromLog(zk);
        }
        catch (const Coordination::Exception &)
        {
            tryLogCurrentException(log);
            /// TODO better backoff
            std::this_thread::sleep_for(std::chrono::milliseconds(1000));
            txn_log.notifyUpdated();
        }
        catch (...)
        {
            tryLogCurrentException(log);
            std::this_thread::sleep_for(std::chrono::milliseconds(1000));
            txn_log.notifyUpdated();
        }
    }
}

void TransactionManager::tryFinalizeUnknownStateTransactions()
{
    /// Test-only: keeps the undetermined state observable; returning, not pausing, leaves `loadEntries` running.
    fiu_do_on(FailPoints::transaction_hold_unknown_state, { return; });

    /// We just recovered connection to [Zoo]Keeper.
    /// Check if transactions in unknown state were actually committed or not and finalize or rollback them.
    UnknownStateList list;
    {
        /// We must be sure that the corresponding CSN entry is loaded from ZK.
        /// Otherwise we may accidentally rollback committed transaction in case of race condition like this:
        ///   - runUpdatingThread: loaded some entries, ready to call tryFinalizeUnknownStateTransactions()
        ///   - commitTransaction: creates CSN entry in the log (txn is committed)
        ///   - [session expires]
        ///   - commitTransaction: catches Coordination::Exception (maybe due to fault injection), appends txn to unknown_state_list
        ///   - runUpdatingThread: calls tryFinalizeUnknownStateTransactions(), fails to find CSN for this txn, rolls it back
        /// So all CSN entries that might exist at the moment of appending txn to unknown_state_list
        /// must be loaded from ZK before we start finalize that txn.
        /// That's why we use two lists here:
        ///    1. At first we put txn into unknown_state_list
        ///    2. We move it to unknown_state_list_loaded when runUpdatingThread done at least one iteration
        ///    3. Then we can safely finalize txns from unknown_state_list_loaded, because all required entries are loaded
        std::lock_guard lock{running_list_mutex};
        std::swap(list, unknown_state_list);
        std::swap(list, unknown_state_list_loaded);
        unknown_state_finalizing = !list.empty();
    }

    SCOPE_EXIT({
        std::lock_guard lock{running_list_mutex};
        unknown_state_finalizing = false;
    });

    for (auto & [txn, state_guard] : list)
    {
        try
        {
            /// CSNs are already loaded here, so a map lookup is enough. Use `lookupCSNInMap`, not
            /// `getCSN`: this runs on `runUpdatingThread`, and `getCSN`'s Keeper fallback on a miss
            /// would be a wasted round-trip from the thread that just loaded the entries.
            CSN csn = (txn->tid.isNonTransactional()
                           ? Tx::NonTransactionalCSN
                           : txn_log.lookupCSNInMap(txn->tid.getHash()));
            if (csn != Tx::UnknownCSN)
            {
                state_guard.release();
                finalizeCommittedTransaction(txn.get(), csn);
            }
            else
            {
                assertTIDIsNotOutdated(txn->tid);
                state_guard = {};
                rollbackTransaction(txn->shared_from_this());
            }
        }
        catch (...)
        {
            /// One bad entry must not lose the tail. Log and requeue so other entries in
            /// this batch still get processed; the next reconnect retries this one.
            tryLogCurrentException(log, fmt::format("Failed to finalize unknown-state txn {}, will retry", txn->tid));
            std::lock_guard lock{running_list_mutex};
            unknown_state_list_loaded.emplace_back(std::move(txn), std::move(state_guard));
        }
    }
}

void TransactionManager::updateTableStampFromTID(Int64 cross_replica_id, const TransactionID & stamp_tid)
{
    /// `EmptyTID` means the discovery fetched ZNONODE — the table has
    /// never had a transactional commit, so there's no stamp to record.
    if (stamp_tid == Tx::EmptyTID)
        return;

    CSN stamp_csn = Tx::UnknownCSN;
    if (stamp_tid == Tx::NonTransactionalTID)
    {
        /// The sentinel value `commitTransaction` writes via the
        /// `CreateIfNotExists(sentinel)` stamp op on first commit. Maps to
        /// `NonTransactionalCSN = 1`, the lowest starting point for the
        /// watermark walk.
        stamp_csn = Tx::NonTransactionalCSN;
    }
    else
    {
        stamp_csn = getCSN(stamp_tid);
        if (stamp_csn == Tx::UnknownCSN)
        {
            /// The CSN log consumer on this replica has not yet seen the
            /// log entry for `stamp_tid`. Skip the update — the next
            /// discovery cycle will retry, and by then `getCSN` should
            /// resolve.
            return;
        }
    }
    updateTableStamp(cross_replica_id, stamp_csn);
}

MergeTreeTransactionPtr TransactionManager::beginTransaction()
{
    ProfileEventTimeIncrement<Microseconds> watch(ProfileEvents::TransactionBeginMicroseconds);
    ProfileEvents::increment(ProfileEvents::TransactionBegins);
    MergeTreeTransactionPtr txn;
    {
        std::lock_guard lock{running_list_mutex};

        /// Under the lock, so `updateOwnTailPtr` cannot move `_tail_ptr` past it before it is
        /// in `snapshots_in_use`.
        const CSN bounded_snapshot = getGlobalWatermark();

        /// `start_csn` must be `latest_snapshot`, not `bounded_snapshot`: `publishLoadedSnapshot`
        /// resets `local_tid_counter` whenever `latest_snapshot` advances. An older `start_csn`
        /// with a reset counter gives a TID that already exists.
        const CSN snapshot_for_tid = txn_log.getLatestSnapshot();
        LocalTID ltid = 1 + local_tid_counter.fetch_add(1);
        /// The bounded snapshot, so log cleanup keeps what this transaction can read. Appending
        /// keeps the list sorted because `getGlobalWatermark` never decreases:
        ///   * `table_affected_csns` receives CSNs in increasing order (checked in `processCSNLogs`);
        ///   * `table_stamp_csns` only grows, through `updateTableStamp`;
        ///   * cleanup only removes entries, so the first blocker can only move forward.
        auto snapshot_lock = snapshots_in_use.insert(snapshots_in_use.end(), bounded_snapshot);
        txn = std::make_shared<MergeTreeTransaction>(
            snapshot_for_tid, ltid, ServerUUID::get(), session.getVersion().toInt64(), snapshot_lock);
        if (bounded_snapshot != snapshot_for_tid)
        {
            txn->setSnapshot(bounded_snapshot);
            ProfileEvents::increment(ProfileEvents::TransactionBeginSnapshotBehindLatest);
        }
        bool inserted = running_list.try_emplace(txn->tid.getHash(), txn).second;
        if (!inserted)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "It's a bug: TID {} {} exists", txn->tid.getHash(), txn->tid);
        CurrentMetrics::add(CurrentMetrics::TransactionsRunning);
    }

    LOG_TEST(log, "Beginning transaction {} ({})", txn->tid, txn->tid.getHash());
    tryWriteEventToSystemLog(log, global_context, TransactionsInfoLogElement::BEGIN, txn->tid);

    return txn;
}

CSN TransactionManager::commitTransaction(const MergeTreeTransactionPtr & txn, bool throw_on_unknown_status, scope_guard * finalizer)
{
    auto component_guard = Coordination::setCurrentComponent("TransactionManager::commitTransaction");
    ProfileEventTimeIncrement<Microseconds> watch(ProfileEvents::TransactionCommitMicroseconds);
    ProfileEvents::increment(ProfileEvents::TransactionCommits);
    Stopwatch allocate_csn_watch;
    /// Some precommit checks, may throw. Sets the transaction to COMMITTING under `commit_gate`,
    /// which makes `isRunning` reject new background operation commits.
    auto state_guard = txn->beforeCommit();

    CSN allocated_csn = Tx::UnknownCSN;
    auto requests = txn->getRequestsOnCommit();
    if (txn->isReadOnly())
    {
        chassert(requests.empty());
        /// Don't need to allocate CSN in ZK for readonly transactions, it's safe to use snapshot/start_csn as "commit" timestamp
        LOG_TEST(log, "Closing readonly transaction {}", txn->tid);
        state_guard.release();
        return finalizeCommittedTransaction(txn.get(), allocated_csn);
    }

    LOG_TEST(log, "Committing transaction {}", txn->dumpDescription());
    /// TODO support batching
    auto current_zookeeper = getZooKeeper();
    /// Jobs with an unknown commit outcome: settle the ones still unknown. A committed job's requests go into
    /// this commit; one that did not commit releases its locks now. On a throw, the failed query rolls back.
    for (const auto & job : txn->getUnresolvedJobs())
    {
        using Outcome = MergeTreeTransaction::UnresolvedJob::Outcome;
        bool committed = job.outcome == Outcome::Committed;
        if (job.outcome == Outcome::Unknown)
        {
            const auto settled = tryInvalidateJob(txn->tid, job.job_id, "merge commit outcome unknown at commit");
            if (settled == TransactionSession::JobOutcome::Unknown)
                throw Exception(ErrorCodes::KEEPER_EXCEPTION,
                    "Transaction {} cannot commit: the outcome of its job {} is unknown", txn->tid, job.job_id);
            committed = settled == TransactionSession::JobOutcome::Succeeded;
            if (!committed)
                releaseNotCommittedJob(*txn, job.job_id);
        }
        if (!committed)
            continue;
        for (const auto & locked : job.locks)
            requests.insert(requests.end(), locked.on_commit.begin(), locked.on_commit.end());
        requests.insert(requests.end(), job.remove_blocking_parts.begin(), job.remove_blocking_parts.end());
    }
    String csn_path_created;
    const Tx::CSNEntryData log_entry{.tid = txn->tid, .replica_id = my_replica_id, .smt = txn->getAffectedSMTTables()};
    try
    {
        Coordination::SimpleFaultInjection fault(fault_probability_before_commit, fault_probability_after_commit, "commit");

        /// Guard against ghost commits: if a peer declared this replica dead and bumped _session,
        /// this check will fail atomically, preventing the stale session from committing.
        requests.push_back(zkutil::makeCheckRequest(session.replicaSessionPath(), static_cast<int32_t>(txn->tid.session_node_version)));
        /// Once this lands a peer's takeover cannot invalidate T; if the takeover came first, this fails.
        session.addSucceededRequests(requests, *current_zookeeper, txn->tid, Tx::MainJobId);

        /// Write this TID to `stamp_csn/<id>` of each affected table in the commit Multi. The first commit
        /// creates the znode, later ones overwrite it. See "Bounded read snapshots" in `TransactionManager.h`.
        for (const auto & at : log_entry.smt)
        {
            const auto path = tableLastCommittedTidPath(at.cross_replica_id);
            requests.push_back(
                zkutil::makeCreateRequest(
                    path,
                    Tx::StampData{.tid = Tx::NonTransactionalTID, .zk_path = at.zk_path}.serialize(),
                    zkutil::CreateMode::Persistent,
                    /*ignore_if_exists=*/true));
            requests.push_back(zkutil::makeSetRequest(path, Tx::StampData{.tid = txn->tid, .zk_path = at.zk_path}.serialize(), -1));

            /// Wake parts discovery: it reads this TID and advances `table_stamp_csns`.
            if (!at.added_part_names.empty() || !at.removed_part_names.empty())
                requests.push_back(zkutil::makeSetRequest(zkutil::joinZooKeeperPath(at.zk_path, "virtual_parts"), "", -1));
        }

        /// CSN log entry — MUST be the last request: `res.back()` below is read
        /// as its CreateResponse to recover the allocated CSN.
        requests.push_back(
            zkutil::makeCreateRequest(txn_log.logPath() + "/csn-", log_entry.serialize(), zkutil::CreateMode::PersistentSequential));

        fiu_do_on(FailPoints::transaction_force_unknown_state_before_commit, {
            /// No CSN entry will be found when the updating thread resolves the lost reply.
            throw Coordination::Exception::fromMessage(
                Coordination::Error::ZOPERATIONTIMEOUT, "Fault injected: forced unknown state before commit");
        });

        /// Commit point
        auto res = current_zookeeper->multi(requests, /* check_session_valid */ true);

        csn_path_created = dynamic_cast<const Coordination::CreateResponse *>(res.back().get())->path_created;

        fiu_do_on(FailPoints::transaction_force_unknown_state_after_commit, {
            /// CSN znode is already created in ZK; simulate the response being lost.
            /// The catch block below will postpone finalization to runUpdatingThread,
            /// reproducing the fault_probability_after_commit code path deterministically.
            throw Coordination::Exception::fromMessage(
                Coordination::Error::ZOPERATIONTIMEOUT, "Fault injected: forced unknown state after commit");
        });
    }
    catch (const Coordination::Exception & e)
    {
        if (!Coordination::isHardwareError(e.code))
        {
            /// A commit request lost a conflict (lock taken over, marker collision, part gone).
            /// Report a clear transaction error instead of the raw Keeper code, then roll back.
            if (e.code == Coordination::Error::ZNODEEXISTS || e.code == Coordination::Error::ZBADVERSION
                || e.code == Coordination::Error::ZNONODE)
            {
                String failed_path;
                if (const auto * multi_ex = dynamic_cast<const zkutil::KeeperMultiException *>(&e))
                    failed_path = multi_ex->getPathForFirstFailedOp();
                LOG_INFO(log, "Transaction {} cannot commit: commit request on path '{}' failed with {}", txn->tid, failed_path, e.code);
                ProfileEvents::increment(ProfileEvents::TransactionCommitConflicts);
                throw Exception(
                    ErrorCodes::SERIALIZATION_ERROR,
                    "Transaction {} cannot commit because a concurrent operation changed a part it modified "
                    "(path '{}', {})",
                    txn->tid,
                    failed_path,
                    e.code);
            }
            throw;
        }

        /// We don't know if transaction has been actually committed or not.
        /// The only thing we can do is to postpone its finalization.
        ProfileEvents::increment(ProfileEvents::TransactionCommitUnknownStatus);
        {
            std::lock_guard lock{running_list_mutex};
            unknown_state_list.emplace_back(txn, std::move(state_guard));
        }
        txn_log.notifyUpdated();
        if (throw_on_unknown_status)
            throw Exception(
                ErrorCodes::UNKNOWN_STATUS_OF_TRANSACTION,
                "Connection lost on attempt to commit transaction {}, will finalize it later: {}",
                txn->tid,
                e.message());

        LOG_INFO(log, "Connection lost on attempt to commit transaction {}, will finalize it later: {}", txn->tid, e.message());
        return Tx::CommittingCSN;
    }

    /// Do not allow exceptions between the commit point and the end of transaction finalization
    /// (otherwise it may get stuck in COMMITTING state holding snapshot).
    NOEXCEPT_SCOPE_STRICT({
        allocated_csn = Tx::deserializeCSN(csn_path_created.substr(txn_log.logPath().size() + 1));
    });
    ProfileEvents::increment(ProfileEvents::TransactionCommitAllocateCSNMicroseconds, allocate_csn_watch.elapsedMicroseconds());
    ProfileEvents::increment(ProfileEvents::TransactionCommitsWithCSN);

    state_guard.release();

    if (finalizer && allocated_csn)
    {
        NOEXCEPT_SCOPE_STRICT({
            txn->setCreationCSNInMemory(allocated_csn);
            *finalizer = [this, txn, allocated_csn]
            {
                auto finalizer_component_guard = Coordination::setCurrentComponent("TransactionManager::commitTransaction");
                finalizeCommittedTransaction(txn.get(), allocated_csn, /*memory_is_ahead=*/true);
            };
        });
        return allocated_csn;
    }

    return finalizeCommittedTransaction(txn.get(), allocated_csn);
}

CSN TransactionManager::commitTransaction(const MergeTreeTransactionPtr & txn, TransactionsWaitCSNMode mode)
{
    CSN csn = commitTransaction(txn, /*throw_on_unknown_status=*/ mode == TransactionsWaitCSNMode::WAIT_COMMIT);
    if (csn != Tx::CommittingCSN)
        return csn;

    /// The connection was lost after the commit request. Wait for the updating thread to learn
    /// the outcome; KILL QUERY or shutdown ends the wait early. It also allows enabling fault injection
    /// (after commit) without breaking tests.
    {
        ProfileEventTimeIncrement<Microseconds> wait_watch(ProfileEvents::TransactionCommitUnknownStatusWaitMicroseconds);
        using StateWaitResult = MergeTreeTransaction::StateWaitResult;
        auto wait_result = txn->waitForCommitOutcome();

        if (wait_result != StateWaitResult::Changed)
            throw Exception(ErrorCodes::UNKNOWN_STATUS_OF_TRANSACTION,
                "Stopped waiting for the status of transaction {} because {}, will finalize it later",
                txn->tid, wait_result == StateWaitResult::ShuttingDown ? "the server is shutting down" : "the query was cancelled");
    }

    if (txn->getState() == MergeTreeTransaction::ROLLED_BACK)
        throw Exception(ErrorCodes::INVALID_TRANSACTION, "Transaction {} was rolled back", txn->tid);
    if (txn->getState() != MergeTreeTransaction::COMMITTED)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Transaction {} has invalid state {}", txn->tid, txn->getState());

    return txn->getCSN();
}

void TransactionManager::waitForCSN(CSN csn, TransactionsWaitCSNMode mode, UInt64 timeout_ms) const
{
    if (mode != TransactionsWaitCSNMode::WAIT_VISIBLE)
        return;
    if (!waitForWatermark(csn, timeout_ms))
        throw Exception(ErrorCodes::TIMEOUT_EXCEEDED,
            "The transaction is committed with CSN {}, but it did not become visible on this replica within {} ms "
            "(see `wait_changes_become_visible_timeout_ms`)", csn, timeout_ms);
}

CSN TransactionManager::finalizeCommittedTransaction(MergeTreeTransaction * txn, CSN allocated_csn, bool memory_is_ahead) noexcept
{
    ProfileEventTimeIncrement<Microseconds> watch(ProfileEvents::TransactionCommitAfterCSNMicroseconds);
    LockMemoryExceptionInThread memory_tracker_lock(VariableContext::Global);
    auto blocker = CannotAllocateThreadFaultInjector::blockFaultInjections();
    ThreadStatus::QueryCancellationBlocker cancellation_blocker;
    chassert(!allocated_csn == txn->isReadOnly());
    if (allocated_csn)
    {
        LOG_INFO(log, "Transaction {} committed with CSN={}", txn->tid, allocated_csn);
        txn_log.rememberCommittedCSN(txn->tid.getHash(), allocated_csn);
        rememberEndedTransaction(txn->tid, allocated_csn, txn->getLastJobId());
        tryWriteEventToSystemLog(log, global_context, TransactionsInfoLogElement::COMMIT, txn->tid, allocated_csn);
    }
    else
    {
        /// Transaction was readonly
        allocated_csn = txn->snapshot;
        tryWriteEventToSystemLog(log, global_context, TransactionsInfoLogElement::COMMIT, txn->tid, allocated_csn);
    }

    /// Write allocated CSN so we can later clean up the log in ZK.
    txn->afterCommit(allocated_csn, memory_is_ahead);

    {
        /// Finally we can remove transaction from the list and release the snapshot
        std::lock_guard lock{running_list_mutex};
        snapshots_in_use.erase(txn->snapshot_in_use_it);
        bool removed = running_list.erase(txn->tid.getHash());
        if (!removed)
        {
            LOG_ERROR(log, "It's a bug: TID {} {} doesn't exist", txn->tid.getHash(), txn->tid);
            abort();
        }
        CurrentMetrics::sub(CurrentMetrics::TransactionsRunning);
    }

    txn->afterFinalize();
    ProfileEvents::increment(ProfileEvents::TransactionsCommitted);
    return allocated_csn;
}

void TransactionManager::rollbackTransaction(const MergeTreeTransactionPtr & txn, bool already_claimed) noexcept
{
    auto component_guard = Coordination::setCurrentComponent("TransactionManager::rollbackTransaction");
    LockMemoryExceptionInThread memory_tracker_lock(VariableContext::Global);
    ThreadStatus::QueryCancellationBlocker cancellation_blocker;
    /// During unwinding from a destructor, the in-flight exception is not handled yet, so its code is unknown.
    LOG_TRACE(log, "Rolling back transaction {}{}", txn->tid,
              !std::uncaught_exceptions() ? ""
              : std::current_exception() ? fmt::format(" due to uncaught exception (code: {})", getCurrentExceptionCode())
                                         : " due to uncaught exception");

    const auto rollback_result = txn->rollback(already_claimed);
    if (rollback_result == MergeTreeTransaction::RollbackResult::NotNeeded)
    {
        /// Transaction was cancelled or committed concurrently
        chassert(txn->csn != Tx::UnknownCSN);
        return;
    }
    /// If `rollback()` failed to restore a previously-removed part, it
    /// aborted the server inside the catch — control does not reach here.
    /// See the comment in `MergeTreeTransaction::rollback` for why.

    /// Invalidate this TID once for the whole rollback: on a `rollback()` failure, a
    /// requests-on-rollback failure, or untracked changes (`markUntrackedChanges`),
    /// `invalidateTID` (below) records the TID durably so every
    /// replica resolves it to `RolledBackCSN` and reclaims its orphan locks/parts — without a
    /// replica-wide `_session` bump that would also roll back unrelated concurrent transactions.
    bool needs_tid_invalidation
        = rollback_result == MergeTreeTransaction::RollbackResult::Failed || txn->hasUntrackedChanges();

    /// Test hook: simulate a failed-cleanup rollback so tests can drive the TID-invalidation path
    /// deterministically without a real Keeper fault.
    fiu_do_on(FailPoints::smt_force_txn_rollback_invalidation, { needs_tid_invalidation = true; });

    {
        auto requests = txn->getRequestsOnRollback();
        if (!requests.empty())
        {
            /// This function is `noexcept`; a Keeper error must not escape and terminate the
            /// server. On any failure, invalidate the TID so peers reclaim orphan
            /// `<part>/removal_lock` znodes via `isJobValid`.
            try
            {
                Coordination::Responses responses;
                auto code = getZooKeeper()->tryMulti(requests, responses);
                if (code == Coordination::Error::ZOK)
                {
                    LOG_INFO(log, "Processed requests on rollback {}", requests.size());
                }
                else
                {
                    /// Only user errors reach here; hardware errors throw and are caught below.
                    zkutil::KeeperMultiException exception(code, requests, responses);
                    LOG_WARNING(
                        log,
                        "Failed to process requests on rollback {} because of {} on path {}",
                        requests.size(),
                        Coordination::toString(code),
                        exception.getPathForFirstFailedOp());
                    needs_tid_invalidation = true;
                }
            }
            catch (...)
            {
                tryLogCurrentException(log, "Failed to process requests on rollback");
                needs_tid_invalidation = true;
            }
        }
    }

    if (needs_tid_invalidation)
        invalidateTID(txn->tid, "rollback cleanup failed");
    /// Only a job writes a `succeeded_jobs` record of a rolled-back transaction.
    if (txn->hasJobs())
        rememberEndedTransaction(txn->tid, Tx::RolledBackCSN, txn->getLastJobId());

    {
        std::lock_guard lock{running_list_mutex};
        bool removed = running_list.erase(txn->tid.getHash());
        if (!removed)
        {
            LOG_FATAL(log, "Transaction {} not found in running_list during rollback; aborting", txn->tid);
            abort();
        }
        CurrentMetrics::sub(CurrentMetrics::TransactionsRunning);
        snapshots_in_use.erase(txn->snapshot_in_use_it);
    }

    tryWriteEventToSystemLog(log, global_context, TransactionsInfoLogElement::ROLLBACK, txn->tid);
    txn->afterFinalize();
    ProfileEvents::increment(ProfileEvents::TransactionsRolledBack);
}

MergeTreeTransactionPtr TransactionManager::tryGetRunningTransaction(const TIDHash & tid)
{
    std::lock_guard lock{running_list_mutex};
    auto it = running_list.find(tid);
    if (it == running_list.end())
        return NO_TRANSACTION_PTR;
    return it->second;
}

std::vector<MergeTreeTransactionPtr> TransactionManager::getLocalRunningTransactions() const
{
    std::vector<MergeTreeTransactionPtr> result;
    std::lock_guard lock{running_list_mutex};
    result.reserve(running_list.size());
    for (const auto & [hash, txn] : running_list)
        if (txn->tid.host_id == my_replica_id && txn->getState() == MergeTreeTransaction::RUNNING)
            result.push_back(txn);
    return result;
}

CSN TransactionManager::tryResolveCSN(const TransactionID & tid) const
{
    if (const CSN csn = getCSN(tid))
        return csn;

    if (!isTIDInvalid(tid))
        return Tx::UnknownCSN;

    /// Re-read: the transaction may have committed just before `isTIDInvalid`.
    if (const CSN csn = getCSN(tid))
        return csn;

    return Tx::RolledBackCSN;
}

TransactionSession::JobOutcome TransactionManager::tryInvalidateJob(const TransactionID & tid, JobId job_id, const String & reason) noexcept
{
    try
    {
        return session.tryInvalidateJob(getZooKeeper(), tid, job_id, reason);
    }
    catch (...)
    {
        tryLogCurrentException(log, fmt::format("Cannot settle TID {} (job {}): no Keeper session", tid, job_id));
        return TransactionSession::JobOutcome::Unknown;
    }
}

void TransactionManager::releaseNotCommittedJob(MergeTreeTransaction & txn, JobId job_id) noexcept
{
    try
    {
        const auto keeper = getZooKeeper();
        for (const auto & release : txn.setJobNotCommitted(job_id))
        {
            Coordination::Responses responses;
            const auto code = keeper->tryMulti(release, responses);
            /// Taken over or gone since: not ours to release.
            if (code != Coordination::Error::ZOK && code != Coordination::Error::ZBADVERSION && code != Coordination::Error::ZNONODE)
                LOG_WARNING(log, "Failed to release a lock of TID {} (job {}): {}", txn.tid, job_id, code);
        }
    }
    catch (...)
    {
        /// The job is invalid, so peers reclaim what is left.
        tryLogCurrentException(log, fmt::format("Failed to release the locks of TID {} (job {})", txn.tid, job_id));
    }
}

void TransactionManager::rememberEndedTransaction(const TransactionID & tid, CSN csn, JobId last_job_id) noexcept
{
    try
    {
        std::lock_guard lock{ended_transactions_mutex};
        ended_transactions.push_back({tid, csn, last_job_id});
    }
    catch (...)
    {
        /// The session rule in `evictInvalidTids` removes its records later.
        tryLogCurrentException(log, fmt::format("Failed to remember ended transaction {}", tid));
    }
}

void TransactionManager::removeEndedTransactionsJobs()
{
    const CSN oldest_log_csn = txn_log.getOldestLogEntryCSN();
    std::vector<EndedTransaction> ready;
    {
        std::lock_guard lock{ended_transactions_mutex};
        /// Rolled back: nothing reads its records. Committed: once its `/log` entry is trimmed, so its
        /// parts are stamped and a late invalidation cannot turn it into rolled back.
        auto is_ready = [&](const EndedTransaction & ended)
        { return ended.csn == Tx::RolledBackCSN || (oldest_log_csn != Tx::UnknownCSN && ended.csn < oldest_log_csn); };
        auto first_ready = std::stable_partition(ended_transactions.begin(), ended_transactions.end(),
            [&](const EndedTransaction & ended) { return !is_ready(ended); });
        ready.assign(std::make_move_iterator(first_ready), std::make_move_iterator(ended_transactions.end()));
        ended_transactions.erase(first_ready, ended_transactions.end());
    }
    if (ready.empty())
        return;

    std::vector<EndedTransaction> failed;
    try
    {
        const auto keeper = getZooKeeper();
        /// A failed batch is retried on the next pass.
        Coordination::Requests ops;
        std::vector<EndedTransaction> batch;
        auto flush = [&]
        {
            if (ops.empty())
                return;
            Coordination::Responses responses;
            const auto code = keeper->tryMulti(ops, responses);
            LOG_DEBUG(log, "Removing succeeded_jobs records of {} ended transactions ({} ops), first TID {}: {}",
                batch.size(), ops.size(), batch.front().tid, code);
            if (code != Coordination::Error::ZOK)
                failed.insert(failed.end(), batch.begin(), batch.end());
            ops.clear();
            batch.clear();
        };
        for (const auto & ended : ready)
        {
            const size_t records = ended.last_job_id + 1;
            if (!ops.empty() && ops.size() + records > SUCCEEDED_JOBS_REMOVE_BATCH_SIZE)
                flush();
            /// A job that did not commit has no record: `try_remove` skips it.
            for (JobId job_id = Tx::MainJobId; job_id <= ended.last_job_id; ++job_id)
                ops.push_back(zkutil::makeRemoveRequest(session.getSucceededJobRecordPath(ended.tid, job_id), -1, /*try_remove=*/true));
            batch.push_back(ended);
        }
        flush();
    }
    catch (...)
    {
        tryLogCurrentException(log, "Failed to remove succeeded_jobs records of ended transactions");
        failed = std::move(ready);
    }

    if (!failed.empty())
    {
        std::lock_guard lock{ended_transactions_mutex};
        ended_transactions.insert(ended_transactions.end(), std::make_move_iterator(failed.begin()), std::make_move_iterator(failed.end()));
    }
}

void TransactionManager::settleJobLater(const MergeTreeTransactionPtr & txn, JobId job_id)
{
    std::lock_guard lock{pending_job_settles_mutex};
    pending_job_settles.push_back({txn, txn->tid, job_id});
}

void TransactionManager::settlePendingJobs()
{
    std::vector<PendingJobSettle> pending;
    {
        std::lock_guard lock{pending_job_settles_mutex};
        pending.swap(pending_job_settles);
    }
    std::vector<PendingJobSettle> still_unknown;
    for (auto & entry : pending)
    {
        /// A committing transaction settles its jobs itself; an ended one needs nothing.
        const auto txn = entry.txn.lock();
        if (!txn || txn->getState() != MergeTreeTransaction::RUNNING)
            continue;
        switch (tryInvalidateJob(entry.tid, entry.job_id, "merge commit outcome unknown"))
        {
            case TransactionSession::JobOutcome::Succeeded:
                txn->setJobCommitted(entry.job_id);
                break;
            case TransactionSession::JobOutcome::Invalidated:
                releaseNotCommittedJob(*txn, entry.job_id);
                break;
            case TransactionSession::JobOutcome::Unknown:
                still_unknown.push_back(std::move(entry));
                break;
        }
    }
    std::lock_guard lock{pending_job_settles_mutex};
    pending_job_settles.insert(
        pending_job_settles.end(), std::make_move_iterator(still_unknown.begin()), std::make_move_iterator(still_unknown.end()));
}

TransactionID TransactionManager::getMyNonTransactionalTID() const
{
    /// Each call mints a unique non-transactional TID. Callers allocate one per operation and
    /// reuse it across lock-acquire, removal stamp, lock-release, and marker (do NOT call this
    /// twice within one operation and expect the same value).
    return TransactionID{
        Tx::NonTransactionalCSN,
        non_transactional_local_tid_counter.fetch_add(1),
        my_replica_id,
        session.getVersion().toInt64(),
    };
}

TransactionID TransactionManager::getMyNonTransactionalTID(bool transactions_enabled)
{
    /// Mirrors the pattern used in `getCSN`: avoid creating the singleton when the
    /// caller's table has transactions disabled. The sentinel carries no host or
    /// session info — peers cannot reclaim a lock stamped with it after our death,
    /// but tx-disabled tables don't take session-tracked locks in the first place.
    if (transactions_enabled)
        return instance().getMyNonTransactionalTID();
    return Tx::NonTransactionalTID;
}

CSN TransactionManager::getCSN(const TransactionID & tid, bool memory_only)
{
    /// Avoid creation of the instance if transactions are not actually involved.
    /// `isNonTransactional()` covers both the sentinel `Tx::NonTransactionalTID` and a
    /// host-identified non-tx TID (`getMyNonTransactionalTID`).
    if (tid.isNonTransactional())
        return Tx::NonTransactionalCSN;
    return instance().getCSNImpl(tid, memory_only);
}

CSN TransactionManager::getCSNWithSnapshot(const TransactionID & tid, CSN snapshot_version)
{
    if (tid.isNonTransactional())
        return Tx::NonTransactionalCSN;

    auto & manager = instance();
    /// Read before the map lookup in `getCSNImpl`. Read after it, `runUpdatingThread` could add `tid` to `tid_to_csn` and
    /// advance `latest_snapshot` in between, and a commit at or below `snapshot_version` would be answered as unknown.
    const CSN latest_snapshot = manager.txn_log.getLatestSnapshot();
    /// `tid_to_csn` has every commit at or below `latest_snapshot` that is still in the log, so on a miss `tid` has no CSN
    /// at or below `snapshot_version`. A commit the cleanup removed from the log is unknown to the Keeper read as well.
    return manager.getCSNImpl(tid, /*memory_only=*/ snapshot_version <= latest_snapshot);
}

CSN TransactionManager::getCSNImpl(const TransactionID & tid, bool memory_only)
{
    const TIDHash tid_hash = tid.getHash();

    /// Fast path: in-memory map already has the CSN (entries at or below `latest_snapshot`).
    if (CSN csn = txn_log.lookupCSNInMap(tid_hash); csn != Tx::UnknownCSN)
        return csn;

    /// Already resolved by an earlier gap read. A CSN never changes, so this is safe to reuse.
    if (CSN csn = txn_log.lookupGapCSN(tid_hash); csn != Tx::UnknownCSN)
        return csn;

    /// Invalidated TID — report it as rolled back. Checked after the committed lookups above,
    /// because a TID is never both committed and invalidated.
    if (session.isInvalidated(tid_hash))
        return Tx::RolledBackCSN;

    /// Our own running transaction has no CSN yet. No need to read Keeper.
    if (tid.host_id == my_replica_id && ZooKeeperNodeVersion{tid.session_node_version} == session.getVersion())
    {
        std::lock_guard lock{running_list_mutex};
        auto it = running_list.find(tid_hash);
        if (it != running_list.end() && it->second->csn.load() == Tx::UnknownCSN)
            return Tx::UnknownCSN;
    }

    /// Also our own commit in flight (`CommittingCSN`).
    if (memory_only)
        return Tx::UnknownCSN;

    /// Miss in both. Read the TID from the Keeper `/log` tail instead of calling `sync()`:
    /// `sync()` waits for `runUpdatingThread`, which may itself be waiting for a data-parts
    /// lock the caller holds — the deadlock we are avoiding. A returned UnknownCSN is
    /// authoritative (the TID is not in the log up to the tip we read).
    if (CSN csn = txn_log.resolveGapCSNFromKeeper([this] { return getZooKeeper(); }, tid_hash); csn != Tx::UnknownCSN)
        return csn;

    /// While we read the gap, `runUpdatingThread` may have absorbed the entry into `tid_to_csn`
    /// and advanced `latest_snapshot` past it, so the gap no longer covers it. Re-check the map
    /// before concluding "unknown": any CSN at or below `latest_snapshot` is resolvable
    /// via `lookupCSNInMap` (`tid_to_csn`).
    if (CSN csn = txn_log.lookupCSNInMap(tid_hash); csn != Tx::UnknownCSN)
        return csn;

    /// Host-self rule. For a TID we minted on our current session, look it up directly.
    /// Note the gap read above can be stale: a concurrent commit may have created the
    /// `csn-*` znode and finalized the txn right after it ran.
    if (tid.host_id == my_replica_id && ZooKeeperNodeVersion{tid.session_node_version} == session.getVersion())
    {
        {
            std::lock_guard lock{running_list_mutex};
            auto it = running_list.find(tid_hash);
            if (it != running_list.end())
            {
                /// A committing txn holds `CommittingCSN` until its real CSN is durable. Don't
                /// leak that sentinel: only a real CSN or `RolledBackCSN` (both above
                /// `MaxReservedCSN`) is resolved; anything else means "not resolved yet".
                CSN csn = it->second->csn.load();
                return csn > Tx::MaxReservedCSN ? csn : Tx::UnknownCSN;
            }
        }

        /// Gone from `running_list`: committed-and-finalized or rolled back. The commit writes the
        /// `csn-*` znode before erasing the txn under `running_list_mutex`, so if our miss is real
        /// the znode is durable now. Re-read Keeper (outside the mutex) to tell the two apart.
        if (CSN csn = txn_log.resolveGapCSNFromKeeper([this] { return getZooKeeper(); }, tid_hash); csn != Tx::UnknownCSN)
            return csn;
        if (CSN csn = txn_log.lookupCSNInMap(tid_hash); csn != Tx::UnknownCSN)
            return csn;
        return Tx::RolledBackCSN;
    }

    return Tx::UnknownCSN;
}

void TransactionManager::assertTIDIsNotOutdated(const TransactionID & tid)
{
    /// `isNonTransactional()` covers both the sentinel `Tx::NonTransactionalTID` and a
    /// host-identified non-tx TID (`getMyNonTransactionalTID`); neither is logged so neither
    /// can be outdated.
    if (tid.isNonTransactional())
        return;

    /// Ensure that we are not trying to get CSN for TID that was already removed from the log.
    /// Use global_tail_ptr (min across all live replicas) as the safe truncation boundary.
    CSN tail = instance().txn_log.getGlobalTailPtr();
    if (tail == Tx::UnknownCSN || tail <= tid.start_csn)
        return;

    throw Exception(ErrorCodes::LOGICAL_ERROR, "Trying to get CSN for too old TID {}, current tail_ptr is {}, probably it's a bug", tid, tail);
}

bool TransactionManager::hasUnknownStateTransactions() const
{
    std::lock_guard lock{running_list_mutex};
    return !unknown_state_list.empty() || !unknown_state_list_loaded.empty() || unknown_state_finalizing;
}

CSN TransactionManager::getOldestSnapshot() const
{
    std::lock_guard lock{running_list_mutex};
    if (snapshots_in_use.empty())
        return getGlobalWatermark();
    chassert(running_list.size() == snapshots_in_use.size());
    /// `beginTransaction` appends, and the list stays sorted only because the watermark never decreases.
    chassert(std::is_sorted(snapshots_in_use.begin(), snapshots_in_use.end()));
    return snapshots_in_use.front();
}

bool TransactionManager::isSnapshotRangeUnused(CSN begin, CSN end) const
{
    /// Same lock as `beginTransaction` and `setTransactionSnapshot`: no snapshot below `end` appears meanwhile.
    std::lock_guard lock{running_list_mutex};
    if (end > getGlobalWatermark())
        return false;
    /// The current snapshot, not the pin from begin: `SET TRANSACTION SNAPSHOT` moves it.
    for (const auto & [_, txn] : running_list)
    {
        const CSN snapshot = txn->getSnapshot();
        if (begin <= snapshot && snapshot < end)
            return false;
    }
    return true;
}

void TransactionManager::setTransactionSnapshot(MergeTreeTransaction & txn, CSN snapshot) const
{
    std::lock_guard lock{running_list_mutex};
    if (snapshot > Tx::MaxReservedCSN)
    {
        const CSN watermark = getGlobalWatermark();
        if (snapshot < watermark)
            throw Exception(ErrorCodes::INVALID_TRANSACTION, "Cannot set snapshot {} below the watermark {}", snapshot, watermark);
    }
    txn.setSnapshot(snapshot);
}

TransactionManager::TransactionsList TransactionManager::getTransactionsList() const
{
    std::lock_guard lock{running_list_mutex};
    return running_list;
}


void TransactionManager::increaseAsyncTablesLoadingJobNumber()
{
    async_tables_loading_job_number.fetch_add(1);
}
void TransactionManager::decreaseAsyncTablesLoadingJobNumber()
{
    async_tables_loading_job_number.fetch_sub(1);
}
Int64 TransactionManager::asyncTablesLoadingJobNumber()
{
    return async_tables_loading_job_number.load();
}

void TransactionManager::allowTransactions()
{
    transactions_allowed.store(true);
}
bool TransactionManager::areTransactionsAllowed()
{
    return transactions_allowed.load();
}
}
