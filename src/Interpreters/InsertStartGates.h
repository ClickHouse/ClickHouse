#pragma once

#include <Interpreters/StorageIDMaybeEmpty.h>
#include <base/types.h>

#include <algorithm>
#include <exception>
#include <functional>
#include <memory>
#include <mutex>
#include <type_traits>
#include <unordered_map>
#include <unordered_set>
#include <vector>

namespace DB
{

/// One gate per destination table of an INSERT query, shared by all the sinks that write into that
/// table on behalf of the query. With `max_insert_threads` greater than one the query writes through
/// several sinks running in parallel, and their `onStart` calls are not ordered with respect to each
/// other's writes. See `SinkToStorage::runPreWriteCheck`.
///
/// The gate remembers the outcome of the check, including a failure: the first sink to arrive runs the
/// checks of all the sinks holding the gate while the others wait, and every one of them observes that
/// same outcome. Rerunning the check after
/// a failure - what `std::call_once` does - would not be equivalent, because the check looks at mutable
/// state (the parts of the destination table), so a concurrent merge or cleanup could let one sink of
/// the query be rejected while another one, running the check a moment later, proceeds.
class InsertStartGate
{
public:
    /// The outcome of a deferred check. A sink that forwards the write through a nested INSERT (`AliasSink`,
    /// `BufferSink`, `TimeSeriesSink`, and `DistributedSink` for its local shards) creates the real sinks of
    /// the target table and of its dependent views only during the execution - possibly after the decision
    /// has been made - so their checks could not take part in it (see `addCheck`). Instead, the forwarding
    /// sink registers the checks of the tables behind it while the
    /// pipeline is being built, as deferred checks. They run together with the other checks, before anything
    /// is written, but their failure does not reject the query on its own: it is stored here, and the
    /// forwarding sink rethrows it before it actually writes through the nested INSERT. A `Buffer` may only
    /// keep the rows in memory, in which case the limits of its destination must not reject the query.
    struct DeferredOutcome
    {
        std::exception_ptr exception;
    };

    /// The query-level limits a `Too many parts` check depends on: the table-level ones are the same for every
    /// check of one table. See `Check::limits`.
    struct TooManyPartsLimits
    {
        UInt64 parts_to_throw_insert = 0;
        UInt64 dead_blobs_to_throw_insert = 0;

        bool operator==(const TooManyPartsLimits &) const = default;
    };

    /// The pre-write check of one sink. `key` identifies the context the check runs with: the checks of
    /// the parallel sinks of one stream are the same and are run only once. `check` must not keep the
    /// sink alive - the gate may outlive it, see `addCheck`.
    struct Check
    {
        std::weak_ptr<const void> key;
        std::function<void()> check;
        /// Set for the check of a write that is hidden behind a forwarding sink, see `DeferredOutcome`.
        std::shared_ptr<DeferredOutcome> deferred;
        /// For a deferred check: the forwarding storage whose sink enforces it. The sinks of a nested INSERT
        /// register the deferred checks of a forwarding storage behind them (a `Buffer` behind an `Alias`)
        /// once more, but possibly after the decision has been made, see `addCheck`.
        /// For an isolated check: the materialized view whose branch it belongs to. The sink of a view hidden
        /// behind a forwarding sink is created by a nested INSERT, possibly after the decision has been made,
        /// so its check is registered in advance, and the late sink observes the outcome of that check.
        std::weak_ptr<const void> enforced_by;
        /// Set for the check of a sink whose errors are ignored - a materialized view branch under
        /// `materialized_views_ignore_errors`. Its failure is stored here and rethrown only by that sink:
        /// the rejection of an ignored branch must not reject a sibling branch writing into the same table
        /// with different limits. Not set together with `deferred`.
        std::shared_ptr<DeferredOutcome> isolated;
        /// For a deferred check: whether it is enforced by a sink that is created later, by a nested INSERT -
        /// the `BufferSink` of a `Buffer` or the `DistributedSink` of a `Distributed` table further down the forwarding
        /// chain (the latter only when it writes into a local shard) - rather than by the forwarding sink
        /// that registered it. Only the outcome of such a check is handed to a deferred check that is registered
        /// after the decision (see `addCheck`). A check behind a `Buffer` runs with the context of the buffer's
        /// destination write (and of the views behind it), whichever branch of the query has reached the buffer,
        /// so its outcome is the outcome of the late check as well. The checks enforced by the forwarding sink
        /// that registered them run with the context of its branch, and the same forwarding storage may be
        /// reached by several branches with different `SQL SECURITY` contexts, so their outcome is not handed
        /// to a check of another branch: the forwarding sink enforces it before the nested INSERT starts anyway.
        bool enforced_later = false;
        /// For an isolated check: the effective limits it runs with (see `MergeTreeData::getTooManyPartsLimits`).
        /// The same hidden view may be reached by several branches of the query whose contexts carry different
        /// limits (e.g. through views with different `SQL SECURITY DEFINER` profiles in front of it, while the
        /// view itself preserves the incoming settings), so the view alone does not identify the branch. The
        /// checks of one table with the same limits have the same outcome in one decision, so a late sink observes
        /// the outcome of the check registered in advance for its view with its own limits.
        TooManyPartsLimits limits;
    };

    /// `InsertStartGates::get` moves the checks of a merged gate without allocating, so it cannot fail half way.
    static_assert(std::is_nothrow_move_constructible_v<Check>);

private:
    /// An isolated check with an owner (`Check::enforced_by`), its limits and its outcome, see `decided_isolated`
    /// and `isolated_observers`.
    struct DecidedIsolatedCheck
    {
        std::weak_ptr<const void> view;
        TooManyPartsLimits limits;
        std::shared_ptr<DeferredOutcome> outcome;
    };

    static_assert(std::is_nothrow_move_constructible_v<DecidedIsolatedCheck>);

public:

    /// Registers the pre-write check of a sink holding the gate. The sinks get their gates while the
    /// pipeline is being built, before any of them writes, and the first sink to start runs the checks of
    /// all of them. The sinks writing into one table do not necessarily run the same check: the limits
    /// come from the context of the sink, and the branches of different materialized views, or a write
    /// through a `Buffer`, may run with different settings. The decision must not depend on which sink
    /// happens to start first, so a sink with stricter limits rejects the query even if a sink with
    /// looser ones has started before it.
    ///
    /// A check registered after the decision has been made - by a sink created during the execution, in
    /// a nested `INSERT` - is not run: the query may already have written into the table, and running the
    /// check now would count those parts. The sink observes the decision that has been made. A deferred
    /// check observes the outcome of the deferred checks of the same forwarding storage that took part in
    /// the decision: the outer sink registers them on behalf of a `Buffer` behind it while the pipeline is
    /// being built, but leaves their enforcement to the `BufferSink` of the nested INSERT, which writes
    /// into the destination only when the buffer is flushed (see `registerHiddenPreWriteChecks`).
    ///
    /// `forwarded` is set when the check arrives through a gate that has been merged into this one: it is
    /// a check of a sink of a query whose decision was pending, see `lent_from`.
    void addCheck(Check check, bool forwarded = false)
    {
        /// The sinks of the group write observe the decision that was lent to it, see `lent_from`.
        if (lent_from && !forwarded)
        {
            /// An isolated check of a sink of the group write - of a view branch whose errors are ignored - observes
            /// the borrowed decision too, but the same view may also have a check among the merged checks of the
            /// pending participants, whose rows this sink writes out. That check runs in the decision of this gate
            /// and its failure is stored only in the outcome of the participant, so the sink additionally observes
            /// it: otherwise it would write the rows of a participant its own check has rejected.
            const bool observes_pending = check.isolated && !check.enforced_by.expired();
            DecidedIsolatedCheck observer;
            if (observes_pending)
                observer = {check.enforced_by, check.limits, check.isolated};

            lent_from->addCheck(std::move(check));

            if (observes_pending)
                observePendingIsolatedChecks(std::move(observer));
            return;
        }

        std::unique_lock lock(mutex);

        if (forward_to)
        {
            auto target = forward_to;
            lock.unlock();
            /// A check made directly on a lent gate keeps observing the decision lent to it.
            target->addCheck(std::move(check), forwarded || !lent_from);
            return;
        }

        if (done)
        {
            if (check.deferred && !check.enforced_by.expired())
            {
                for (const auto & [enforced_by, outcome] : failed_deferred_enforced_later)
                {
                    if (sameOwner(enforced_by, check.enforced_by))
                    {
                        check.deferred->exception = outcome->exception;
                        break;
                    }
                }
            }
            else if (check.isolated && !check.enforced_by.expired())
            {
                /// The outcome of the check registered in advance for the same view with the same limits. If there is
                /// none - the branch of the late sink was not foreseen - the view does not write if any check of the
                /// view failed: rejecting a view whose errors are ignored only loses the rows of that view, while
                /// accepting it could write past the limits of a stricter branch.
                const DecidedIsolatedCheck * same_limits = nullptr;
                const DecidedIsolatedCheck * any_failed = nullptr;
                for (const auto & decided : decided_isolated)
                {
                    if (!sameOwner(decided.view, check.enforced_by))
                        continue;
                    if (decided.limits == check.limits)
                    {
                        same_limits = &decided;
                        break;
                    }
                    if (!any_failed && decided.outcome->exception)
                        any_failed = &decided;
                }
                if (const auto * source = same_limits ? same_limits : any_failed)
                    check.isolated->exception = source->outcome->exception;
            }
            return;
        }

        /// A deferred or an isolated check is never deduplicated: its sink waits for its own outcome.
        if (!check.deferred && !check.isolated)
            for (const auto & existing : checks)
                if (!existing.deferred && !existing.isolated
                    && !existing.key.owner_before(check.key) && !check.key.owner_before(existing.key))
                    return;

        checks.push_back(std::move(check));
    }

    /// `forwarded` is set when the gate is run through a gate that has been merged into it, i.e. by a sink
    /// of a participant of a group write rather than by a sink of the group write itself, see `lent_from`.
    void run(bool forwarded = false)
    {
        std::unique_lock lock(mutex);

        /// The gate was merged into another one by a group write before any sink ran the check through it,
        /// see `InsertStartGates::get`. The decision is made (or has been made) by that gate. The lock of this
        /// gate is released first, so that no thread ever holds the locks of two gates while running a check.
        if (forward_to)
        {
            auto target = forward_to;
            lock.unlock();
            target->run(/* forwarded= */ true);

            /// A lent gate of a group write merged into another gate by a later group write before the decision
            /// was made: the sinks of this group write reach the decision as forwarded participants, so they are
            /// not rejected by `lent_flush_exception` of the gate that decides - which is set for the storage
            /// that later group write flushes, if at all. Its checks still include the merged deferred checks of
            /// the pending participants, so a failure of one that is enforced by the storage this group write
            /// flushes rejects it, as it would have if the gate had not been merged.
            if (!forwarded && lent_from && !lent_to_flush_of.expired())
                target->rethrowFailedDeferredCheckOf(lent_to_flush_of);
            return;
        }

        if (!done)
        {
            /// Reserved before the checks run, so that recording a failure below cannot throw.
            size_t num_deferred = 0;
            size_t num_deferred_enforced_later = 0;
            size_t num_isolated = 0;
            for (const auto & check : checks)
            {
                num_deferred += check.deferred != nullptr;
                num_deferred_enforced_later += check.deferred && check.enforced_later;
                num_isolated += check.isolated != nullptr;
            }
            failed_deferred.reserve(num_deferred);
            failed_deferred_enforced_later.reserve(num_deferred_enforced_later);
            decided_isolated.reserve(decided_isolated.size() + num_isolated);

            try
            {
                for (const auto & check : checks)
                {
                    if (!check.deferred && !check.isolated)
                    {
                        check.check();
                        continue;
                    }

                    /// Recorded before the check runs: its outcome is filled in below if it fails.
                    if (check.isolated && !check.enforced_by.expired())
                        decided_isolated.push_back({check.enforced_by, check.limits, check.isolated});

                    try
                    {
                        check.check();
                    }
                    catch (...)
                    {
                        if (check.deferred)
                        {
                            check.deferred->exception = std::current_exception();
                            failed_deferred.emplace_back(check.enforced_by, check.deferred);
                            if (check.enforced_later)
                                failed_deferred_enforced_later.emplace_back(check.enforced_by, check.deferred);
                            /// A deferred check of a pending participant, enforced by the `Buffer` this group
                            /// write flushes: there is no `BufferSink` left to enforce it - it is this flush that
                            /// writes the rows into the destination - so it rejects the flush.
                            if (lent_from && !lent_to_flush_of.expired() && sameOwner(check.enforced_by, lent_to_flush_of)
                                && !lent_flush_exception)
                                lent_flush_exception = check.deferred->exception;
                        }
                        else
                        {
                            check.isolated->exception = std::current_exception();
                        }
                    }
                }
            }
            catch (...)
            {
                exception = std::current_exception();
            }

            for (const auto & observer : isolated_observers)
                rejectIsolatedObserver(observer);
            isolated_observers.clear();

            done = true;
            checks.clear();
        }

        if (exception)
            std::rethrow_exception(exception);

        /// Only the sinks of the group write are rejected: the sinks of the participants observe the outcome
        /// of their own checks, as they would have without the group write.
        if (!forwarded && lent_flush_exception)
            std::rethrow_exception(lent_flush_exception);
    }

    /// Follows `forward_to` to the gate that has made the decision, and rethrows the failure of a deferred check
    /// enforced by `storage` that failed when it was made. Called after `run` has returned, so the decision has
    /// been made. The locks of the gates are taken one at a time.
    ///
    /// A sink of a group write - a flush of a `Buffer` - calls it with that `Buffer` after `run`: a deferred check
    /// enforced by the buffer that failed in the decision belongs to a query whose rows are written out by the
    /// flush (there is no `BufferSink` left to enforce it), so it rejects the flush. This holds whatever gate the
    /// flush got and however that gate has been merged by later group writes since, see `SinkToStorage::runPreWriteCheck`.
    void rethrowFailedDeferredCheckOf(const std::weak_ptr<const void> & storage)
    {
        std::unique_lock lock(mutex);
        if (forward_to)
        {
            auto target = forward_to;
            lock.unlock();
            target->rethrowFailedDeferredCheckOf(storage);
            return;
        }

        for (const auto & [enforced_by, outcome] : failed_deferred)
            if (sameOwner(enforced_by, storage) && outcome->exception)
                std::rethrow_exception(outcome->exception);
    }

private:
    friend class InsertStartGates;

    /// Whether a deferred check enforced by `storage` failed when the decision was made. Such a gate is not
    /// lent to a group write of `storage`, see `InsertStartGates::get`. An empty `storage` matches any
    /// failed deferred check. The caller holds the lock.
    [[nodiscard]] bool hasFailedDeferredCheckOf(const std::weak_ptr<const void> & storage) const
    {
        const bool any = sameOwner(storage, {});
        for (const auto & [enforced_by, outcome] : failed_deferred)
            if (any || sameOwner(enforced_by, storage))
                return true;
        return false;
    }

    /// Makes `observer` - the isolated check of a sink of a group write that has observed a borrowed decision -
    /// observe the isolated checks of the pending participants as well, see `addCheck`. If this gate has been
    /// merged into another one, that gate makes the decision. The locks of the gates are taken one at a time.
    void observePendingIsolatedChecks(DecidedIsolatedCheck observer)
    {
        std::unique_lock lock(mutex);

        /// The failures of the completed participants this group write borrowed past belong to the rows of this
        /// group write, so they reject its sink whatever gate makes the decision: they are applied here, before
        /// the observer follows `forward_to`, because a later group write that merges this gate while it is pending
        /// does not carry them over (they are not its rows), see `borrowed_isolated_failures`.
        rejectIsolatedObserverBy(observer, borrowed_isolated_failures);

        if (forward_to)
        {
            auto target = forward_to;
            lock.unlock();
            target->observePendingIsolatedChecks(std::move(observer));
            return;
        }

        if (done)
            rejectIsolatedObserver(observer);
        else
            isolated_observers.push_back(std::move(observer));
    }

    /// Hands the failure of an isolated check of the same view with the same limits that took part in the
    /// decision over to `observer`. Only such a check has the outcome the check of the observing sink would
    /// have had in this decision: a failure of another view, or of the same view reached with other limits,
    /// stays with its own branch. The caller holds the lock, and the decision has been made.
    void rejectIsolatedObserver(const DecidedIsolatedCheck & observer) const
    {
        if (observer.outcome->exception)
            return;

        for (const auto * list : {&decided_isolated, &borrowed_isolated_failures})
            if (rejectIsolatedObserverBy(observer, *list))
                return;
    }

    /// Hands the first failure in `decided` of the same view with the same limits over to `observer`.
    /// Returns whether `observer` has been rejected. The caller holds the lock.
    static bool rejectIsolatedObserverBy(const DecidedIsolatedCheck & observer, const std::vector<DecidedIsolatedCheck> & decided)
    {
        if (observer.outcome->exception)
            return true;

        for (const auto & check : decided)
        {
            if (check.outcome->exception && check.limits == observer.limits && sameOwner(check.view, observer.view))
            {
                observer.outcome->exception = check.outcome->exception;
                return true;
            }
        }
        return false;
    }

    /// Appends to `failures` the failed isolated checks of `source` whose view and limits are not there yet.
    /// One failure per view and limits is enough to reject an observer, and it keeps `borrowed_isolated_failures`
    /// bounded by the number of distinct views and limits however many group writes borrow from each other.
    static void addIsolatedFailures(std::vector<DecidedIsolatedCheck> & failures, const std::vector<DecidedIsolatedCheck> & source)
    {
        for (const auto & decided : source)
        {
            if (!decided.outcome->exception || decided.view.expired())
                continue;
            bool known = false;
            for (const auto & failure : failures)
            {
                if (failure.limits == decided.limits && sameOwner(failure.view, decided.view))
                {
                    known = true;
                    break;
                }
            }
            if (!known)
                failures.push_back(decided);
        }
    }

    static bool sameOwner(const std::weak_ptr<const void> & left, const std::weak_ptr<const void> & right)
    {
        return !left.owner_before(right) && !right.owner_before(left);
    }

    std::mutex mutex;
    bool done = false;
    std::exception_ptr exception;

    /// Set only for a gate that a group write creates when it borrows the decision of a gate that has already
    /// accepted a write (`lent_from`) while some participants hold gates whose decision is still pending.
    /// The pending gates are merged into this one, so their checks still run - with the limits of their own
    /// queries, before the group write writes anything - instead of being dropped in favour of a decision
    /// made for another query. The checks of the sinks of the group write itself are not run again: they
    /// observe the decision of `lent_from`, as they would if no pending gate had been merged.
    /// Set before the gate is published and never changed, so it is read without the lock. Never a lent gate
    /// itself: a decision borrowed from a lent gate is borrowed from the root of its chain, see `InsertStartGates::get`.
    std::shared_ptr<InsertStartGate> lent_from;

    /// For a gate with `lent_from`: the storage whose flush the group write is (see `InsertStartGates::flushed_by`),
    /// and the first failure of a merged deferred check enforced by it, which rejects the group write.
    std::weak_ptr<const void> lent_to_flush_of;
    std::exception_ptr lent_flush_exception;

    /// Registered while the gate is not `done`.
    std::vector<Check> checks;

    /// The deferred checks that failed when the decision was made, with the forwarding storages enforcing
    /// them. Consulted by a group write of one of these storages, see `rethrowFailedDeferredCheckOf`.
    std::vector<std::pair<std::weak_ptr<const void>, std::shared_ptr<DeferredOutcome>>> failed_deferred;

    /// The subset of `failed_deferred` with `Check::enforced_later`. Consulted by a deferred check registered
    /// after the decision, see `addCheck`.
    std::vector<std::pair<std::weak_ptr<const void>, std::shared_ptr<DeferredOutcome>>> failed_deferred_enforced_later;

    /// The isolated checks with an owner (`Check::enforced_by`) that took part in the decision, whatever their
    /// outcome, with their owners and limits. Consulted by an isolated check registered after the decision, see
    /// `addCheck`.
    std::vector<DecidedIsolatedCheck> decided_isolated;

    /// The isolated checks of the sinks of a group write that borrowed a decision (see `lent_from`), registered
    /// while the decision of this gate is pending. When it is made, each of them is additionally rejected by
    /// the failure of a merged isolated check of the same view with the same limits, see `addCheck`.
    std::vector<DecidedIsolatedCheck> isolated_observers;

    /// For a gate with `lent_from`: the failed isolated checks of the other participants whose decisions were
    /// already made when the group write borrowed one of them. A participant that has completed its write
    /// is not merged, so its decision does not run again, but its rows are among the rows the group write writes
    /// out: a view branch whose check rejected them must not write them because another participant accepted the
    /// same view. An isolated check of a sink of the group write is rejected by such a failure of the same
    /// view with the same limits when it is registered, see `observePendingIsolatedChecks`, so this still holds
    /// when a later group write merges this gate while it is pending: that group write does not carry these
    /// failures over, since the rows they reject are not among its rows. Set before the gate is published and
    /// never changed.
    std::vector<DecidedIsolatedCheck> borrowed_isolated_failures;

    /// Set only while the gate is not `done`: from then on every sink holding this gate observes the
    /// decision of `forward_to` instead. Never changes once set.
    std::shared_ptr<InsertStartGate> forward_to;
};

using InsertStartGatePtr = std::shared_ptr<InsertStartGate>;

/// The per-query registry the gates come from. `InsertDependenciesBuilder` creates one for the INSERT
/// query and takes the gate of every destination table it reaches from it, so all the sinks of the
/// query writing into the same physical table - the parallel streams of the destination table itself
/// as well as the branches of different materialized views converging on one target table - share one
/// gate. A destination that forwards the write through a nested INSERT running in this query's
/// context (an `Alias`) hands the registry over to that nested INSERT, so the sinks created there
/// keep sharing the gates of the outer query: otherwise every branch of the outer fan-out would
/// create its own gates and the pre-write checks would not be shared across the branches.
class InsertStartGates
{
public:
    InsertStartGates() = default;

    /// A registry for a write performed on behalf of several queries at once: a `Buffer` flush writes
    /// out a block that may hold rows buffered by different queries, and its pre-write decision has to
    /// be observed by every one of them - a query whose rows were written by a flush someone else
    /// triggered must not re-run the check later and count the parts that write created from its own
    /// rows. Every gate this registry hands out is therefore shared with all the participating
    /// queries' registries. A participant that already holds a gate for the table lends it to the
    /// group instead: that query has already made (or is making) its pre-write decision for the table
    /// - e.g. an earlier flush or direct write of the same query - and the group write must observe
    /// that decision rather than re-enter the check and count the parts of that earlier write.
    /// A participant may itself be the registry of a group write - `Buffer` tables can be chained -
    /// in which case the queries behind it participate as well, see `collectRegistries`.
    ///
    /// `flushed_by_` is the storage whose flush the group write is (the `Buffer`), see `get`.
    InsertStartGates(std::vector<std::shared_ptr<InsertStartGates>> participants_, std::weak_ptr<const void> flushed_by_)
        : participants(std::move(participants_))
        , flushed_by(std::move(flushed_by_))
    {
    }

    /// For the registry of a group write: the storage whose flush it is. Empty otherwise.
    [[nodiscard]] const std::weak_ptr<const void> & getFlushedBy() const { return flushed_by; }

    /// Whether any of `registries` is `target` or writes on behalf of it, directly or through other group
    /// registries - e.g. the group registry of an upstream `Buffer` flush whose block was buffered again.
    /// The whole participant graph is walked, as in `collectRegistries`; `participants` is fixed at
    /// construction, so no lock is needed.
    [[nodiscard]] static bool anyWritesOnBehalfOf(
        const std::vector<std::shared_ptr<InsertStartGates>> & registries, const InsertStartGates * target)
    {
        std::unordered_set<const InsertStartGates *> visited;
        std::vector<const InsertStartGates *> stack;
        stack.reserve(registries.size());
        for (const auto & registry : registries)
            if (registry)
                stack.push_back(registry.get());

        while (!stack.empty())
        {
            const InsertStartGates * registry = stack.back();
            stack.pop_back();
            if (registry == target)
                return true;
            if (!visited.insert(registry).second)
                continue;
            for (const auto & participant : registry->participants)
                stack.push_back(participant.get());
        }
        return false;
    }

    /// `table` is the storage object behind `table_id`. It tells apart the incarnations of a table without a UUID,
    /// see `PhysicalTable`.
    InsertStartGatePtr get(const StorageIDMaybeEmpty & table_id, const std::shared_ptr<const void> & table)
    {
        const PhysicalTable key{table_id, table_id.hasUUID() ? std::weak_ptr<const void>() : std::weak_ptr<const void>(table)};

        if (participants.empty())
        {
            std::lock_guard lock(mutex);
            auto & gate = gates[key];
            if (!gate)
                gate = std::make_shared<InsertStartGate>();
            return gate;
        }

        /// The group write has already handed out a gate for the table, so its own later sinks - e.g. the
        /// parallel branches created during the write - observe the same decision, a rejection included.
        /// An entry is never removed; another group write may only replace it with the gate it was merged
        /// into, which makes the same decision. So there is no need to walk and lock the participants.
        {
            std::lock_guard lock(mutex);
            if (auto it = gates.find(key); it != gates.end() && it->second)
                return it->second;
        }

        /// A group write hands out one and the same gate object to this registry and to every
        /// participant, so looking the gate up, creating it and sharing it has to be one atomic step.
        /// Otherwise two group writes over the same participants - the flushes of the several shards of
        /// one `Buffer`, which run in parallel in `flush_pool` - or a group write racing a direct write
        /// of a participating query could each find no gate for the table and hand out different gates
        /// to the sinks of one query, which is exactly what the gates are there to prevent.
        ///
        /// All the registries involved are locked at once, in the order of their addresses. That order
        /// is global, so a registry taking part in several group writes cannot deadlock against them.
        std::vector<InsertStartGates *> registries;
        std::unordered_set<const InsertStartGates *> visited;
        collectRegistries(registries, visited);

        std::vector<InsertStartGates *> lock_order = registries;
        std::sort(lock_order.begin(), lock_order.end());

        std::vector<std::unique_lock<std::mutex>> locks;
        locks.reserve(lock_order.size());
        for (auto * registry : lock_order)
            locks.emplace_back(registry->mutex);

        /// Checked again under the locks: another sink of this group write may have been faster.
        if (auto it = gates.find(key); it != gates.end() && it->second)
            return it->second;

        /// A participant that already holds a gate for the table lends it to the group: that query has
        /// already made (or is making) its pre-write decision for the table, and this write must
        /// observe that decision instead of re-entering the check. A decision that was already made
        /// takes precedence over a pending one.
        ///
        /// Several participants may hold different gates, and the sinks of those queries may already
        /// hold them while their `onStart` has not run yet: `InsertDependenciesBuilder` hands the gates
        /// out while building the pipeline. Replacing the registry entries would not reach these sinks,
        /// so every other pending gate is merged into the chosen one instead - its sinks observe the
        /// decision of the chosen gate. Otherwise a query whose rows are written by this group write could
        /// later run the check again through its own pending gate and count the parts this write created.
        ///
        /// A gate that rejected a write is not lent, though. The write it rejected did not happen, and
        /// its rows are still in the buffer, waiting to be written by a later flush - the one asking
        /// here. Sharing the rejection with that flush would make it fail without looking at the table
        /// again, and the rows would stay in the buffer for good, however far the parts have been
        /// merged away or the limit has been raised since; a query that only shares the flush with them
        /// would be rejected as well. The rejection stays with the query it was made for: its own sinks
        /// keep observing it through their registry, while a write on behalf of its buffered rows is a
        /// new write that decides anew.
        ///
        /// The same holds for a gate whose decision rejected the write through the storage being flushed
        /// (`flushed_by`) - a deferred check enforced by that `Buffer`, with the limits of its destination
        /// write, failed. The group write - e.g. an `OPTIMIZE` or a background flush of that `Buffer` writing
        /// out the rows the query left in it - is not one of the writes the decision accepted, so it decides
        /// anew with its own limits instead of being mistaken for one of them. The failure of a check that
        /// is enforced by another forwarding storage (e.g. an `Alias` over the same table) or of an isolated
        /// check - of a view branch whose errors are ignored - does not prevent the lending: a flush of this
        /// `Buffer` never performs those writes, and the write through this `Buffer` was accepted, so the
        /// flush observes that acceptance instead of counting the parts the earlier flushes of the same
        /// query have created.
        ///
        /// When the chosen gate has made its decision already while other participants hold gates whose
        /// decision is still pending, those are not merged into the chosen gate - their checks would never
        /// run, and a query with stricter limits would be accepted by the decision made for another query.
        /// They are merged into a new gate instead, which runs their checks before the group write writes
        /// anything and lets the sinks of the group write observe the borrowed decision, see
        /// `InsertStartGate::lent_from`.
        ///
        /// The gates are locked at once, in the order of their addresses, which is global as well. A gate
        /// may be shared with registries that are not locked here, so another group write can merge one
        /// of them concurrently; in that case the gates are collected again.
        ///
        /// The gates the registry entries resolve to, following the gates that are already merged into other
        /// ones to their targets: those are the gates that decide. The entries themselves are not rewritten
        /// here: a sink of a query whose decision is pending has to keep reaching the merged gate, see
        /// `InsertStartGate::lent_from`.
        std::vector<InsertStartGatePtr> resolved;
        resolved.reserve(registries.size());
        for (auto * registry : registries)
        {
            auto it = registry->gates.find(key);
            resolved.push_back(it == registry->gates.end() ? nullptr : it->second);
        }

        InsertStartGatePtr gate;
        while (true)
        {
            std::vector<InsertStartGatePtr> candidates;
            std::unordered_set<const InsertStartGate *> seen_candidates;
            for (const auto & entry : resolved)
                if (entry && seen_candidates.insert(entry.get()).second)
                    candidates.push_back(entry);

            std::vector<InsertStartGate *> gate_lock_order;
            gate_lock_order.reserve(candidates.size());
            for (const auto & candidate : candidates)
                gate_lock_order.push_back(candidate.get());
            std::sort(gate_lock_order.begin(), gate_lock_order.end());

            std::vector<std::unique_lock<std::mutex>> gate_locks;
            gate_locks.reserve(gate_lock_order.size());
            for (auto * candidate : gate_lock_order)
                gate_locks.emplace_back(candidate->mutex);

            /// A target is locked in the next iteration.
            bool retry = false;
            for (auto & entry : resolved)
            {
                if (entry && entry->forward_to)
                {
                    entry = entry->forward_to;
                    retry = true;
                }
            }
            if (retry)
                continue;

            InsertStartGatePtr chosen;
            for (const auto & candidate : candidates)
            {
                if (candidate->done && !candidate->exception && !candidate->hasFailedDeferredCheckOf(flushed_by))
                {
                    chosen = candidate;
                    break;
                }
            }

            /// A pending lent gate is not chosen: the sinks of the group write would observe the decision lent
            /// to another group write. It is merged like any other pending gate.
            if (!chosen)
            {
                for (const auto & candidate : candidates)
                {
                    if (!candidate->done && !candidate->lent_from)
                    {
                        chosen = candidate;
                        break;
                    }
                }
            }

            /// Everything that can throw is done before the first gate is merged: once a gate forwards to
            /// the chosen one, its checks must have moved there, otherwise a sink still holding the merged
            /// gate would follow `forward_to` and write without its check ever running. An exception thrown
            /// here leaves every gate as it was; the entries added to the registries are empty, which is the
            /// same as no entry.
            std::vector<InsertStartGate *> to_merge;
            to_merge.reserve(candidates.size());
            for (const auto & candidate : candidates)
                if (candidate != chosen && !candidate->done)
                    to_merge.push_back(candidate.get());

            /// The failed isolated checks of the participants whose decisions have been made, other than the one borrowed,
            /// see `InsertStartGate::borrowed_isolated_failures`. The decision that is borrowed is that of the root of the
            /// chain of `chosen` (see below), whose own failures are observed through `lent_from` already. The root of a
            /// lent gate has made its decision before the lent gate was published, so its outcomes are no longer changed.
            std::vector<InsertStartGate::DecidedIsolatedCheck> borrowed_isolated_failures;
            if (chosen && chosen->done)
            {
                const InsertStartGate * borrowed_root = chosen->lent_from ? chosen->lent_from.get() : chosen.get();
                std::unordered_set<const InsertStartGate *> collected{borrowed_root};
                for (const auto & candidate : candidates)
                {
                    if (!candidate->done)
                        continue;
                    InsertStartGate::addIsolatedFailures(borrowed_isolated_failures, candidate->borrowed_isolated_failures);
                    if (collected.insert(candidate.get()).second)
                        InsertStartGate::addIsolatedFailures(borrowed_isolated_failures, candidate->decided_isolated);
                    if (candidate->lent_from && collected.insert(candidate->lent_from.get()).second)
                        InsertStartGate::addIsolatedFailures(borrowed_isolated_failures, candidate->lent_from->decided_isolated);
                }
            }

            if (!chosen)
            {
                gate = std::make_shared<InsertStartGate>();
            }
            else if (chosen->done && (!to_merge.empty() || chosen->lent_flush_exception || !borrowed_isolated_failures.empty()))
            {
                /// The decision of `chosen` is borrowed, but the decision of some participants is still
                /// pending: their checks run in a new gate before the group write writes anything.
                ///
                /// A lent gate that rejected the flush of another storage (`lent_flush_exception`) is borrowed
                /// through a new gate as well, even with nothing to merge: the rejection belongs to the flush it
                /// was made for, and handing `chosen` itself to this group write would make it rethrow that
                /// rejection, while the participants' checks enforced by the storage flushed here have passed
                /// (otherwise `chosen` would not have been chosen).
                ///
                /// `chosen` may itself be a lent gate that has made its decision: then the decision borrowed is that of
                /// its own `lent_from`, the root of the chain. A late check made on a lent gate is handed straight to
                /// `lent_from` (see `addCheck`), and nothing else of `lent_from` but its presence is consulted, so
                /// borrowing from the root makes the same decision - while not retaining every historical gate of
                /// the chain, which repeated flushes alternating between two buffers would otherwise grow without
                /// bound. So `lent_from` never points to a lent gate.
                gate = std::make_shared<InsertStartGate>();
                ///
                /// A participant that has completed its write with a failed isolated check makes the group write borrow
                /// through a new gate as well: the sinks of the group write must observe that failure, see
                /// `InsertStartGate::borrowed_isolated_failures`.
                gate->lent_from = chosen->lent_from ? chosen->lent_from : chosen;
                gate->lent_to_flush_of = flushed_by;
                gate->borrowed_isolated_failures = std::move(borrowed_isolated_failures);
            }
            else
            {
                gate = chosen;
            }

            size_t num_checks = gate->checks.size();
            for (auto * candidate : to_merge)
                num_checks += candidate->checks.size();

            size_t num_isolated_observers = gate->isolated_observers.size();
            for (auto * candidate : to_merge)
                num_isolated_observers += candidate->isolated_observers.size();

            if (!gate->done)
            {
                gate->checks.reserve(num_checks);
                gate->isolated_observers.reserve(num_isolated_observers);
            }

            std::vector<InsertStartGatePtr *> entries;
            entries.reserve(registries.size());
            for (auto * registry : registries)
                entries.push_back(&registry->gates[key]);

            /// Nothing below throws: the checks are moved into the reserved capacity.
            for (auto * candidate : to_merge)
            {
                candidate->forward_to = gate;
                /// The checks of the sinks holding the merged gate now take part in the decision of
                /// the chosen gate, unless it has been made already (see `InsertStartGate::addCheck`).
                if (!gate->done)
                {
                    for (auto & check : candidate->checks)
                        gate->checks.push_back(std::move(check));
                    /// A merged lent gate: the sinks of its group write keep observing the pending isolated checks.
                    for (auto & observer : candidate->isolated_observers)
                        gate->isolated_observers.push_back(std::move(observer));
                }
                candidate->checks.clear();
                candidate->isolated_observers.clear();
            }

            /// A participant holding a gate that rejected a write (or a part of it) keeps it - see above - and does not
            /// adopt the new one: the rejection is the pre-write decision of that query, and the write on
            /// behalf of its rows must not be mistaken for a decision the query itself made. The same
            /// holds for a different gate that has already accepted a write of that query. A participant
            /// whose gate has been merged into a lent gate keeps reaching it through the merged gate, so
            /// that the checks of its later sinks take part in the decision.
            for (size_t i = 0; i < entries.size(); ++i)
            {
                auto & existing = *entries[i];
                if (!existing || (!gate->lent_from && resolved[i] && (resolved[i] == gate || resolved[i]->forward_to == gate)))
                    existing = gate;
            }

            break;
        }

        return gate;
    }

private:
    /// This registry and, transitively, the registries of every query it writes on behalf of.
    ///
    /// The participants of a group write are not necessarily the registries of the queries themselves:
    /// a `Buffer` flush hands its group registry over to the write into the destination table, and when
    /// that destination is another `Buffer` the block is buffered there together with that group
    /// registry, which the second buffer then lists as a single participant of its own later flush. The
    /// queries behind the wrapper have to observe the write into the final destination just as the
    /// direct participants do, so the whole participant graph is walked here instead of its first level
    /// only. The graph is acyclic - a group registry lists only registries that already existed when it
    /// was constructed - and `participants` is fixed at construction, so no lock is needed to walk it.
    ///
    /// `visited` keeps the walk linear in the size of the graph: a flush of a `Buffer` shard may list many
    /// thousands of participating queries.
    void collectRegistries(std::vector<InsertStartGates *> & registries, std::unordered_set<const InsertStartGates *> & visited)
    {
        if (!visited.insert(this).second)
            return;

        registries.push_back(this);

        for (const auto & participant : participants)
            participant->collectRegistries(registries, visited);
    }

    /// The gates are keyed by the physical table incarnation, not by its name. A `Buffer` retains the
    /// registries of the queries whose rows it holds after those queries have finished and resolves its
    /// destination by name again on every flush, so the table behind a name may have been dropped and
    /// recreated in between: the new table must receive its own pre-write decision instead of reusing
    /// the one made for the old table. A table with a UUID is keyed by its UUID. A table without one (an
    /// `Ordinary` database) is keyed by its name and by the identity of its storage object: a recreated
    /// table is a new object. The weak pointer keeps the control block of the object alive, so the identity
    /// of a dropped table is never reused by a new one.
    struct PhysicalTable
    {
        StorageIDMaybeEmpty table_id;
        /// Empty if `table_id` has a UUID.
        std::weak_ptr<const void> table;
    };

    struct PhysicalTableHash
    {
        size_t operator()(const PhysicalTable & key) const
        {
            if (key.table_id.hasUUID())
            {
                const auto & items = key.table_id.uuid.toUnderType().items;
                return items[0] ^ items[1]; /// A UUID is random already.
            }
            return StorageID::DatabaseAndTableNameHash()(key.table_id);
        }
    };

    struct PhysicalTableEqual
    {
        bool operator()(const PhysicalTable & left, const PhysicalTable & right) const
        {
            if (left.table_id.hasUUID() || right.table_id.hasUUID())
                return left.table_id.uuid == right.table_id.uuid;
            return StorageID::DatabaseAndTableNameEqual()(left.table_id, right.table_id)
                && !left.table.owner_before(right.table) && !right.table.owner_before(left.table);
        }
    };

    std::mutex mutex;
    std::unordered_map<PhysicalTable, InsertStartGatePtr, PhysicalTableHash, PhysicalTableEqual> gates;

    /// Non-empty only for the registry of a group write (see the constructor above).
    const std::vector<std::shared_ptr<InsertStartGates>> participants;

    /// For the registry of a group write: the storage whose flush it is.
    const std::weak_ptr<const void> flushed_by;
};

using InsertStartGatesPtr = std::shared_ptr<InsertStartGates>;

}
