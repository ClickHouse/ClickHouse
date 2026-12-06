#pragma once

#include <Common/SettingsChanges.h>
#include <Interpreters/DatabaseCatalog.h>
#include <base/defines.h>
#include <city.h>

#include <atomic>
#include <memory>
#include <optional>
#include <string>

namespace DB
{

class IStorage;
using StoragePtr = std::shared_ptr<IStorage>;

class QueryPlan;
class IQueryTreeNode;

/// Owns a temporary Memory table used by a materialized CTE. The writer
/// (`MaterializingCTETransform`) commits the data to `storage` via
/// `MemorySink::onFinish` and sets `is_built` with `memory_order_release`.
/// Readers (`MemorySource` instances inside any consumer pipeline) are
/// gated on the writer's completion by the `DelayedPortsProcessor`
/// inserted by `MaterializingCTEsStep::updatePipeline` via
/// `addPipelineBefore` - by the time a reader's `generate` runs, the
/// gate has released and `is_built` must be observed `true`
/// (asserted as a fail-fast invariant in `ReadFromMemoryStorageStep`).
/// Pattern parallel to `CreatingSetsStep`'s `DelayedPortsProcessor`
/// gating.
struct MaterializedCTE
{
    explicit MaterializedCTE(const std::string & cte_name_);

    MaterializedCTE(const MaterializedCTE &) = delete;
    MaterializedCTE & operator=(const MaterializedCTE &) = delete;

    ~MaterializedCTE() noexcept;

    bool isStorageInitialized() const noexcept
    {
        return storage != nullptr;
    }

    /// True iff the writer (`MaterializingCTETransform`) has finished
    /// committing the CTE's data to `storage` via `MemorySink::onFinish`.
    /// Non-blocking; pairs with the `memory_order_release` store performed
    /// by `MaterializingCTETransform::generate`. Used by external callers
    /// (planner, distributed executor) to decide whether the CTE's plan
    /// must still be built or whether the storage is safe to read.
    bool isBuilt() const
    {
        return is_built.load(std::memory_order_acquire);
    }

    /// True iff `plan` is still held here OR the writer has finished. Used
    /// by the Planner to decide whether to (re-)build the CTE subquery plan:
    /// once the plan has been claimed AND materialized, replanning would
    /// create a detached duplicate that the runtime does not wire into the
    /// materialization pipeline.
    bool hasPlanOrBuilt() const
    {
        return plan != nullptr || isBuilt();
    }

    TemporaryTableHolder extractTableHolder()
    {
        chassert(table_holder.has_value());
        TemporaryTableHolder result = std::move(*table_holder);
        table_holder.reset();
        return result;
    }

    /// Temporary table storage.
    StoragePtr storage = {};
    /// Temporary table storage.
    std::optional<TemporaryTableHolder> table_holder = {};
    /// Name of the CTE.
    const std::string cte_name;
    /// Temporary table name
    const std::string temporary_table_name;
    /// The CTE is referenced from a recursive member of a recursive CTE, so it is never inlined.
    bool is_referenced_from_recursive_cte_member = false;
    /// The CTE is not declared `MATERIALIZED`, but is materialized automatically because it may be referenced
    /// more than once (see the setting `enable_automatic_cte_materialization`). Materialization must not change
    /// the result of the query, so such a CTE is inlined instead of throwing when it cannot be materialized.
    bool is_automatic = false;
    /// An automatically materialized CTE that turned out to be unsuitable for materialization (its subquery reads
    /// a recursive CTE from a recursive member): every reference is inlined, regardless of the number of references.
    bool must_inline = false;
    /// For an automatically materialized CTE: the definition of the CTE in its `WITH` clause. Equal CTEs of different
    /// definitions (e.g. a CTE shadowed by a CTE with the same name and body in a subquery) are calculated separately
    /// when inlined, so they are not merged if their result is not deterministic.
    std::shared_ptr<IQueryTreeNode> declaration;
    /// For an automatically materialized CTE: the tree hash of the resolved subquery of the reference that created
    /// `storage`. A reference whose subquery resolves differently reads a separate temporary table.
    CityHash_v1_0_2::uint128 subquery_hash{};
    /// The changed settings of the context of the reference that created `storage`. Equal resolved subqueries can
    /// have different results in contexts with different settings (e.g. `additional_table_filters` is applied
    /// while planning), so references in contexts with different settings do not share a temporary table.
    SettingsChanges settings_changes;
    /// Query Plan for the CTE
    std::unique_ptr<QueryPlan> plan = {};
    /// If true, query plan is built for the CTE (i.e. the table is being populated, but is not ready for reads yet).
    std::atomic_bool is_materialization_planned{false};
    /// If true, the CTE's pre-built plan has already been passed through
    /// `QueryPlan::optimize`. Multiple `DelayedMaterializingCTEsStep`
    /// instances can reference the same `MaterializedCTE` (e.g. UNION
    /// branches plus the UNION-level step planted by
    /// `addBuildSubqueriesForMaterializedCTEsIfNeeded`); this flag lets
    /// `DelayedMaterializingCTEsStep::optimizePlans` skip redundant
    /// optimize calls in pass 1 of `resolveMaterializingCTEs`. Logically
    /// parallel to `is_materialization_planned`, but for the optimize
    /// stage rather than the claim/move stage.
    std::atomic_bool is_plan_optimized{false};
    /// True once `MaterializingCTETransform::generate` has finished writing
    /// to `storage` and called `MemorySink::onFinish`. Set with
    /// `memory_order_release` by the writer; readers in
    /// `ReadFromMemoryStorageStep` load with `memory_order_acquire`. This is
    /// a fail-fast invariant: by the time a `MemorySource` is scheduled to
    /// produce a chunk, `DelayedPortsProcessor` (inserted by
    /// `MaterializingCTEsStep::updatePipeline` via `addPipelineBefore`)
    /// guarantees the writer has finished, so the load must observe `true`.
    /// If it ever observes `false`, the planner failed to wire the gate -
    /// fail loudly rather than block or read half-populated storage.
    std::atomic_bool is_built{false};
};

using MaterializedCTEPtr = std::shared_ptr<MaterializedCTE>;
using MaterializedCTEWeakPtr = std::weak_ptr<MaterializedCTE>;

}
