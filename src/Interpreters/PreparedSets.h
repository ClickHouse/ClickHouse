#pragma once

#include <future>
#include <city.h>
#include <Parsers/IAST_fwd.h>
#include <DataTypes/IDataType.h>
#include <exception>
#include <memory>
#include <unordered_map>
#include <vector>
#include <mutex>
#include <Core/ColumnsWithTypeAndName.h>
#include <Interpreters/Context_fwd.h>
#include <Interpreters/FutureSetSettings.h>
#include <Interpreters/SetKeys.h>
#include <Interpreters/SetSpillable.h>
#include <Parsers/StorageID.h>
#include <QueryPipeline/SizeLimits.h>
#include <Storages/IStorage_fwd.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/callOnce.h>

namespace DB
{

class QueryPlan;

/// True if any step of `plan` - including the nested plans it owns through `getChildPlans` - holds a
/// correlated `PLACEHOLDER` expression. Such a plan cannot be optimized or executed standalone: it
/// has to be decorrelated first.
bool planHasCorrelatedExpressions(const QueryPlan & plan);

class Set;
using SetPtr = std::shared_ptr<Set>;
struct SetKeyColumns;

class IQueryTreeNode;
using QueryTreeNodePtr = std::shared_ptr<IQueryTreeNode>;

class PreparedSetsCache;
using PreparedSetsCachePtr = std::shared_ptr<PreparedSetsCache>;

struct Settings;

/// This is a structure for prepared sets cache.
/// SetPtr can be taken from cache, so we should pass holder for it.
struct SetAndKey
{
    String key;
    SetPtr set;
    std::shared_ptr<SetSpillState> spill_state = std::make_shared<SetSpillState>();
    StoragePtr external_table;
    /// `GLOBAL IN` under the analyzer attaches `external_table` only at pipeline build time (see
    /// `ReadFromRemote`), so the intent is recorded at set registration for the plan optimizations
    /// that must know whether the set fill also feeds an external table.
    bool external_table_expected = false;
};

using SetAndKeyPtr = std::shared_ptr<SetAndKey>;

/// Represents a set in a query that might be referenced at analysis time and built later during execution.
/// Also it can represent a constant set that is ready to use.
/// At analysis stage the FutureSets are created but not necessarily filled. Then for non-constant sets there
/// must be an explicit step to build them before they can be used.
/// Set may be useful for indexes, in this case special ordered set with stored elements is build inplace.
class FutureSet
{
public:
    virtual ~FutureSet() = default;

    /// Returns set if set is ready (created and filled) or nullptr if not.
    [[nodiscard]] virtual SetPtr get() const = 0;
    /// Returns set->getElementsTypes(), even if set is not created yet.
    [[nodiscard]] virtual DataTypes getTypes() const = 0;
    /// If possible, return set with stored elements useful for PK analysis.
    virtual SetPtr buildOrderedSetInplace(const ContextPtr & context) = 0;

    /// The same, but never runs the subquery that fills the set: returns null if it is not built yet.
    /// For consult-only callers, e.g. `ConditionSelectivityEstimator`, which wants a single selectivity number,
    /// and the `NOT IN` atoms of a minmax skip index, which can skip only a granule that holds one value.
    /// A cost model that executes a subquery gives planning a side effect of unbounded cost, for a
    /// result the plan may end up not needing at all, so any further consult-only caller belongs here.
    SetPtr getOrderedSetIfAlreadyBuilt(const ContextPtr & context);

    /// Whether the contents of the set can change while the query runs, without the query doing it.
    /// Today that means an `ENGINE = Set` table (`SharedSet` in ClickHouse Cloud): `StorageSet::insertBlock`
    /// inserts into the very `Set` object held here, so a concurrent `INSERT` is visible to a query that
    /// already started. A set the query builds for itself is filled once and frozen. A caller that derives
    /// a decision from the set and never revisits it - index analysis that prunes granules, say - must
    /// refuse a mutable one. Deliberately abstract: a new kind of set has to answer this before index
    /// analysis will trust it, rather than inheriting "immutable" by omission.
    [[nodiscard]] virtual bool isMutableDuringQuery() const = 0;

    using Hash = CityHash_v1_0_2::uint128;
    [[nodiscard]] virtual Hash getHash() const = 0;

    [[nodiscard]] virtual ASTPtr getSourceAST() const = 0;
};

using FutureSetPtr = std::shared_ptr<FutureSet>;

/// Future set from already filled set.
/// Usually it is from StorageSet.
class FutureSetFromStorage final : public FutureSet
{
public:
    /// `is_mutable_during_query_` says whether `set_` is a table's own set, which keeps changing under
    /// the query, or one the query built for itself. Not derived from `storage_id_`: the two agree
    /// today, but a storage id is an identity, not a statement about who may write to the set.
    explicit FutureSetFromStorage(Hash hash_, ASTPtr ast_, SetPtr set_, std::optional<StorageID> storage_id, bool is_mutable_during_query_);

    [[nodiscard]] SetPtr get() const override;
    [[nodiscard]] DataTypes getTypes() const override;
    SetPtr buildOrderedSetInplace(const ContextPtr &) override;
    [[nodiscard]] Hash getHash() const override;
    [[nodiscard]] ASTPtr getSourceAST() const override { return ast; }

    [[nodiscard]] bool isMutableDuringQuery() const override { return is_mutable_during_query; }

    [[nodiscard]] const std::optional<StorageID> & getStorageID() const { return storage_id; }
private:
    Hash hash;
    ASTPtr ast;
    std::optional<StorageID> storage_id;
    SetPtr set;
    bool is_mutable_during_query;
};

using FutureSetFromStoragePtr = std::shared_ptr<FutureSetFromStorage>;

/// Set from tuple is filled as well as set from storage.
/// Additionally, it can be converted to set useful for PK.
class FutureSetFromTuple final : public FutureSet
{
public:
    /// With source_node_, the source AST is built from it on the first getSourceAST call; only remote filters read it.
    FutureSetFromTuple(
        Hash hash_, ASTPtr ast_, ColumnsWithTypeAndName block, bool transform_null_in, SizeLimits size_limits,
        QueryTreeNodePtr source_node_ = nullptr);

    SetPtr get() const override { return set; }
    SetPtr buildOrderedSetInplace(const ContextPtr & context) override;

    /// Filled from the literal list in the constructor and never touched again.
    bool isMutableDuringQuery() const override { return false; }

    DataTypes getTypes() const override;
    Hash getHash() const override;
    /// Hash based on actual set element data, computed order-independently so that two IN-clause
    /// sets with the same values (regardless of insertion order or duplicates) hash equal. Lives
    /// only on `FutureSetFromTuple` because only tuple-literal sets have content available at
    /// planning time; storage / subquery sets are matched by their structural (AST) hash via
    /// `getHash()`. Callers must check the set is small enough to justify the O(N log N) cost
    /// (see `query_plan_max_set_size_for_projection_match`).
    Hash getContentHash() const;
    ASTPtr getSourceAST() const override;
    Columns getKeyColumns() const;
    /// Number of rows on the right-hand side *before* deduplication — the full length of the
    /// original `IN (...)` list, including repeated and `NULL` values. Available in O(1) and without
    /// materializing anything, unlike `getKeyColumns`. The deduplicated count is `get`'s
    /// `getTotalRowCount`. Useful for callers whose cost is proportional to the original list length
    /// (e.g. `buildOrderedSetInplace`, which filters the original key columns).
    size_t getInputRowCount() const;
private:
    void fillSetElementsOnce() const;
    Columns getUniqueKeyColumns() const;
    Hash computeContentHash() const;

    Hash hash;
    mutable Hash content_hash{};
    mutable ASTPtr ast;
    mutable QueryTreeNodePtr source_node;
    mutable OnceFlag source_ast_once;
    SetPtr set;
    mutable SetKeyColumns set_key_columns;
    mutable OnceFlag fill_set_elements_once;
    mutable OnceFlag content_hash_once;
};

using FutureSetFromTuplePtr = std::shared_ptr<FutureSetFromTuple>;

/// Set from subquery can be filled (by running the subquery) in one of two ways:
///  1. During query analysis. Specifically, inside `SourceStepWithFilter::applyFilters()`.
///     Useful if the query plan depends on the set contents, e.g. to determine which files to read.
///  2. During query execution. This is the preferred way.
///     Sets are created by CreatingSetStep, which runs before other steps.
/// Be careful: to build the set during query analysis, the `buildSetInplace()` call must happen
/// inside `SourceStepWithFilter::applyFilters()`. Calling it later, e.g. from `initializePipeline()`
/// will result in LOGICAL_ERROR "Not-ready Set is passed" (because a CreatingSetStep was already
/// added to pipeline but hasn't executed yet).
///
/// If use_index_for_in_with_subqueries_max_values is reached, the built set won't be suitable for
/// key analysis, but will work with function IN (the set will contain only hashes of elements).
class FutureSetFromSubquery final : public FutureSet
{
public:
    FutureSetFromSubquery(
        Hash hash_,
        ASTPtr ast_,
        std::unique_ptr<QueryPlan> source_,
        StoragePtr external_table,
        std::shared_ptr<FutureSetFromSubquery> external_table_set_,
        FutureSetSettings set_settings_);

    FutureSetFromSubquery(
        Hash hash_,
        ASTPtr ast_,
        QueryTreeNodePtr query_tree_,
        FutureSetSettings set_settings_);

    ~FutureSetFromSubquery() override;

    /// The following two methods are used to transfer ownership of `SetAndKey` from one
    /// `DelayedCreatingSetStep` to another in automatic parallel replicas optimization.
    /// The `hash`, `ast` and other fields should be the identical for both `FutureSetFromSubquery` objects.
    void replaceSetAndKey(SetAndKeyPtr set);
    [[nodiscard]] const SetAndKeyPtr & getSetAndKey() const { return set_and_key; }

    [[nodiscard]] SetPtr get() const override;
    [[nodiscard]] DataTypes getTypes() const override;
    [[nodiscard]] Hash getHash() const override;
    [[nodiscard]] ASTPtr getSourceAST() const override { return ast; }
    SetPtr buildOrderedSetInplace(const ContextPtr & context) override;

    /// The query runs the subquery that fills this set, once; nothing outside the query can write to it.
    /// Whether it is filled *yet* is a different question, answered by `get`.
    [[nodiscard]] bool isMutableDuringQuery() const override { return false; }

    /// `recoverable_build` marks the one in-place build whose result the deferred build can still redo;
    /// see `CreatingSetStep::recoverable_build`. Deliberately not defaulted.
    std::unique_ptr<QueryPlan> build(
        const SizeLimits & network_transfer_limits,
        const PreparedSetsCachePtr & prepared_sets_cache,
        bool recoverable_build);

    /// Prepare the set for a distributed plan, which ships its values with the worker tasks:
    /// retain the values, and make the source run as a distributed plan when its shape allows
    /// it. The following `build` call must skip the cache: a cached set has no values.
    void prepareForDistributedPlan(const ContextPtr & context);

    /// `keep_elements_within_limits`: if set, the set keeps its elements, up to these limits: the caller needs them after the set is
    /// built, see `Set::fillSetElements`.
    void buildSetInplace(const ContextPtr & context, const std::optional<SizeLimits> & keep_elements_within_limits = {});

    /// The sets that `source` reads and an outer plan builds; an in-place build of this set builds them first.
    void setInplaceBuildPrerequisites(VectorWithMemoryTracking<std::shared_ptr<FutureSetFromSubquery>> sets) { inplace_build_prerequisites = std::move(sets); }
    [[nodiscard]] const VectorWithMemoryTracking<std::shared_ptr<FutureSetFromSubquery>> & getInplaceBuildPrerequisites() const { return inplace_build_prerequisites; }

    [[nodiscard]] const QueryTreeNodePtr & getQueryTree() const { return query_tree; }
    QueryTreeNodePtr detachQueryTree() { return std::move(query_tree); }
    void setQueryPlan(std::unique_ptr<QueryPlan> source_);

    void buildExternalTableFromInplaceSet(StoragePtr external_table_);
    void setExternalTable(StoragePtr external_table_);
    void markExternalTableExpected() { set_and_key->external_table_expected = true; }

    [[nodiscard]] const QueryPlan * getQueryPlan() const { return source.get(); }
    QueryPlan * getQueryPlan() { return source.get(); }

    /// Keeps a copy of the plan of the subquery for a parallel replicas fragment which ships this set as its plan:
    /// the fragment is serialized when its read starts, and by then the plan itself was consumed to build the set here.
    /// The copy is only serialized, never optimized or executed (see `QueryPlan::cloneSubtreeForShipping`).
    /// Returns false if the plan cannot be copied: a step of it can be serialized but not cloned.
    [[nodiscard]] bool keepQueryPlanForShipping();

    /// The plan that is shipped: the kept copy if there is one, otherwise the plan of the subquery if it was not consumed.
    [[nodiscard]] const QueryPlan * getQueryPlanForShipping() const { return source_for_shipping ? source_for_shipping.get() : source.get(); }

    /// A parallel replicas fragment ships this set as its values, because the set is already built with them, instead of
    /// its plan. Set before the fragment is serialized.
    void markShippedAsValues() { shipped_as_values = true; }
    [[nodiscard]] bool isShippedAsValues() const { return shipped_as_values; }

    /// The set is backed by a `GLOBAL IN` / `GLOBAL JOIN` external table, either through the
    /// set that fills that table or through the table stored next to the set itself.
    [[nodiscard]] bool hasExternalTable() const;

private:
    Hash hash;
    ASTPtr ast;
    /// The set and the step that fills it are made with these settings.
    FutureSetSettings set_settings;
    SetAndKeyPtr set_and_key;
    std::shared_ptr<FutureSetFromSubquery> external_table_set;

    std::unique_ptr<QueryPlan> source;
    /// See `keepQueryPlanForShipping`.
    std::unique_ptr<QueryPlan> source_for_shipping;
    /// See `markShippedAsValues`.
    bool shipped_as_values = false;
    QueryTreeNodePtr query_tree;

    VectorWithMemoryTracking<std::shared_ptr<FutureSetFromSubquery>> inplace_build_prerequisites;

    bool buildInplaceBuildPrerequisites(const ContextPtr & context);

    /// Why the destructive in-place build in `buildOrderedSetInplace` failed after it consumed `source`.
    /// The set can never be built once that happened, so `build` rethrows this instead of returning a null
    /// plan, which its callers would silently take for "nothing left to build".
    std::exception_ptr in_place_build_failure;

    /// Serializes `buildOrderedSetInplace`; see the rationale at its lock site.
    std::mutex inplace_build_mutex;
};

using FutureSetFromSubqueryPtr = std::shared_ptr<FutureSetFromSubquery>;

/// Hashes a `FutureSet::Hash` for the unordered containers keyed by it. Declared here rather than
/// inside `PreparedSets` so `BuiltSetsByHash` below can use it too; `PreparedSets::Hashing` aliases it.
struct FutureSetHashing
{
    UInt64 operator()(const FutureSet::Hash & key) const { return key.low64 ^ key.high64; }
};

/// Sets that some earlier plan build already filled, keyed by `FutureSet::getHash`. A second plan
/// build of the same query (automatic parallel replicas builds one to decide whether replicas pay
/// off) can adopt them instead of re-running the subqueries: `FutureSetFromSubquery::build` and
/// `buildOrderedSetInplace` both return early once the set is created.
struct BuiltSetsByHash
{
    UnorderedMapWithMemoryTracking<FutureSet::Hash, SetAndKeyPtr, FutureSetHashing> sets;
};
using BuiltSetsByHashPtr = std::shared_ptr<BuiltSetsByHash>;

/// Container for all the sets used in query.
class PreparedSets
{
public:

    using Hash = CityHash_v1_0_2::uint128;
    using Hashing = FutureSetHashing;

    using SetsFromTuple = std::unordered_map<Hash, std::vector<FutureSetFromTuplePtr>, Hashing>;
    using SetsFromStorage = std::unordered_map<Hash, FutureSetFromStoragePtr, Hashing>;
    using SetsFromSubqueries = std::unordered_map<Hash, FutureSetFromSubqueryPtr, Hashing>;

    /// The set lives in a table (`ENGINE = Set`, or `SharedSet` in ClickHouse Cloud), so it is mutable:
    /// both hand over the table's own `Set` object, which an `INSERT` writes into in place.
    FutureSetFromStoragePtr addFromStorage(const Hash & key, ASTPtr ast, SetPtr set_, StorageID storage_id);
    FutureSetFromTuplePtr addFromTuple(
        const Hash & key, ASTPtr ast, ColumnsWithTypeAndName block, const Settings & settings, QueryTreeNodePtr source_node = nullptr);

    FutureSetFromSubqueryPtr addFromSubquery(
        const Hash & key,
        ASTPtr ast,
        std::unique_ptr<QueryPlan> source,
        StoragePtr external_table,
        FutureSetFromSubqueryPtr external_table_set,
        const Settings & settings);

    FutureSetFromSubqueryPtr addFromSubquery(
        const Hash & key,
        ASTPtr ast,
        QueryTreeNodePtr query_tree,
        const Settings & settings);

    [[nodiscard]] FutureSetFromTuplePtr findTuple(const Hash & key, const DataTypes & types) const;
    [[nodiscard]] FutureSetFromStoragePtr findStorage(const Hash & key) const;
    [[nodiscard]] FutureSetFromSubqueryPtr findSubquery(const Hash & key) const;

    /// After this, `findSubquery` returns the set of the subquery with `key` for `alias` as well.
    /// It is for a subquery that gives the name to a set and is not the one the set is built from:
    /// see `RemoveUnusedProjectionColumnsPass::removeDeferred`.
    void addSubqueryAlias(const Hash & alias, const Hash & key);

    using Subqueries = std::vector<FutureSetFromSubqueryPtr>;
    [[nodiscard]] Subqueries getSubqueries() const;
    [[nodiscard]] bool hasSubqueries() const { return !sets_from_subqueries.empty(); }

    [[nodiscard]] const SetsFromTuple & getSetsFromTuple() const { return sets_from_tuple; }

    static String toString(const Hash & key, const DataTypes & types);

private:
    SetsFromTuple sets_from_tuple;
    SetsFromStorage sets_from_storage;
    SetsFromSubqueries sets_from_subqueries;
    UnorderedMapWithMemoryTracking<Hash, Hash, Hashing> subquery_aliases;
};

using PreparedSetsPtr = std::shared_ptr<PreparedSets>;

/// A reference to a set that is being built by another task.
/// The difference from FutureSet is that this object can be used to wait for the set to be built in another thread.
using SharedSet = std::shared_future<SetPtr>;

/// This set cache is used to avoid building the same set multiple times. It is different from PreparedSets in way that
/// it can be used across multiple queries. One use case is when we execute the same mutation on multiple parts. In this
/// case each part is processed by a separate mutation task but they can share the same set.
class PreparedSetsCache
{
public:
    PreparedSetsCache() = default;

    /// A cache for the sets of one task that shares them through `shared_cache_` with the other tasks,
    /// e.g. a mutation of one part: see `findOrPromiseToBuild`.
    explicit PreparedSetsCache(std::shared_ptr<PreparedSetsCache> shared_cache_);

    /// Lookup for set in the cache.
    /// If it is found, get the future to be able to wait for the set to be built.
    /// Otherwise create a promise, build the set and set the promise value.
    ///
    /// A mutation task runs its pipeline with one thread, so while it waits for a set, the sets it has promised
    /// to build are not built. It could wait for a set that it builds itself (the same `IN` subquery inside two
    /// set subqueries gives two sets with the same key), or two tasks could wait for each other (each builds
    /// one set and waits for the set the other builds). So a task that has an unfinished build of its own does
    /// not wait for a set that is not built yet: it gets a promise that is not in the cache, and builds the set
    /// once more. A task waits only when it builds nothing, so the task it waits for is not waiting.
    std::variant<std::promise<SetPtr>, SharedSet> findOrPromiseToBuild(const String & key);

private:
    struct Entry
    {
        SharedSet future; /// Other tasks can wait for the set to be built.
    };

    /// The same as `findOrPromiseToBuild` of a cache without `shared_cache`; with a promise,
    /// `promised_future` is the future that the other tasks wait for.
    std::variant<std::promise<SetPtr>, SharedSet> findOrPromiseToBuildImpl(const String & key, SharedSet & promised_future);

    std::mutex cache_mutex;
    std::unordered_map<String, Entry> cache;

    /// If set, the sets are looked up there, and `own_builds` are the futures of the sets this task promised to build.
    const std::shared_ptr<PreparedSetsCache> shared_cache;
    std::vector<SharedSet> own_builds;
};

using PreparedSetsCachePtr = std::shared_ptr<PreparedSetsCache>;

}
