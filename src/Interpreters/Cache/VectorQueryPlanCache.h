#pragma once

#include <Common/CacheBase.h>
#include <Common/logger_useful.h>
#include <Core/Field.h>
#include <Interpreters/Context_fwd.h>
#include <Analyzer/IQueryTreeNode.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <Core/Block.h>
#include <Core/Types.h>
#include <DataTypes/DataTypePtr_fwd.h>
#include <Storages/MergeTree/DataVersion.h>
#include <base/UUID.h>

#include <array>
#include <optional>
#include <chrono>
#include <limits>
#include <vector>
#include <memory>
#include <unordered_map>
#include <unordered_set>

namespace DB
{

class IAST;
class IDataType;
using ASTPtr = boost::intrusive_ptr<IAST>;
struct Settings;

/// VectorQueryPlanCache stores reusable artifacts for one normalized SELECT shape:
///
/// 1. QueryPlan reuse: skip analysis and planning by rebinding literals into a cloned plan.
/// 2. QueryTree reuse (the fallback level): when the plan cannot be reused - a failed
///    snapshot refresh, a step that cannot be cloned, a failed constant rebinding - execution falls back to
///    a cloned analyzed `QueryTreeNode`. That skips the expensive identifier resolution and type
///    deduction, then re-plans against the current table snapshot, so it cannot freeze a
///    data-dependent shape or a stale snapshot.
///
/// Every entry is keyed by the normalized AST (so the key is only built after the AST exists) plus
/// the execution context that can affect planning semantics, such as the current database,
/// settings, user identity, and plan-cache feature switches. The cache is intentionally best-effort
/// rather than fully transactional: entries expire via TTL, and table changes invalidate matching
/// entries through a best-effort table-to-key reverse index maintained inside this class.
class VectorQueryPlanCache
{
public:
    /// How a literal reaches the analyzer, which decides how a cached constant is rebinded:
    /// a bare `[...]` array already holds an Array Field, while `cast('[...]', 'T')` holds the text.
    enum class LiteralKind : uint8_t
    {
        BareLiteral,   ///< plain ASTLiteral; the value is an Array Field.
        StringCast,    ///< cast('<array text>', '<Type>'); the value is a String holding array text.
    };

    /// How a String literal that materializes an Array is encoded.
    enum class ArrayStringForm : uint8_t { Text, Hex, Binary };

    struct ASTLiteralPosition
    {
        std::vector<UInt32> path;
        UInt32 parameter_index = std::numeric_limits<UInt32>::max();
        Int32 field_type = -1;
        DataTypePtr target_type;
        std::vector<String> function_list;
        String ast_path_name;
        String identifier_name;
        Int32 step_type = -1;

        /// ---- Query-tree level: anchors into the ORIGINAL AST ----
        /// `VectorQueryParameters::normalizedAST` no longer clones the AST (a 768-dimensional
        /// reference vector is an expensive Field to copy), so the positions must point at the
        /// nodes the analyzer will see. `literal` matches `ConstantNode::getOriginalAST()` of the
        /// node built from this literal; `enclosing` is the expression that produced it (e.g. the
        /// `cast(...)` node) and is the fallback anchor when analysis folds the expression.
        const IAST * literal = nullptr;
        const IAST * enclosing = nullptr;
        LiteralKind kind = LiteralKind::BareLiteral;
        ArrayStringForm string_form = ArrayStringForm::Text;
        /// Type text taken from the enclosing `cast` / `reinterpret`, resolved to a DataType only by
        /// `collectPlanMatchInfo` (a `DataTypeFactory` lookup per literal is not worth it on a hit).
        String target_type_name;
    };

    /// PlanConstantBinding identifies one mutable constant slot inside a cached QueryPlan.
    /// The binding tells QueryParameterizer how to reach the owning plan node, which
    /// ActionsDAG or QueryInfo payload to patch, and which runtime parameter index
    /// should be written back on a cache hit.
    struct PlanConstantBinding
    {
        std::vector<UInt32> plan_node_path;
        UInt32 parameter_index = 0;
        String dag_scope;
        UInt32 dag_node_index = 0;
        UInt32 parent_function_node_index = std::numeric_limits<UInt32>::max();
        String value_text;
        Int32 field_type = -1;
        /// Precise target type collected while the original plan is still fresh.
        /// Vector-query restore uses this to parse runtime array literals exactly
        /// once and then reuse the typed Field for both AST and plan replacement.
        DataTypePtr target_type;
    };

    /// Key is the stable identity of one reusable SELECT shape.
    ///
    /// Two executions may share the same cache entry only if they produce the same
    /// normalized SQL and run under the same planning-relevant environment. The key
    /// therefore excludes purely execution-time details but includes anything that may
    /// change table resolution, access rules, or generated plan structure.
    struct Key
    {
        const String query_string;              /// Normalized query string used as a stable key component (SETTINGS stripped).
        String current_database;                /// Current database to disambiguate unqualified identifiers.
        std::vector<std::pair<String, String>> relevant_settings; /// Deterministic (name, value) list of settings affecting the plan. Sorted for deterministic keys.

        const Block header;                      /// Output header (used only for query-result cache parity).
        String header_structure;                 /// Cached header structure string for cheap comparison (avoids repeated dumpStructure calls).
        std::optional<UUID> user_id;             /// User identity for security-sensitive queries.
        std::vector<UUID> current_user_roles;    /// Roles also affect access policies and therefore plan correctness. Sorted in constructor for deterministic keys.
        bool is_shared;                          /// Whether the cache entry is shared across users or private to a user.
        std::chrono::time_point<std::chrono::system_clock> expires_at; /// Per-entry TTL; stale entries are ignored.
        const String tag;                        /// Tag for selective invalidation (SYSTEM DROP QUERY PLAN CACHE TAG).
        /// Are the chunks in the entry compressed?
        /// (we could theoretically apply compression also to the totals and extremes but it's an obscure use case)
        const bool is_compressed;

        Key(String query_string_,
            const String & current_database_,
            const Settings & settings,
            Block header_,
            std::optional<UUID> user_id_,
            const std::vector<UUID> & current_user_roles_,
            bool is_shared_,
            std::chrono::time_point<std::chrono::system_clock> expires_at_,
            bool is_compressed);

        Key(String query_string_,
            const String & current_database_,
            const Settings & settings,
            std::optional<UUID> user_id_,
            const std::vector<UUID> & current_user_roles_);

        bool operator==(const Key & other) const;
    };

    /// A mutable `ConstantNode` inside the cached template tree that corresponds to one collected
    /// literal position. `node` points into the tree stored in the same entry, so the slot and its
    /// target share the entry lifetime (a slot relative to the caller's temporary tree would dangle
    /// and would not be a valid `cloneAndReplace` key for the stored clone).
    struct ConstantSlot
    {
        const IQueryTreeNode * node = nullptr;
        UInt32 parameter_index = 0;
        LiteralKind kind = LiteralKind::BareLiteral;
        Int32 field_type = -1;
        DataTypePtr target_type;
        ArrayStringForm string_form = ArrayStringForm::Text;
        /// Child-index path from the tree root to `node`. A hit navigates straight to the slot
        /// instead of traversing (and cloning) the whole template.
        std::vector<UInt32> path;
    };

    /// A `ColumnNode` whose column source is a table node of the same template. When the hit
    /// refreshes that table node, the column must follow the clone instead of keeping a weak
    /// pointer to the detached template node.
    struct TreeColumnReference
    {
        std::vector<UInt32> path;
        UInt32 table_index = 0;
    };

    /// Entry stores all reusable artifacts for one normalized SELECT shape.
    ///
    /// Some modes write only the query tree, some write both the tree and the QueryPlan, and a later
    /// write may merge missing components into an existing entry. `table_names` records the resolved
    /// source tables so mutating statements can invalidate only the affected cache entries instead
    /// of dropping the entire cache.
    struct Entry
    {
        std::shared_ptr<QueryPlan> plan_cache;  /// Cloned query plan stored for reuse.
        size_t plan_size = 0;                    /// Estimated plan size to charge cache usage.
        std::vector<ASTLiteralPosition> ast_literal_positions; /// Ordered ASTLiteral node positions for fast replacement.
        std::vector<PlanConstantBinding> plan_constant_bindings; /// QueryPlan constant-node positions for fast replacement.
        std::vector<String> table_names;         /// Canonical `db.table` names referenced by this cached SELECT entry.
        String query_access_info_cache;
        std::vector<TableDataVersion> table_data_versions; /// Data versions captured from every MergeTree read step.
        /// False when the plan contains a data source whose state cannot be versioned, or when
        /// versioning is disabled. `Auto` reuses such entries without a version check.
        bool data_versions_recorded = false;

        /// ---- Query-tree fallback level ----
        /// Read-only analyzed tree template. Each `TableNode` in it has its storage, lock and
        /// snapshot detached (see `TableNode::detachStorage`), because an entry must not keep a
        /// `StoragePtr` alive: it would hold the table hostage at shutdown and block `DROP`/`ALTER`.
        /// A hit re-resolves the storage from its `StorageID` and refreshes the snapshot.
        QueryTreeNodePtr tree;
        size_t tree_size = 0;                    /// Rough tree size estimate for cache accounting.
        std::vector<ConstantSlot> constant_slots;
        /// Restore positions recorded at write time: table nodes that need a fresh storage and
        /// column nodes that must follow the refreshed table clone.
        std::vector<std::vector<UInt32>> tree_table_paths;
        std::vector<TreeColumnReference> tree_column_references;
        size_t metadata_size = 0;                /// Rough size of the stored position/binding vectors.
    };

private:
    struct KeyHasher
    {
        size_t operator()(const Key & key) const;
    };

    struct EntryWeight
    {
        size_t operator()(const Entry & entry) const;
    };

    struct IsStale
    {
        bool operator()(const Key & key) const;
    };

    /// Access is checked by the Reader (owner and roles) after the lookup, so the cache policy
    /// itself does not reject entries.
    struct IsAccessible
    {
        bool operator()(const Key & /*key*/, const Key & /*entry_key*/) const { return true; }
    };

    using Cache = CacheBase<Key, Entry, KeyHasher, EntryWeight>;

public:
    class Writer
    {
    public:
        Writer(const Writer & other);

        /// Store a cloned QueryPlan snapshot into the entry currently being built.
        /// The writer owns the clone so the caller can keep mutating its original plan.
        /// Returns false when the plan was not stored: a text-index read, a source without a
        /// data version in a versioning mode, or a step that cannot be cloned.
        bool setPlan(QueryPlan & plan);
        /// Store a cloned AST snapshot's literal positions so the plan level can rebind constants.
        void setAstLiteralPositions(std::vector<ASTLiteralPosition> ast_literal_positions);
        /// Store the ordered QueryPlan constant map used during plan constant restoration.
        void setPlanConstantBindings(std::vector<PlanConstantBinding> plan_constant_bindings);
        /// Store the canonical table list used to invalidate cached plans when a table changes.
        void setTableNames(std::vector<String> table_names);
        void setQueryAccessInfo(String query_access_info);

        /// Query-tree fallback staging. Pure storage: the caller prepares the cloned tree (with
        /// every `TableNode` detached) and its constant slots, and passes the table names through
        /// `setTableNames` as the single source for both levels. Each setter adds a rough size
        /// estimate; no real sizing walk is done here.
        void setTree(QueryTreeNodePtr tree);
        void setConstantSlots(std::vector<ConstantSlot> constant_slots);
        void setTreeTablePaths(std::vector<std::vector<UInt32>> tree_table_paths);
        void setTreeColumnReferences(std::vector<TreeColumnReference> tree_column_references);

        /// Publish the finished entry if it satisfies admission checks such as build
        /// time, entry size, and cache-capacity quotas. Publication is atomic from
        /// the caller's perspective: the entry becomes visible only after all stored
        /// components and table mappings have been finalized.
        void finalizeWrite();

    private:
        std::mutex mutex;
        VectorQueryPlanCache & owner; /// Owning cache, used to rebuild reverse table mappings after publication.
        Cache & cache;          /// Underlying LRU/TTL container shared by all readers and writers.
        const Key key;          /// Immutable destination key for the entry being assembled.
        const size_t max_entry_size_in_bytes;
        const size_t max_entry_size_in_rows;
        const std::chrono::time_point<std::chrono::system_clock> query_start_time;
        const std::chrono::milliseconds min_plan_build_time;
        /// Whether entries are validated against table data versions. When enabled, versions are
        /// recorded if all sources are versionable; otherwise the plan is stored without versions
        /// and the reader reuses it without a check.
        const bool data_version_check;
        Cache::MappedPtr query_plan TSA_GUARDED_BY(mutex) = std::make_shared<VectorQueryPlanCache::Entry>(); /// Entry under construction.
        std::atomic<bool> skip_insert = false; /// Future guard for admission short-circuiting.
        std::atomic<bool> was_finalized = false; /// Prevents publishing the same writer twice. Atomic for thread-safe copy.
        LoggerPtr logger = getLogger("VectorQueryPlanCacheWriter");

        Writer(
            VectorQueryPlanCache & owner_,
            Cache & cache_,
            const Key & key_,
            size_t max_entry_size_in_bytes_, size_t max_entry_size_in_rows_,
            std::chrono::milliseconds min_plan_build_time_,
            bool data_version_check_);

        friend class VectorQueryPlanCache;
    };

    class Reader
    {
    public:
        /// Cheap existence checks used before attempting to clone cached objects.
        /// These calls avoid cloning large QueryPlan / QueryTreeNode objects when the key is absent.
        bool hasCacheEntryForKey(bool update_profile_events = true) const;
        /// True when the entry carries a query-tree template (the plan-cache miss fallback).
        bool hasTreeCacheEntryForKey() const;

        /// Return a cloned QueryPlan snapshot. The caller receives ownership of the clone
        /// and can safely patch constants without mutating the cache entry itself.
        QueryPlanPtr getPlan();
        /// Return the AST literal map associated with the cache entry.
        const std::vector<ASTLiteralPosition> & getAstLiteralPositions() const;
        /// Return the QueryPlan constant map associated with the cache entry.
        const std::vector<PlanConstantBinding> & getPlanConstantBindings() const;
        String getQueryAccessInfo();

        /// Validate the cached plan against the current data versions of all referenced tables.
        /// Returns true when the plan may be reused. Always true when the check is disabled and
        /// for entries stored without versions.
        bool isDataVersionValid(const Settings & settings, const ContextPtr & context) const;

        /// Query-tree fallback accessors. The reader hands out the immutable tree template and its
        /// constant slots; rebinding the constants is done by the caller (`VectorQueryParameters`),
        /// so the cache stays a plain store.
        const QueryTreeNodePtr & getTree() const { return tree; }
        const std::vector<ConstantSlot> & getConstantSlots() const { return constant_slots; }
        const std::vector<std::vector<UInt32>> & getTreeTablePaths() const { return tree_table_paths; }
        const std::vector<TreeColumnReference> & getTreeColumnReferences() const { return tree_column_references; }

    private:
        /// The reader snapshots the shared entry under VectorQueryPlanCache::mutex and then
        /// releases that mutex immediately. After construction, clones are produced from
        /// the reader-local shared_ptr snapshots, not from the cache map itself.
        Reader(Cache & cache_, const Key & key, const std::lock_guard<std::mutex> &);

        std::shared_ptr<QueryPlan> plan; /// Snapshot of plan entry for this reader instance.
        std::vector<ASTLiteralPosition> ast_literal_positions;
        std::vector<PlanConstantBinding> plan_constant_bindings;
        Cache::MappedPtr entry_mapped;   /// Underlying cache entry for AnalysisResult reuse.
        size_t plan_size = 0;            /// Size of the plan for deferred statistics counting.
        std::vector<TableDataVersion> table_data_versions;
        bool data_versions_recorded = false;
        /// Query-tree fallback snapshot (mirrors the writer-side tree payload).
        QueryTreeNodePtr tree;
        std::vector<ConstantSlot> constant_slots;
        std::vector<std::vector<UInt32>> tree_table_paths;
        std::vector<TreeColumnReference> tree_column_references;
        size_t tree_size = 0;
        size_t metadata_size = 0;
        LoggerPtr logger = getLogger("VectorQueryPlanCacheReader");
        String query_access_info;
        friend class VectorQueryPlanCache;
    };

    VectorQueryPlanCache(size_t max_size_in_bytes, size_t max_entries, size_t max_entry_size_in_bytes_, size_t max_entry_size_in_rows_);

    /// Update the cache-wide capacity limits and per-entry admission thresholds.
    void updateConfiguration(size_t max_size_in_bytes, size_t max_entries, size_t max_entry_size_in_bytes_, size_t max_entry_size_in_rows_);

    Reader createReader(const Key & key);
    /// May replace the reader after waiting. Use its bindings with the returned clone.
    QueryPlanPtr restorePlan(const Key & key, Reader & reader, const ContextPtr & context);
    Writer createWriter(
        const Key & key,
        std::chrono::milliseconds min_plan_build_time,
        size_t max_query_plan_cache_size_in_bytes_quota,
        size_t max_query_cache_entries_quota,
        bool data_version_check);

    void clear(const std::optional<String> & tag);
    /// Drop one entry. Used when a cached plan is rejected by data version validation
    /// so the following replan can publish a fresh entry.
    void remove(const Key & key);

    /// Remove every entry whose cached SELECT depends on one of the provided tables.
    /// Table names must be canonical `db.table` strings.
    void clearByTables(const std::vector<String> & table_names);

    /// Same as `clearByTables`, but only for entries stored without data versions. `Auto` uses it
    /// for DML: versioned entries detect the change themselves, so they must survive to be refreshed.
    void clearUnversionedByTables(const std::vector<String> & table_names);
    /// Remove every entry that depends on any table inside one of the provided databases.
    /// This is used for broad DDL such as DROP/RENAME/ALTER DATABASE or TRUNCATE ALL TABLES.
    void clearByDatabases(const std::vector<String> & database_names);
    /// Inspect a mutating query AST and invalidate every cached SELECT that depends on
    /// the affected table(s) or database(s) before the mutation executes.
    static void invalidateByQuery(const ASTPtr & ast, ContextPtr context);

    /// Extract canonical `db.table` names from a SELECT AST so cache entries can be
    /// invalidated later when any referenced source table changes.
    static std::vector<String> collectTableNames(const ASTPtr & ast, ContextPtr context);

    /// Cheap AST-text analysis used to decide whether a query may be cached: whether it reads at
    /// least one literal table and whether any of them lives in the `system` database. Resolving
    /// the tables through DatabaseCatalog would cost more than the hit path, so this only reads
    /// identifier text (qualified names are parsed as `ASTTableIdentifier`).
    struct QueryTableAnalysis
    {
        bool has_table_source = false;
        bool has_system_table = false;
    };
    static QueryTableAnalysis analyzeQueryTables(const ASTPtr & ast, const String & current_database);

    /// Cache restore currently depends on a stable literal order. Queries with
    /// subqueries may reorder constants during optimization, so cache writes for
    /// those statements are skipped.
    static bool containsSubquery(const ASTPtr & ast);

    /// True when the SELECT has a JOIN. A constant used by a join query can reach the plan through
    /// several independent expressions (the join condition, the projection, the sort key), and a
    /// restore that rebinds only some of them would run with mixed values, so join queries are not
    /// cached until that is handled.
    static bool containsJoin(const ASTPtr & ast);

    /// True when the plan reads at least one MergeTree table. Such plans need a pre-optimization
    /// copy because the optimizer may consume the literals used to bind the plan to a normalized
    /// query text (the vector-search rewrite does this with the reference-vector literal).
    static bool planHasMergeTreeRead(const QueryPlan & plan);


    /// `Auto` restore: keep the structure of a cached plan and refresh only the data-related state
    /// of every MergeTree read step. Returns false as soon as one read step cannot be refreshed
    /// safely (or the plan has no refreshable read step), so the caller can rebuild the plan.
    static bool refreshDataSnapshots(QueryPlan & plan, const ContextPtr & context);


private:
    /// Reverse lookup from canonical `db.table` name to every cache key whose entry
    /// currently depends on that table. The map is rebuilt after publication/removal
    /// instead of being updated incrementally in many scattered call sites, which keeps
    /// executeQuery and the interpreters simpler.
    using TableKeys = std::map<String, std::unordered_set<Key, KeyHasher>>;

    /// Rebuild the reverse table-to-key index from the current cache contents.
    /// Callers must hold `mutex` because `table_to_keys` is guarded by that mutex.
    void rebuildTableMappings() TSA_REQUIRES(mutex);

    std::shared_ptr<Cache> cache;       /// Underlying cache storage with LRU + TTL policy.
    mutable std::mutex mutex;
    std::array<std::mutex, 256> refresh_mutexes;

    TableKeys table_to_keys TSA_GUARDED_BY(mutex); /// Reverse invalidation index for per-table cache drops.

    size_t max_entry_size_in_bytes TSA_GUARDED_BY(mutex) = 0;
    size_t max_entry_size_in_rows TSA_GUARDED_BY(mutex) = 0;

    friend class StorageSystemQueryCache;
};

using VectorQueryPlanCachePtr = std::shared_ptr<VectorQueryPlanCache>;
using VectorQueryPlanCacheWriter = VectorQueryPlanCache::Writer;
using VectorQueryPlanCacheReader = VectorQueryPlanCache::Reader;

}
