#pragma once

#include <set>

#include <Core/Names.h>
#include <Core/ResultColumnOrigin.h>
#include <Interpreters/Context_fwd.h>
#include <Interpreters/StorageID.h>
#include <Parsers/IASTHash.h>
#include <Storages/ColumnDefault.h>
#include <Common/CacheBase.h>
#include <Common/SipHash.h>

#include <mutex>
#include <string>
#include <string_view>
#include <vector>

namespace DB
{

struct Settings;

/// Identifies a cached query plan. Two queries with the same key can safely share a cached plan.
struct QueryPlanCacheKey
{
    /// 128-bit hash of `ast_identity`, used only by the hasher.
    IASTHash ast_hash;

    /// Exact one-line representation of the normalized AST. It contains secrets and must never
    /// be exposed through logs or system tables.
    String ast_identity;

    /// Session current database used to resolve unqualified identifiers, including table names
    /// in `additional_table_filters`.
    String current_database;

    /// SipHash of plan-affecting settings only (see SemanticSettings).
    UInt64 semantic_settings_hash = 0;

    bool operator==(const QueryPlanCacheKey & other) const;
};

/// Information collected before query analysis. It is safe to use for cache lookup,
/// but a found entry still needs dependency validation before execution.
struct QueryPlanCacheLookupContext
{
    QueryPlanCacheKey key;
    StorageID storage_id = StorageID::createEmpty();

    /// The query contains a wildcard (`*`, `t.*`, `COLUMNS(...)`) that the analyzer expands into the
    /// table columns existing at planning time. Such an entry depends on the full list of table columns.
    bool has_wildcard = false;

    /// Every identifier name in the query, together with each contiguous run of the parts of a compound
    /// identifier (`t.b.c` adds `t`, `b`, `c`, `t.b`, `b.c` and `t.b.c`). A table column with one of these
    /// names can change how the identifier is resolved: a new column `b` shadows `WITH 100 AS b` under
    /// `prefer_column_name_to_alias`. So the entry depends on which of these names are table columns.
    std::set<String> identifier_names;
};

/// The part of a column definition that can affect a cached read plan. Comments, codecs,
/// statistics and TTLs are intentionally excluded because they do not change read semantics.
struct QueryPlanCacheColumnDependency
{
    String name;
    String type;
    ColumnDefaultKind default_kind = ColumnDefaultKind::Default;
    String default_expression;
    bool ephemeral_default = false;

    bool operator==(const QueryPlanCacheColumnDependency & other) const = default;
};

/// A top-level table column recorded in `QueryPlanCacheStorageDependency::table_columns`.
struct QueryPlanCacheTableColumn
{
    String name;
    /// The full type of the column: a compound matcher such as `t.*` or `t.COLUMNS(...)` expands the
    /// elements of a `Tuple` column, so a changed tuple layout changes the query result.
    String type;
    ColumnDefaultKind default_kind = ColumnDefaultKind::Default;

    bool operator==(const QueryPlanCacheTableColumn & other) const = default;
};

/// Storage contract captured from every universalized `ReadFromTableStep`.
struct QueryPlanCacheStorageDependency
{
    String table_name;
    String engine_name;
    std::vector<QueryPlanCacheColumnDependency> columns;
    /// Names, types and kinds of all table columns in declaration order for queries with a wildcard (see
    /// `QueryPlanCacheLookupContext::has_wildcard`): the wildcard is expanded into a subset of them (or
    /// into the elements of a `Tuple` column) at planning time, so an added, dropped, renamed or reordered
    /// column (or a changed column type or kind) invalidates the entry. For other queries, only the table columns whose names occur among the
    /// query identifiers (`QueryPlanCacheLookupContext::identifier_names`), so a new column that could
    /// change identifier resolution invalidates the entry, while an unrelated one does not.
    std::vector<QueryPlanCacheTableColumn> table_columns;
    String sorting_key;
    String partition_key;
    String primary_key;
    String sampling_key;
    std::vector<bool> sorting_key_reverse_flags;
    /// Table constraints (`CHECK` and `ASSUME`): with `optimize_using_constraints` the analyzer removes
    /// predicates implied by them and substitutes columns, so a cached plan depends on them.
    String constraints;

    bool operator==(const QueryPlanCacheStorageDependency & other) const = default;
};

/// A serialized query plan stored in the cache.
struct QueryPlanCacheEntry
{
    /// Binary-serialized `QueryPlan` bytes.
    std::string serialized_plan;

    /// Columns selected by query semantics. This can be empty for queries such as `SELECT count()`.
    Names selected_columns;

    /// Physical columns read by the cached plan, including the ones used only by filters such as
    /// `PREWHERE`. They are used for dependency validation and query-access logging, but not as an
    /// additional privilege requirement.
    Names read_columns;

    /// Columns that the planner resolves away but that still require the SELECT privilege, e.g. `ALIAS`
    /// columns inlined into `PREWHERE` and `indexHint` arguments (see `TableExpressionData::getAccessCheckedColumnsNames`).
    /// They are part of the dependencies of the entry and are rechecked for access on a hit.
    Names access_checked_columns;

    /// Planner/storage dependencies captured from universalized read leaves.
    std::vector<QueryPlanCacheStorageDependency> dependencies;

    /// Ordinary functions of the analyzed query, including the ones folded into constants. They are created again
    /// on a hit to check the access rights they need (see `checkFunctionsForQueryPlanCacheHit`).
    Names functions;

    /// Where the result columns come from (see `InterpreterSelectQueryAnalyzer::getResultColumnOrigins`).
    /// They are computed during analysis, which a hit skips, so they are restored from the entry.
    ResultColumnOrigins result_column_origins;

    /// Approximate key bytes charged to the cache entry weight.
    size_t key_size_in_bytes = 0;

    /// Whether the plan-level thread limit of the cached plan is the memory-limited `max_threads` of
    /// the warm-up query (rather than e.g. 1 chosen for a trivial `LIMIT`). Neither `max_threads` nor
    /// the free memory is part of the key, so on a hit such a limit is recomputed for the current query.
    bool max_threads_follows_settings = false;
};

/// Hasher for `QueryPlanCacheKey`. The exact AST identity is checked by `operator==`.
struct QueryPlanCacheKeyHasher
{
    size_t operator()(const QueryPlanCacheKey & key) const;
};

struct QueryPlanCacheEntryWeight
{
    size_t operator()(const QueryPlanCacheEntry & entry) const
    {
        size_t weight = entry.serialized_plan.size() + entry.key_size_in_bytes;
        for (const auto & column : entry.selected_columns)
            weight += column.size();
        for (const auto & column : entry.read_columns)
            weight += column.size();
        for (const auto & column : entry.access_checked_columns)
            weight += column.size();
        for (const auto & function : entry.functions)
            weight += function.size();
        for (const auto & origin : entry.result_column_origins)
            weight += origin.database.size() + origin.table.size() + origin.org_table.size() + origin.column.size();
        for (const auto & dependency : entry.dependencies)
        {
            weight += dependency.table_name.size();
            weight += dependency.engine_name.size();
            weight += dependency.sorting_key.size();
            weight += dependency.partition_key.size();
            weight += dependency.primary_key.size();
            weight += dependency.sampling_key.size();
            weight += dependency.sorting_key_reverse_flags.size();
            weight += dependency.constraints.size();
            for (const auto & column : dependency.table_columns)
                weight += column.name.size() + column.type.size();
            for (const auto & column : dependency.columns)
            {
                weight += column.name.size();
                weight += column.type.size();
                weight += column.default_expression.size();
            }
        }
        return weight;
    }
};

/// Thread-safe LRU/SLRU cache mapping `QueryPlanCacheKey` to `QueryPlanCacheEntry`.
class QueryPlanCache : private CacheBase<QueryPlanCacheKey, QueryPlanCacheEntry, QueryPlanCacheKeyHasher, QueryPlanCacheEntryWeight>
{
private:
    using Base = CacheBase<QueryPlanCacheKey, QueryPlanCacheEntry, QueryPlanCacheKeyHasher, QueryPlanCacheEntryWeight>;

public:
    using Cache = Base;
    using typename Base::MappedPtr;

    QueryPlanCache(size_t max_size_in_bytes, size_t max_entries);

    void updateConfiguration(size_t max_size_in_bytes, size_t max_entries);

    MappedPtr get(const QueryPlanCacheKey & key);
    void set(const QueryPlanCacheKey & key, QueryPlanCacheEntry entry);

    void clear();
    size_t sizeInBytes() const;
    size_t count() const;

private:
    mutable std::mutex configuration_mutex;
    size_t configured_max_size TSA_GUARDED_BY(configuration_mutex);
    size_t configured_max_entries TSA_GUARDED_BY(configuration_mutex);
};

using QueryPlanCachePtr = std::shared_ptr<QueryPlanCache>;

struct SemanticSettings
{
    static UInt64 computeHash(const Settings & settings);
};

bool isSettingIgnoredInQueryPlanCache(std::string_view setting_name);

}
