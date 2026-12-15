#include <Interpreters/Cache/QueryResultCache.h>

#include <Interpreters/Cache/QueryResultCacheOnDisk.h>
#include <Functions/FunctionFactory.h>
#include <Functions/UserDefined/UserDefinedSQLFunctionFactory.h>
#include <Functions/UserDefined/UserDefinedExecutableFunctionFactory.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/InDepthNodeVisitor.h>
#include <Interpreters/ProcessList.h>
#include <Parsers/ASTColumnsTransformers.h>
#include <Parsers/ASTCreateFunctionWithDriverQuery.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTSelectQuery.h>
#include <Parsers/ASTSelectIntersectExceptQuery.h>
#include <Parsers/ASTSelectWithUnionQuery.h>
#include <Parsers/ASTSetQuery.h>
#include <Parsers/ASTQueryWithOutput.h>
#include <Parsers/ASTSubquery.h>
#include <Parsers/ASTTablesInSelectQuery.h>
#include <Parsers/ASTWithAlias.h>
#include <Parsers/IAST.h>
#include <Parsers/IParser.h>
#include <Parsers/TokenIterator.h>
#include <Parsers/parseDatabaseAndTableName.h>
#include <Columns/IColumn.h>
#include <QueryPipeline/SizeLimits.h>
#include <Common/ProfileEvents.h>
#include <Common/CurrentMetrics.h>
#include <Common/FailPoint.h>
#include <Common/SipHash.h>
#include <Common/TTLCachePolicy.h>
#include <Common/formatReadable.h>
#include <Common/quoteString.h>
#include <Common/saturatedDuration.h>
#include <Core/Settings.h>
#include <base/defines.h> /// chassert


namespace ProfileEvents
{
    extern const Event QueryCacheHits;
    extern const Event QueryCacheMisses;
    extern const Event QueryCacheWaits;
    extern const Event QueryCacheOnDiskHits;
    extern const Event QueryCacheOnDiskMisses;
    extern const Event QueryCacheOnDiskReadBytes;
    extern const Event QueryCacheAgeSeconds;
    extern const Event QueryCacheReadRows;
    extern const Event QueryCacheReadBytes;
    extern const Event QueryCacheWrittenRows;
    extern const Event QueryCacheWrittenBytes;
}

namespace CurrentMetrics
{
    extern const Metric QueryCacheBytes;
    extern const Metric QueryCacheEntries;
}

namespace DB
{
namespace Setting
{
    extern const SettingsBool enable_reads_from_query_cache;
    extern const SettingsBool enable_writes_to_query_cache;
    extern const SettingsBool extremes;
    extern const SettingsString obfuscate_seed;
    extern const SettingsString query_cache_on_disk_cache_name;
    extern const SettingsUInt64 max_result_bytes;
    extern const SettingsUInt64 max_result_rows;
    extern const SettingsQueryResultCacheNondeterministicFunctionHandling query_cache_nondeterministic_function_handling;
    extern const SettingsQueryResultCacheSystemTableHandling query_cache_system_table_handling;
    extern const SettingsString query_cache_tag;
    extern const SettingsOverflowMode distinct_overflow_mode;
    extern const SettingsOverflowModeGroupBy group_by_overflow_mode;
    extern const SettingsOverflowMode join_overflow_mode;
    extern const SettingsOverflowMode read_overflow_mode;
    extern const SettingsOverflowMode read_overflow_mode_leaf;
    extern const SettingsOverflowMode result_overflow_mode;
    extern const SettingsOverflowMode set_overflow_mode;
    extern const SettingsOverflowMode sort_overflow_mode;
    extern const SettingsOverflowMode timeout_overflow_mode;
    extern const SettingsOverflowMode transfer_overflow_mode;
}

namespace FailPoints
{
    extern const char query_result_cache_herd_registration_fail[];
    extern const char query_result_cache_herd_key_copy_fail[];
}

namespace ErrorCodes
{
    extern const int FAULT_INJECTED;
    extern const int QUERY_CACHE_USED_WITH_NONDETERMINISTIC_FUNCTIONS;
    extern const int QUERY_CACHE_USED_WITH_SYSTEM_TABLE;
    extern const int QUERY_CACHE_USED_WITH_NON_THROW_OVERFLOW_MODE;
}

namespace
{

struct HasNonDeterministicFunctionsMatcher
{
    struct Data
    {
        const ContextPtr context;
        bool has_non_deterministic_functions = false;
    };

    static bool needChildVisit(const ASTPtr &, const ASTPtr &) { return true; }

    static void visit(const ASTPtr & node, Data & data)
    {
        if (data.has_non_deterministic_functions)
            return;

        if (const auto * select = node->as<ASTSelectQuery>(); select && select->shuffle)
        {
            data.has_non_deterministic_functions = true;
            return;
        }

        if (const auto * function = node->as<ASTFunction>())
            visitFunction(function->name, data);
        /// The function of `APPLY(f)` is a name in the transformer, as the name of a function is in `ASTFunction`:
        /// there is no node of this function among the children. The function of `APPLY(x -> f(x))` is.
        else if (const auto * apply = node->as<ASTColumnsApplyTransformer>(); apply && !apply->func_name.empty())
            visitFunction(apply->func_name, data);
    }

    static void visitFunction(const String & name, Data & data)
    {
        /// The `eval` table function hides its real query inside an opaque string argument, so the
        /// generated query cannot be inspected here. Treat it as non-deterministic (and, in
        /// HasSystemTablesMatcher, as touching a system table) to keep such queries out of the cache,
        /// e.g. `eval('SELECT now()')` must not be cached as if it were deterministic.
        if (name == "eval")
        {
            data.has_non_deterministic_functions = true;
            return;
        }
        if (const auto func = FunctionFactory::instance().tryGet(name, data.context))
        {
            if (!func->isDeterministic())
                data.has_non_deterministic_functions = true;
            return;
        }
        if (const auto udf_sql = UserDefinedSQLFunctionFactory::instance().tryGet(name))
        {
            /// Driver-created executable functions are also persisted in the SQL-object storage,
            /// but their determinism is described by the generated executable UDF configuration checked below.
            if (!udf_sql->as<ASTCreateFunctionWithDriverQuery>())
            {
                /// ClickHouse currently doesn't know if SQL-based UDFs are deterministic or not. We must assume they are non-deterministic.
                data.has_non_deterministic_functions = true;
                return;
            }
        }
        if (const auto udf_executable = UserDefinedExecutableFunctionFactory::tryGet(name, data.context))
        {
            if (!udf_executable->isDeterministic())
                data.has_non_deterministic_functions = true;
            return;
        }
    }
};

struct HasSystemTablesMatcher
{
    struct Data
    {
        const ContextPtr context;
        bool has_system_tables = false;
    };

    static bool needChildVisit(const ASTPtr &, const ASTPtr &) { return true; }

    static void visit(const ASTPtr & node, Data & data)
    {
        if (data.has_system_tables)
            return;

        String database_table; /// or whatever else we get, e.g. just a table

        /// SELECT [...] FROM <table>
        if (const auto * table_identifier = node->as<ASTTableIdentifier>())
        {
            database_table = table_identifier->name();
        }
        /// SELECT [...] FROM clusterAllReplicas(<cluster>, <table>)
        else if (const auto * identifier = node->as<ASTIdentifier>())
        {
            database_table = identifier->name();
        }
        /// SELECT [...] FROM clusterAllReplicas(<cluster>, '<table>')
        /// This SQL syntax is quite common but we need to be careful. A naive attempt to cast 'node' to an ASTLiteral will be too general
        /// and introduce false positives in queries like
        ///     'SELECT * FROM users WHERE name = 'system.metrics' SETTINGS use_query_cache = true;'
        /// Therefore, make sure we are really in `clusterAllReplicas`. EXPLAIN AST for
        ///     'SELECT * FROM clusterAllReplicas('default', system.one) SETTINGS use_query_cache = 1'
        /// returns:
        ///     [...]
        ///     Function clusterAllReplicas (children 1)
        ///       ExpressionList (children 2)
        ///         Literal 'test_shard_localhost'
        ///         Literal 'system.one'
        ///     [...]
        else if (const auto * function = node->as<ASTFunction>())
        {
            /// See HasNonDeterministicFunctionsMatcher: the query behind `eval` is opaque here, so
            /// conservatively assume it may read a system table (e.g. `eval('SELECT * FROM system.processes')`).
            if (function->name == "eval")
            {
                data.has_system_tables = true;
                return;
            }
            if (function->name == "clusterAllReplicas")
            {
                const ASTs & function_children = function->children;
                if (!function_children.empty())
                {
                    if (const auto * expression_list = function_children[0]->as<ASTExpressionList>())
                    {
                        const ASTs & expression_list_children = expression_list->children;
                        if (expression_list_children.size() >= 2)
                        {
                            if (const auto * literal = expression_list_children[1]->as<ASTLiteral>())
                            {
                                const auto & value = literal->value;
                                database_table = fieldToString(value);
                            }
                        }
                    }
                }
            }
        }

        Tokens tokens(database_table.c_str(), database_table.c_str() + database_table.size(), /*max_query_size*/ 2048, /*skip_insignificant*/ true);
        IParser::Pos pos(tokens, /*max_depth*/ 42, /*max_backtracks*/ 42);
        Expected expected;
        String database;
        String table;
        bool successfully_parsed = parseDatabaseAndTableName(pos, expected, database, table);
        if (successfully_parsed)
            if (DatabaseCatalog::isPredefinedDatabase(database))
                data.has_system_tables = true;
    }
};

using HasNonDeterministicFunctionsVisitor = InDepthNodeVisitor<HasNonDeterministicFunctionsMatcher, true>;
using HasSystemTablesVisitor = InDepthNodeVisitor<HasSystemTablesMatcher, true>;

}

/// Returns the context a (sub)query runs with after its query-level `SETTINGS` clause has been applied
/// to `context`, in the same way as `applyQueryLevelSettings` in `QueryTreeBuilder` does when it builds
/// the context of the nested query. The whole clause is replayed, not only `obfuscate_seed`: other
/// settings decide whether the seed assignment is allowed at all - e.g. `readonly = 1` before it makes
/// the constraints drop it - and `profile` can change the seed too.
static ContextPtr applyQueryLevelSettings(const ASTPtr & settings_ast, const ContextPtr & context)
{
    const auto * set_query = settings_ast ? settings_ast->as<ASTSetQuery>() : nullptr;
    if (!set_query || (set_query->changes.empty() && set_query->default_settings.empty()))
        return context;

    auto updated_context = Context::createCopy(context);
    updated_context->applyNestedQuerySettingsClamped(set_query->changes, set_query->default_settings);
    return updated_context;
}

/// The `obfuscate` table function with an empty seed derives a fresh random seed per execution
/// (see `ObfuscateStep`), so its result is non-deterministic and must not be cached. A non-empty
/// `obfuscate_seed` makes the output reproducible and therefore cacheable. The setting can be
/// overridden by the SETTINGS clause of any enclosing (sub)query, and that override is what the
/// table function effectively runs with, so track the effective value while descending into the AST.
static bool hasNonDeterministicObfuscate(const ASTPtr & node, ContextPtr context)
{
    if (!node)
        return false;

    /// A query-level `SETTINGS` clause governs the whole (sub)query it belongs to, including the
    /// parts of the AST that syntactically precede it, so it has to be applied before descending
    /// into the children. There are three places that can carry it:
    ///  - `ASTQueryWithOutput::settings_ast` - the top-level query, including the form after `FORMAT`;
    ///  - `ASTSelectQuery::settings()` - a plain `SELECT`;
    ///  - the *last* arm of a `UNION` - in every nested position the parser leaves a trailing
    ///    union-level clause there instead of filling `settings_ast`. After
    ///    `SelectIntersectExceptQueryVisitor` has normalized the arms, the same carrier can be nested
    ///    into `ASTSelectIntersectExceptQuery` nodes (see `ASTSelectIntersectExceptQuery::getTrailingSettings`),
    ///    and it governs every node on the way to it.
    if (const auto * query_with_output = node->as<ASTQueryWithOutput>())
        context = applyQueryLevelSettings(query_with_output->settings_ast, context);

    if (const auto * select_with_union = node->as<ASTSelectWithUnionQuery>())
    {
        const auto & arms = select_with_union->list_of_selects->children;
        if (!arms.empty())
            context = applyQueryLevelSettings(ASTSelectIntersectExceptQuery::getTrailingSettings(arms.back()), context);
    }

    /// Check the intersect/except node before the plain-select check: it inherits `ASTSelectQuery`,
    /// but its query-level clause lives on its last operand, not on the node itself.
    if (const auto * intersect_except = node->as<ASTSelectIntersectExceptQuery>())
    {
        const auto & operands = intersect_except->children;
        if (!operands.empty())
            context = applyQueryLevelSettings(ASTSelectIntersectExceptQuery::getTrailingSettings(operands.back()), context);
    }

    if (const auto * select = node->as<ASTSelectQuery>())
        context = applyQueryLevelSettings(select->settings(), context);

    if (const auto * function = node->as<ASTFunction>())
        if (function->name == "obfuscate" && context->getSettingsRef()[Setting::obfuscate_seed].value.empty())
            return true;

    for (const auto & child : node->children)
        if (hasNonDeterministicObfuscate(child, context))
            return true;

    return false;
}

/// Does AST contain non-deterministic functions like rand() and now()?
static bool astContainsNonDeterministicFunctions(ASTPtr ast, ContextPtr context)
{
    HasNonDeterministicFunctionsMatcher::Data finder_data{context};
    HasNonDeterministicFunctionsVisitor(finder_data).visit(ast);
    return finder_data.has_non_deterministic_functions
        || hasNonDeterministicObfuscate(ast, context);
}

/// Does AST contain system tables like "system.processes"?
static bool astContainsSystemTables(ASTPtr ast, ContextPtr context)
{
    HasSystemTablesMatcher::Data finder_data{context};
    HasSystemTablesVisitor(finder_data).visit(ast);
    return finder_data.has_system_tables;
}

bool canWriteToQueryResultCacheInMemory(ContextPtr context)
{
    if (!context->getSettingsRef()[Setting::enable_writes_to_query_cache])
        return false;
    QueryResultCachePtr query_result_cache = context->getQueryResultCache();
    return query_result_cache && query_result_cache->canStoreEntries();
}

bool canWriteToQueryResultCacheOnDisk(ContextPtr context, QueryResultCacheOnDiskPtr on_disk_cache)
{
    if (!on_disk_cache || !on_disk_cache->writesEnabled())
        return false;
    QueryResultCachePtr query_result_cache = context->getQueryResultCache();
    return query_result_cache && query_result_cache->entrySizeLimitsAllowEntries();
}

bool canServeQueryResultCacheHerdWaiters(ContextPtr context, QueryResultCacheOnDiskPtr on_disk_cache)
{
    if (context->getSettingsRef()[Setting::enable_reads_from_query_cache] && canWriteToQueryResultCacheInMemory(context))
        return true;
    return on_disk_cache && on_disk_cache->readsEnabled() && canWriteToQueryResultCacheOnDisk(context, on_disk_cache);
}

void setQueryResultCacheHerdBackends(QueryResultCache::CoalescingKey & key, ContextPtr context, QueryResultCacheOnDiskPtr on_disk_cache)
{
    const Settings & settings = context->getSettingsRef();
    key.serve_from_memory = settings[Setting::enable_reads_from_query_cache] && canWriteToQueryResultCacheInMemory(context);
    key.on_disk_cache_name.clear();
    if (on_disk_cache && on_disk_cache->readsEnabled() && canWriteToQueryResultCacheOnDisk(context, on_disk_cache))
        key.on_disk_cache_name = settings[Setting::query_cache_on_disk_cache_name];
}

bool hasQueryResultCacheWriteBackend(ContextPtr context, QueryResultCacheOnDiskPtr on_disk_cache)
{
    /// Judge both backends by what can actually receive a write, not by the raw settings: an in-memory cache with zero limits
    /// (e.g. in `clickhouse-local`) or a configured but unavailable on-disk backend (e.g. a filesystem cache which is not initialized
    /// yet), or a maximum entry size of 0, never stores anything, so it must not trigger the checks which protect against storing
    /// wrong results.
    return canWriteToQueryResultCacheInMemory(context) || canWriteToQueryResultCacheOnDisk(context, on_disk_cache);
}

bool checkCanWriteQueryResultCache(
    ASTPtr ast, ContextPtr context, QueryResultCacheOnDiskPtr on_disk_cache, bool skip_context_check, bool throw_on_error)
{
    const Settings & settings = context->getSettingsRef();

    if ((skip_context_check || context->getCanUseQueryResultCache()) && hasQueryResultCacheWriteBackend(context, on_disk_cache))
    {
        const bool ast_contains_nondeterministic_functions = astContainsNonDeterministicFunctions(ast, context);
        const bool ast_contains_system_tables = astContainsSystemTables(ast, context);

        const QueryResultCacheNondeterministicFunctionHandling nondeterministic_function_handling
            = settings[Setting::query_cache_nondeterministic_function_handling];
        const QueryResultCacheSystemTableHandling system_table_handling = settings[Setting::query_cache_system_table_handling];

        if (ast_contains_nondeterministic_functions && nondeterministic_function_handling == QueryResultCacheNondeterministicFunctionHandling::Throw)
        {
            if (!throw_on_error)
                return false;
            throw Exception(ErrorCodes::QUERY_CACHE_USED_WITH_NONDETERMINISTIC_FUNCTIONS,
                "The query result was not cached because the query contains a non-deterministic function."
                " Use setting `query_cache_nondeterministic_function_handling = 'save'` or `= 'ignore'` to cache the query result regardless, or omit caching");
        }

        if (ast_contains_system_tables && system_table_handling == QueryResultCacheSystemTableHandling::Throw)
        {
            if (!throw_on_error)
                return false;
            throw Exception(ErrorCodes::QUERY_CACHE_USED_WITH_SYSTEM_TABLE,
                "The query result was not cached because the query contains a system table."
                " Use setting `query_cache_system_table_handling = 'save'` or `= 'ignore'` to cache the query result regardless, or omit caching");
        }

        if ((!ast_contains_nondeterministic_functions || nondeterministic_function_handling == QueryResultCacheNondeterministicFunctionHandling::Save)
            && (!ast_contains_system_tables || system_table_handling == QueryResultCacheSystemTableHandling::Save))
            return true;
    }

    return false;
}

void throwIfQueryResultCacheUsedWithNonThrowOverflowMode(const Settings & settings)
{
    if (settings[Setting::read_overflow_mode] != OverflowMode::THROW
        || settings[Setting::read_overflow_mode_leaf] != OverflowMode::THROW
        || settings[Setting::group_by_overflow_mode] != OverflowMode::THROW
        || settings[Setting::sort_overflow_mode] != OverflowMode::THROW
        || settings[Setting::result_overflow_mode] != OverflowMode::THROW
        || settings[Setting::timeout_overflow_mode] != OverflowMode::THROW
        || settings[Setting::set_overflow_mode] != OverflowMode::THROW
        || settings[Setting::join_overflow_mode] != OverflowMode::THROW
        || settings[Setting::transfer_overflow_mode] != OverflowMode::THROW
        || settings[Setting::distinct_overflow_mode] != OverflowMode::THROW)
        throw Exception(ErrorCodes::QUERY_CACHE_USED_WITH_NON_THROW_OVERFLOW_MODE, "use_query_cache and overflow_mode != 'throw' cannot be used together");
}

namespace
{

bool isQueryResultCacheRelatedSetting(const String & setting_name)
{
    return (setting_name.starts_with("query_cache_")
            || setting_name.ends_with("_query_cache")
            /// covers `enable_reads_from_query_cache_on_disk` and `enable_writes_to_query_cache_on_disk`
            || setting_name.starts_with("enable_reads_from_query_cache")
            || setting_name.starts_with("enable_writes_to_query_cache"))
        && setting_name != "query_cache_tag";
}

/// Some additional settings are set for subqueries, they don't affect the result of SELECT queries,
/// however with them similar subqueries can sometimes mismatch, so ignore this settings.
bool isSubquerySpecificSetting(const String & setting_name)
{
    return setting_name == "use_structure_from_insertion_table_in_table_functions";
}

bool settingDoesNotAffectQueryResultCache(const String & setting_name)
{
    return setting_name == "log_comment"
        /// As of today, the output format settings only affect the final output.
        /// However, it should be taken with caution - we should not use these settings in deterministic SQL functions.
        || setting_name.starts_with("output_format_")
        /// This setting is used to tune the server response, but does not affect the query behavior.
        /// An example why it should not affect query caching:
        /// - if you run a query as usual, and then run the same query with asking the server
        /// for Content-Disposition: attachment to download the result.
        || setting_name == "http_response_headers";
}

bool isSettingIgnoredInQueryResultCache(const String & setting_name)
{
    return isQueryResultCacheRelatedSetting(setting_name) || settingDoesNotAffectQueryResultCache(setting_name) || isSubquerySpecificSetting(setting_name);
}

class RemoveQueryResultCacheSettingsMatcher
{
public:
    struct Data {};

    static bool needChildVisit(ASTPtr &, const ASTPtr &) { return true; }

    static void visit(ASTPtr & ast, Data &)
    {
        auto remove_query_cache_settings = [](ASTSetQuery * set_clause)
        {
            chassert(!set_clause->is_standalone);

            auto is_query_cache_related_setting = [](const auto & change)
            {
                return isSettingIgnoredInQueryResultCache(change.name);
            };

            std::erase_if(set_clause->changes, is_query_cache_related_setting);

            /// `SETTINGS x = DEFAULT` resets are stored separately in `default_settings`, but a reset
            /// can target a query-cache-related setting just as well (e.g. `query_cache_ttl = DEFAULT`,
            /// `log_comment = DEFAULT`). Normalize them with the same predicate, otherwise the reset would
            /// keep a non-empty SETTINGS clause and hash differently from the equivalent query without it.
            std::erase_if(set_clause->default_settings, [](const String & name) { return isSettingIgnoredInQueryResultCache(name); });
        };

        if (auto * select_clause = ast->as<ASTSelectQuery>())
        {
            if (auto select_settings = select_clause->settings())
            {
                auto* set_clause = select_settings->as<ASTSetQuery>();

                remove_query_cache_settings(set_clause);

                /// Remove SETTINGS clause completely if it is empty
                /// E.g. SELECT 1 SETTINGS use_query_cache = true
                /// and SET use_query_cache = true; SELECT 1;
                /// will match.
                /// `default_settings` (i.e. `SETTINGS x = DEFAULT`) is normalized above too, so any reset
                /// that survives targets a setting which does affect the result and must remain part of the
                /// cache key (see `ASTSetQuery::updateTreeHashImpl`).
                if (set_clause->changes.empty() && set_clause->default_settings.empty() && set_clause->query_parameters.empty())
                    select_clause->setExpression(ASTSelectQuery::Expression::SETTINGS, {});
            }
        }
        else
        {
            /// Output options don't affect the cached data, as we do caching on a result block level.
            ASTQueryWithOutput::resetOutputASTIfExist(*ast);
        }
    }


};

using RemoveQueryResultCacheSettingsVisitor = InDepthNodeVisitor<RemoveQueryResultCacheSettingsMatcher, true>;

/// Consider
///   (1) SET use_query_cache = true;
///       SELECT expensiveComputation(...) SETTINGS max_threads = 64, query_cache_ttl = 300;
///       SET use_query_cache = false;
/// and
///   (2) SELECT expensiveComputation(...) SETTINGS max_threads = 64, use_query_cache = true;
///
/// The SELECT queries in (1) and (2) are basically the same and the user expects that the second invocation is served from the query
/// cache. However, query results are indexed by their query ASTs and therefore no result will be found. Insert and retrieval behave overall
/// more natural if settings related to the query result cache are erased from the AST key. Note that at this point the settings themselves
/// have been parsed already, they are not lost or discarded.
ASTPtr removeQueryResultCacheSettings(ASTPtr ast)
{
    RemoveQueryResultCacheSettingsMatcher::Data visitor_data;
    RemoveQueryResultCacheSettingsVisitor(visitor_data).visit(ast);

    return ast;
}

/// The Analyzer/Planner generates synthetic table aliases of the exact form `__table<N>`
/// (see `createUniqueAliasesIfNecessary.cpp`), where `N` is a non-empty sequence of digits.
/// Only strip aliases that match this exact pattern, otherwise user-visible identifiers
/// like `__table_prod` could be confused with a planner-generated alias and rewritten,
/// which would let unrelated queries collide in the subquery cache.
bool isPlannerGeneratedTableAlias(std::string_view name)
{
    constexpr std::string_view prefix = "__table";
    if (!name.starts_with(prefix))
        return false;
    auto suffix = name.substr(prefix.size());
    if (suffix.empty())
        return false;
    for (char c : suffix)
    {
        if (c < '0' || c > '9')
            return false;
    }
    return true;
}

class RemoveTableAliasMatcher
{
public:
    struct Data {};

    static bool needChildVisit(ASTPtr &, const ASTPtr &) { return true; }

    static void visit(ASTPtr & ast, Data &)
    {
        if (auto * table_identifier = ast->as<ASTTableIdentifier>())
        {
            if (isPlannerGeneratedTableAlias(table_identifier->alias))
                table_identifier->setAlias("");
        }
        else if (auto * identifier = ast->as<ASTIdentifier>())
        {
            if (identifier->compound() && isPlannerGeneratedTableAlias(identifier->name_parts[0]))
            {
                /// Preserve every component after the planner alias, so identifiers like
                /// `__table1.nested.field` are normalized to `nested.field`, not just `nested`.
                std::vector<String> trimmed_parts(identifier->name_parts.begin() + 1, identifier->name_parts.end());
                auto new_identifier = make_intrusive<ASTIdentifier>(std::move(trimmed_parts));
                new_identifier->setAlias(identifier->tryGetAlias());
                ast = std::move(new_identifier);
            }
        }
        else if (auto * function = ast->as<ASTFunction>())
        {
            if (isPlannerGeneratedTableAlias(function->alias))
                function->setAlias("");
        }
    }
};

using RemoveTableAliasVisitor = InDepthNodeVisitor<RemoveTableAliasMatcher, true>;

/// QueryTree is used for caching subqueries, therefore ast has unnecessary aliases (__table1, __table2, ...)
/// Remove these aliases from ast before using it for caching.
ASTPtr removeTableAliases(ASTPtr ast)
{
    RemoveTableAliasVisitor::Data visitor_data;
    RemoveTableAliasVisitor(visitor_data).visit(ast);

    return ast;
}

/// When `pre_cleaned` is true, the caller has already cloned the AST and stripped planner table
/// aliases (`removeTableAliases`). Skip both steps to avoid mutating the original AST or running
/// `removeTableAliases` twice (which would over-strip chains like `__table1.__table2.x` -> `x`).
IASTHash calculateASTHash(ASTPtr ast, const String & current_database, const Settings & settings, const bool is_subquery, const bool pre_cleaned = false)
{
    if (!pre_cleaned)
    {
        ast = ast->clone();
        if (is_subquery)
            ast = removeTableAliases(ast);
    }
    ast = removeQueryResultCacheSettings(ast);

    /// Hash the AST, we must consider aliases (issue #56258)
    SipHash hash;
    ast->updateTreeHash(hash, /*ignore_aliases=*/ false);

    /// Also hash the database specified via SQL `USE db`, otherwise identifiers in same query (AST) may mean different columns in different
    /// tables (issue #64136)
    hash.update(current_database);

    /// Finally, hash the (changed) settings as they might affect the query result (e.g. think of settings `additional_table_filters` and `limit`).
    /// Note: allChanged() returns the settings in random order. Also, update()-s of the composite hash must be done in deterministic order.
    /// Therefore, collect and sort the settings first, then hash them.
    auto changed_settings = settings.changes();
    std::vector<std::pair<String, String>> changed_settings_sorted; /// (name, value)
    for (const auto & change : changed_settings)
    {
        const String & name = change.name;
        if (!isSettingIgnoredInQueryResultCache(name)) /// see removeQueryResultCacheSettings() and isSubquerySpecificSetting() for why this is a good idea
            changed_settings_sorted.push_back({name, Settings::valueToStringUtil(change.name, change.value)});
    }

    /// The Planner forcibly sets `extremes`, `max_result_bytes`, `max_result_rows` for subqueries, which makes them
    /// appear in `settings.changes()`. Non-subquery executions of the same AST typically don't have these in their
    /// changed settings. To ensure cache hits between subquery writes and subquery reads, normalize by always
    /// including the default values of these settings for subqueries.
    if (is_subquery)
    {
        if (!changed_settings.tryGet("extremes"))
            changed_settings_sorted.push_back({"extremes", settings[Setting::extremes].toString()});

        if (!changed_settings.tryGet("max_result_bytes"))
            changed_settings_sorted.push_back({"max_result_bytes", settings[Setting::max_result_bytes].toString()});

        if (!changed_settings.tryGet("max_result_rows"))
            changed_settings_sorted.push_back({"max_result_rows", settings[Setting::max_result_rows].toString()});
    }

    std::sort(changed_settings_sorted.begin(), changed_settings_sorted.end(), [](auto & lhs, auto & rhs) { return lhs.first < rhs.first; });
    for (const auto & setting : changed_settings_sorted)
    {
        hash.update(setting.first);
        hash.update(setting.second);
    }

    return getSipHash128AsPair(hash);
}

String queryStringFromAST(ASTPtr ast)
{
    return ast->formatForLogging();
}

/// For subqueries, clones the AST once, strips aliases, and returns both hash and query string from the cleaned AST.
/// For non-subqueries, computes hash (which clones internally) and query string from the original AST.
std::pair<IASTHash, String> calculateASTHashAndQueryString(
    ASTPtr ast, const String & current_database, const Settings & settings, bool is_subquery)
{
    if (is_subquery)
    {
        auto cleaned = removeTableAliases(ast->clone());
        /// Get the query string before `calculateASTHash` mutates the AST (it strips cache-related SETTINGS).
        auto qs = queryStringFromAST(cleaned);
        auto hash = calculateASTHash(cleaned, current_database, settings, is_subquery, /*pre_cleaned=*/ true);
        return {hash, std::move(qs)};
    }
    auto hash = calculateASTHash(ast, current_database, settings, is_subquery);
    auto qs = queryStringFromAST(ast);
    return {hash, std::move(qs)};
}

}

QueryResultCache::Key::Key(
    ASTPtr ast_,
    const String & current_database,
    const Settings & settings,
    SharedHeader header_,
    const String & query_id_,
    std::optional<UUID> user_id_,
    const std::vector<UUID> & current_user_roles_,
    bool is_shared_,
    std::chrono::time_point<std::chrono::system_clock> created_at_,
    std::chrono::time_point<std::chrono::system_clock> expires_at_,
    bool is_compressed_,
    bool is_subquery_)
    : header(header_)
    , user_id(user_id_)
    , current_user_roles(current_user_roles_)
    , is_shared(is_shared_)
    , created_at(created_at_)
    , expires_at(expires_at_)
    , is_compressed(is_compressed_)
    , query_id(query_id_)
    , tag(settings[Setting::query_cache_tag])
    , is_subquery(is_subquery_)
{
    /// For subqueries, both hashing and display need a cloned AST with table aliases stripped.
    /// Compute both from a single clone via `calculateASTHashAndQueryString`.
    auto [hash, qs] = calculateASTHashAndQueryString(ast_, current_database, settings, is_subquery_);
    ast_hash = hash;
    query_string = std::move(qs);
}

QueryResultCache::Key::Key(
    ASTPtr ast_,
    const String & current_database,
    const Settings & settings,
    const String & query_id_,
    std::optional<UUID> user_id_,
    const std::vector<UUID> & current_user_roles_,
    bool is_subquery_)
    : QueryResultCache::Key(
            ast_,
            current_database,
            settings,
            std::make_shared<const Block>(Block{}),
            query_id_,
            user_id_,
            current_user_roles_,
            false,
            std::chrono::system_clock::from_time_t(1),
            std::chrono::system_clock::from_time_t(1),
            false,
            is_subquery_)
    /// ^^ dummy values for everything except AST, current database, query_id, user name/roles
{
}

bool QueryResultCache::Key::operator==(const Key & other) const
{
    return ast_hash == other.ast_hash && is_subquery == other.is_subquery;
}

size_t QueryResultCache::KeyHasher::operator()(const Key & key) const
{
    SipHash hash;
    hash.update(key.ast_hash.low64);
    hash.update(key.is_subquery);
    return hash.get64();
}

size_t QueryResultCache::EntryWeight::operator()(const Entry & entry) const
{
    size_t res = 0;
    for (const auto & chunk : entry.chunks)
        res += chunk.allocatedBytes();
    res += entry.totals.has_value() ? entry.totals->allocatedBytes() : 0;
    res += entry.extremes.has_value() ? entry.extremes->allocatedBytes() : 0;
    return res;
}

bool QueryResultCache::IsStale::operator()(const Key & key) const
{
    return (key.expires_at < std::chrono::system_clock::now());
};

bool QueryResultCache::CoalescingKey::operator==(const CoalescingKey & other) const
{
    return ast_hash == other.ast_hash
        && is_subquery == other.is_subquery
        && share_between_users == other.share_between_users
        && serve_from_memory == other.serve_from_memory
        && on_disk_cache_name == other.on_disk_cache_name
        && (share_between_users || (user_id == other.user_id && current_user_roles == other.current_user_roles));
}

size_t QueryResultCache::CoalescingKeyHasher::operator()(const CoalescingKey & key) const
{
    SipHash hash;
    hash.update(key.ast_hash.low64);
    hash.update(key.is_subquery);
    hash.update(key.share_between_users);
    hash.update(key.serve_from_memory);
    hash.update(key.on_disk_cache_name);
    if (!key.share_between_users)
    {
        hash.update(key.user_id.has_value());
        if (key.user_id.has_value())
            hash.update(*key.user_id);
        hash.update(key.current_user_roles.size());
        for (const auto & role : key.current_user_roles)
            hash.update(role);
    }
    return hash.get64();
}

QueryResultCache::HerdTokenPtr QueryResultCache::createHerdToken(const CoalescingKey & key, const String & query_id)
{
    auto token = std::make_shared<HerdToken>(query_id, clear_generation);
    if (auto it = herd_tokens.find(key); it != herd_tokens.end())
    {
        /// Replace a token of a previous generation (created before the last `SYSTEM CLEAR QUERY CACHE`). Its owner still
        /// releases it, but `releaseHerdToken` only removes the current entry for the key.
        eraseHerdToken(it);
    }

    const bool counts_owner = key.is_subquery && !query_id.empty();
    if (counts_owner)
        ++subquery_herd_tokens_by_owner[query_id];

    try
    {
        fiu_do_on(FailPoints::query_result_cache_herd_registration_fail,
        {
            throw Exception(ErrorCodes::FAULT_INJECTED, "Injected failure while registering a query result cache herd token");
        });
        herd_tokens.emplace(key, token);
    }
    catch (...)
    {
        if (counts_owner)
        {
            auto owner_it = subquery_herd_tokens_by_owner.find(query_id);
            if (owner_it != subquery_herd_tokens_by_owner.end() && --owner_it->second == 0)
                subquery_herd_tokens_by_owner.erase(owner_it);
        }
        throw;
    }
    return token;
}

void QueryResultCache::eraseHerdToken(HerdTokenMap::iterator it)
{
    const auto & token = it->second;
    if (it->first.is_subquery && !token->owner_query_id.empty())
    {
        auto owner_it = subquery_herd_tokens_by_owner.find(token->owner_query_id);
        chassert(owner_it != subquery_herd_tokens_by_owner.end() && owner_it->second > 0);
        if (owner_it != subquery_herd_tokens_by_owner.end() && --owner_it->second == 0)
            subquery_herd_tokens_by_owner.erase(owner_it);
    }
    herd_tokens.erase(it);
}

QueryResultCache::HerdWaitResult QueryResultCache::acquireOrWaitHerdToken(
    const CoalescingKey & key,
    std::chrono::milliseconds timeout,
    const String & query_id,
    const std::function<bool()> & is_cancelled)
{
    HerdTokenPtr existing_token;
    {
        std::lock_guard lock(mutex);

        auto it = herd_tokens.find(key);
        const bool found_current_token = it != herd_tokens.end() && it->second->generation == clear_generation;

        if (!found_current_token)
            return {HerdWaitOutcome::Acquired, createHerdToken(key, query_id)};

        /// A query must never wait on its own in-flight execution (e.g. the same subquery appears twice in one
        /// query), that would deadlock.
        if (!query_id.empty() && it->second->owner_query_id == query_id)
            return {HerdWaitOutcome::Independent, nullptr};

        /// A query owning a token of another subquery must not wait either: a query which acquires the same subquery
        /// tokens in a different order would wait for this query, and neither token is released before its query runs.
        if (key.is_subquery && !query_id.empty() && subquery_herd_tokens_by_owner.contains(query_id))
            return {HerdWaitOutcome::Independent, nullptr};

        existing_token = it->second;
    }

    ProfileEvents::increment(ProfileEvents::QueryCacheWaits);

    /// Wake up periodically to check for cancellation.
    static constexpr auto poll_interval = std::chrono::milliseconds(100);
    const auto deadline = std::chrono::steady_clock::now() + saturatedMilliseconds(timeout.count());

    while (true)
    {
        const auto now = std::chrono::steady_clock::now();
        if (now >= deadline)
            break;

        const std::chrono::steady_clock::duration wait_for = std::min<std::chrono::steady_clock::duration>(poll_interval, deadline - now);

        HerdToken::State state = HerdToken::State::Running;
        {
            std::unique_lock token_lock(existing_token->mutex);
            existing_token->completed.wait_for(token_lock, wait_for, [&]
            {
                return existing_token->state != HerdToken::State::Running;
            });
            state = existing_token->state;
        }

        if (state == HerdToken::State::Succeeded)
            return {HerdWaitOutcome::OwnerSucceeded, nullptr};
        if (state == HerdToken::State::Failed)
            return {HerdWaitOutcome::OwnerFailed, nullptr};

        /// Called without holding any lock, it may throw (e.g. when the client cancelled the query).
        if (is_cancelled())
            return {HerdWaitOutcome::Independent, nullptr};
    }

    /// Timed out. Only this waiter stops waiting: the executor may still be healthy, and the other waiters (which may have
    /// larger timeouts, as `query_cache_herd_wait_timeout` is not a part of the key) and the later arrivals keep waiting for it.
    /// The token stays registered until the executor releases it.
    return {HerdWaitOutcome::Independent, nullptr};
}

void QueryResultCache::releaseHerdToken(const CoalescingKey & key, const HerdTokenPtr & token, bool succeeded)
{
    {
        std::lock_guard lock(mutex);
        auto it = herd_tokens.find(key);
        if (it != herd_tokens.end() && it->second == token)
            eraseHerdToken(it);
    }

    {
        std::lock_guard token_lock(token->mutex);
        chassert(token->state == HerdToken::State::Running);
        token->state = succeeded ? HerdToken::State::Succeeded : HerdToken::State::Failed;
    }
    token->completed.notify_all();
}

bool coalesceQueryResultCacheHerd(
    const QueryResultCachePtr & cache,
    const QueryResultCache::CoalescingKey & key,
    ContextPtr context,
    std::chrono::milliseconds timeout,
    const std::function<bool()> & try_read_from_cache,
    QueryResultCacheHerdTokenHolder & holder)
{
    QueryStatusPtr process_list_elem = context->getProcessListElement();
    ContextPtr query_context = context->hasQueryContext() ? context->getQueryContext() : context;

    /// The native protocol receives the `Cancel` packet (and notices a dropped connection) only when this callback is
    /// called; it throws in that case. It returns true if the client asked to stop reading and return a partial result.
    auto interactive_cancel_callback = query_context->getInteractiveCancelCallback();
    /// The HTTP interface checks the connection to the client (with `cancel_http_readonly_queries_on_client_close`).
    auto client_connected_callback = query_context->getClientConnectedCallback();

    auto is_cancelled = [&]()
    {
        if (process_list_elem && process_list_elem->isKilled())
            return true;
        /// With `timeout_overflow_mode = 'break'` the query is not killed when `max_execution_time` elapses: stop waiting,
        /// so the query reaches its own break-mode handling instead of waiting past its deadline.
        if (process_list_elem && !process_list_elem->checkTimeLimitSoft())
            return true;
        if (client_connected_callback && !client_connected_callback())
        {
            query_context->killCurrentQuery();
            return true;
        }
        if (interactive_cancel_callback && interactive_cancel_callback())
            return true;
        return false;
    };

    const String & query_id = context->getCurrentQueryId();
    const auto deadline = std::chrono::steady_clock::now() + saturatedMilliseconds(timeout.count());

    QueryResultCache::CoalescingKey holder_key = key;
    fiu_do_on(FailPoints::query_result_cache_herd_key_copy_fail,
    {
        throw Exception(ErrorCodes::FAULT_INJECTED, "Injected failure while copying a query result cache herd key");
    });

    while (true)
    {
        const auto remaining = std::chrono::duration_cast<std::chrono::milliseconds>(deadline - std::chrono::steady_clock::now());
        if (remaining.count() <= 0)
            return false;

        auto result = cache->acquireOrWaitHerdToken(key, remaining, query_id, is_cancelled);
        if (result.outcome == QueryResultCache::HerdWaitOutcome::Acquired)
        {
            /// Moves only, none of which can throw.
            QueryResultCacheHerdTokenHolder acquired(cache, std::move(holder_key), std::move(result.token));
            if (!try_read_from_cache())
            {
                holder = std::move(acquired);
                return false;
            }
            /// The result is in the cache and there is nothing to execute. Complete the token successfully.
            acquired.release(/*succeeded=*/ true);
            return true;
        }

        /// Report the cancellation while waiting exactly as the query would report it without coalescing.
        if (process_list_elem)
            process_list_elem->throwIfKilled();

        if (result.outcome == QueryResultCache::HerdWaitOutcome::Independent)
            return false;

        if (try_read_from_cache())
            return true;

        /// The executor finished successfully, but its result is not in the cache (e.g. it was too large to be stored).
        /// Neither would be the result of this query, so don't serialize the remaining waiters behind it.
        if (result.outcome == QueryResultCache::HerdWaitOutcome::OwnerSucceeded)
            return false;

        /// The executor failed: loop back to take over as the executor, or to wait for another waiter which took over first.
    }
}

bool QueryResultCache::IsAccessible::operator()(const Key & key, const Key & entry_key) const
{
    if (entry_key.is_shared)
        return true;

    return entry_key.user_id == key.user_id && entry_key.current_user_roles == key.current_user_roles;
}

QueryResultCacheWriter::QueryResultCacheWriter(
    Cache & cache_,
    const QueryResultCache::Key & key_,
    size_t max_entry_size_in_bytes_,
    size_t max_entry_size_in_rows_,
    std::chrono::milliseconds min_query_runtime_,
    bool squash_partial_results_,
    size_t max_block_size_,
    bool write_to_memory_cache_,
    QueryResultCacheOnDiskPtr on_disk_cache_)
    : cache(cache_)
    , key(key_)
    , max_entry_size_in_bytes(max_entry_size_in_bytes_)
    , max_entry_size_in_rows(max_entry_size_in_rows_)
    , min_query_runtime(min_query_runtime_)
    , squash_partial_results(squash_partial_results_)
    , max_block_size(max_block_size_)
    , write_to_memory_cache(write_to_memory_cache_)
    , on_disk_cache(on_disk_cache_)
{
    if (!write_to_memory_cache)
        skip_memory_insert = true;
    else if (auto entry = cache.getWithKey(key); entry.has_value() && !QueryResultCache::IsStale()(entry->key))
    {
        skip_memory_insert = true; /// Key already contained in cache and did not expire yet --> don't replace it
        LOG_TRACE(logger, "Skipped insert because the cache contains a non-stale query result for query {}", doubleQuoteString(key.query_string));
    }

    if (!on_disk_cache)
        skip_disk_insert = true;

    if (skip_memory_insert && skip_disk_insert)
        skip_insert = true; /// don't even buffer the query result
}

QueryResultCacheWriter::QueryResultCacheWriter(const QueryResultCacheWriter & other)
    : cache(other.cache)
    , key(other.key)
    , max_entry_size_in_bytes(other.max_entry_size_in_bytes)
    , max_entry_size_in_rows(other.max_entry_size_in_rows)
    /// The copy keeps the original's notion of when the query started, so `min_query_runtime` is still
    /// measured from the construction of the first writer. A copy is made when the plan holding the writer
    /// is cloned - e.g. by `FutureSetFromSubquery::buildOrderedSetInplace`, where the copy is the only
    /// writer that is ever finalized - and restarting the timer there would make cache eligibility depend
    /// on the plan shape: a subquery would silently stop populating the cache just because its plan became
    /// clonable.
    , query_start_time(other.query_start_time)
    , min_query_runtime(other.min_query_runtime)
    , squash_partial_results(other.squash_partial_results)
    , max_block_size(other.max_block_size)
    , write_to_memory_cache(other.write_to_memory_cache)
    , on_disk_cache(other.on_disk_cache)
    , skip_memory_insert(other.skip_memory_insert)
    , skip_disk_insert(other.skip_disk_insert)
    /// The copy also inherits the original's early-skip decision. `skip_insert` is set in the
    /// constructor when the cache already holds a non-stale entry for the key, which happens whenever
    /// the read probe is not performed (`enable_reads_from_query_cache = 0`) or another query filled the
    /// key in the meantime. Resetting it to `false` in the copy would make the cloned plan - the only one
    /// that is ever finalized on the successful in-place build path - buffer the whole result just to
    /// discard it in `finalizeWrite`.
    , skip_insert(other.skip_insert.load())
{
}

void QueryResultCacheWriter::buffer(Chunk && chunk, ChunkType chunk_type)
{
    if (skip_insert)
        return;

    /// Reading from the query result cache is implemented using processor `SourceFromChunks` which inherits from `ISource`. The latter has
    /// logic which finishes processing (= calls `.finish()` on the output port + returns `Status::Finished`) when the derived class returns
    /// an empty chunk. If this empty chunk is not the last chunk, i.e. if it is followed by non-empty chunks, the query result will be
    /// incorrect. This situation should theoretically never occur in practice but who knows... To be on the safe side, writing into the
    /// query result cache now rejects empty chunks and thereby avoids this scenario.
    if (chunk.empty())
        return;

    ProfileEvents::increment(ProfileEvents::QueryCacheWrittenRows, chunk.getNumRows());
    ProfileEvents::increment(ProfileEvents::QueryCacheWrittenBytes, chunk.bytes());

    std::lock_guard lock(mutex);

    switch (chunk_type)
    {
        case ChunkType::Result:
        {
            /// Normal query result chunks are simply buffered. They are squashed and compressed later in finalizeWrite().
            query_result->chunks.emplace_back(std::move(chunk));
            break;
        }
        case ChunkType::Totals:
        case ChunkType::Extremes:
        {
            /// For simplicity, totals and extremes chunks are immediately squashed (totals/extremes are obscure and even if enabled, few
            /// such chunks are expected).
            auto & buffered_chunk = (chunk_type == ChunkType::Totals) ? query_result->totals : query_result->extremes;

            removeSpecialColumnRepresentations(chunk);
            convertToFullIfConst(chunk);

            if (!buffered_chunk.has_value())
                buffered_chunk = std::move(chunk);
            else
                buffered_chunk->append(chunk);

            break;
        }
    }
}

void QueryResultCacheWriter::markResultIncomplete()
{
    result_is_incomplete = true;
}

void QueryResultCacheWriter::finalizeWrite()
{
    if (skip_insert)
        return;

    /// Multiple StreamInQueryResultCacheTransform instances (for Main/Totals/Extremes streams) share
    /// the same writer. The first call finalizes; subsequent calls are no-ops. This is correct because
    /// all transforms buffer into the same query_result before any of them calls finalizeWrite.
    /// Early-exit paths below (min_query_runtime, duplicate key, max size) are intentional rejections
    /// that should not be retried by another transform.
    if (was_finalized.exchange(true))
        return;

    std::lock_guard lock(mutex);

    /// Check some reasons why the entry must not be cached:

    if (result_is_incomplete)
    {
        LOG_TRACE(logger, "Skipped insert because the query result is incomplete (a consumer stopped reading it before the end), query: {}", doubleQuoteString(key.query_string));
        return;
    }

    if (auto query_runtime = std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::system_clock::now() - query_start_time); query_runtime < min_query_runtime)
    {
        LOG_TRACE(logger, "Skipped insert because the query is not expensive enough, query runtime: {} msec (minimum query runtime: {} msec), query: {}",
                query_runtime.count(), min_query_runtime.count(), doubleQuoteString(key.query_string));
        return;
    }

    if (!skip_memory_insert)
    {
        if (auto entry = cache.getWithKey(key); entry.has_value() && !QueryResultCache::IsStale()(entry->key))
        {
            /// Same check as in ctor because a parallel Writer could have inserted the current key in the meantime.
            /// The corresponding re-check for the on-disk cache happens inside QueryResultCacheOnDisk::write.
            LOG_TRACE(logger, "Skipped insert because the cache contains a non-stale query result for query {}", doubleQuoteString(key.query_string));
            skip_memory_insert = true;
        }
    }

    if (skip_memory_insert && skip_disk_insert)
        return;

    if (squash_partial_results)
    {
        /// Squash partial result chunks to chunks of size 'max_block_size' each. This costs some performance but provides a more natural
        /// compression of neither too small nor big blocks. Also, it will look like 'max_block_size' is respected when the query result is
        /// served later on from the query result cache.

        Chunks squashed_chunks;
        size_t rows_remaining_in_squashed = 0; /// how many further rows can the last squashed chunk consume until it reaches max_block_size

        for (auto & chunk : query_result->chunks)
        {
            removeSpecialColumnRepresentations(chunk);
            convertToFullIfConst(chunk);

            const size_t rows_chunk = chunk.getNumRows();
            if (rows_chunk == 0)
                continue;

            size_t rows_chunk_processed = 0;
            while (true)
            {
                if (rows_remaining_in_squashed == 0)
                {
                    Chunk empty_chunk = Chunk(chunk.cloneEmptyColumns(), 0);
                    squashed_chunks.push_back(std::move(empty_chunk));
                    rows_remaining_in_squashed = max_block_size;
                }

                const size_t rows_to_append = std::min(rows_chunk - rows_chunk_processed, rows_remaining_in_squashed);
                squashed_chunks.back().append(chunk, rows_chunk_processed, rows_to_append);
                rows_chunk_processed += rows_to_append;
                rows_remaining_in_squashed -= rows_to_append;

                if (rows_chunk_processed == rows_chunk)
                    break;
            }
        }

        query_result->chunks = std::move(squashed_chunks);
    }

    auto count_rows_in_chunks = [](const QueryResultCache::Entry & entry)
    {
        size_t res = 0;
        for (const auto & chunk : entry.chunks)
            res += chunk.getNumRows();
        res += entry.totals.has_value() ? entry.totals->getNumRows() : 0;
        res += entry.extremes.has_value() ? entry.extremes->getNumRows() : 0;
        return res;
    };

    if (!skip_disk_insert)
    {
        /// The maximum entry size applies to both backends. Each backend measures the entry the way it is going to store it: the
        /// in-memory backend checks the weight of the (possibly compressed) columns further below, the on-disk backend checks the
        /// size of the serialized entry inside `write`, because the in-memory weight says little about the bytes on disk (the
        /// per-column allocations differ from the `Native` framing plus the compression, in both directions). Only the row limit is
        /// the same for both backends, so it is checked here upfront.
        /// A limit of 0 means that nothing may be cached, same as for the in-memory backend. The writer is normally not created then
        /// (see `canWriteToQueryResultCacheOnDisk`), but the limits may have been reconfigured since.
        const size_t entry_size_in_rows = count_rows_in_chunks(*query_result);
        if (max_entry_size_in_bytes == 0 || max_entry_size_in_rows == 0)
        {
            LOG_TRACE(logger, "Skipped insert into the on-disk query result cache because the maximum entry size is 0, query: {}",
                    doubleQuoteString(key.query_string));
        }
        else if (entry_size_in_rows > max_entry_size_in_rows)
        {
            LOG_TRACE(logger, "Skipped insert into the on-disk query result cache because the query result is too big, query result size in rows: {} (maximum size: {}), query: {}",
                    entry_size_in_rows, max_entry_size_in_rows, doubleQuoteString(key.query_string));
        }
        else
        {
            on_disk_cache->write(key, *query_result, max_entry_size_in_bytes); /// best-effort, logs instead of throwing
        }
    }

    if (skip_memory_insert)
        return;

    if (key.is_compressed)
    {
        /// Compress result chunks. Reduces the space consumption of the cache but means reading from it will be slower due to decompression.

        Chunks compressed_chunks;

        for (const auto & chunk : query_result->chunks)
        {
            const Columns & columns = chunk.getColumns();
            Columns compressed_columns;
            for (const auto & column : columns)
            {
                auto compressed_column = column->compress(/*force_compression=*/false);
                compressed_columns.push_back(compressed_column);
            }
            Chunk compressed_chunk(compressed_columns, chunk.getNumRows());
            compressed_chunks.push_back(std::move(compressed_chunk));
        }
        query_result->chunks = std::move(compressed_chunks);
    }

    /// Check more reasons why the entry must not be cached.

    size_t new_entry_size_in_bytes = QueryResultCache::EntryWeight()(*query_result);
    size_t new_entry_size_in_rows = count_rows_in_chunks(*query_result);

    if ((new_entry_size_in_bytes > max_entry_size_in_bytes) || (new_entry_size_in_rows > max_entry_size_in_rows))
    {
        LOG_TRACE(logger, "Skipped insert because the query result is too big, query result size: {} (maximum size: {}), query result size in rows: {} (maximum size: {}), query: {}",
                formatReadableSizeWithBinarySuffix(new_entry_size_in_bytes, 0), formatReadableSizeWithBinarySuffix(max_entry_size_in_bytes, 0), new_entry_size_in_rows, max_entry_size_in_rows, doubleQuoteString(key.query_string));
        return;
    }

    cache.set(key, query_result);

    LOG_TRACE(logger, "Stored query result of query {}", doubleQuoteString(key.query_string));
}

/// Creates a source processor which serves result chunks stored in the query result cache, and separate sources for optional totals/extremes.
void QueryResultCacheReader::buildSourceFromChunks(SharedHeader header, Chunks && chunks, const std::optional<Chunk> & totals, const std::optional<Chunk> & extremes)
{
    /// Some bookkeeping for profile events
    size_t total_rows = 0;
    size_t total_bytes = 0;
    for (const auto & chunk : chunks)
    {
        total_rows += chunk.getNumRows();
        total_bytes += chunk.bytes();
    }
    /// Recorded by `hasCacheEntryForKey`, not here: a query whose quota over profile events is exhausted probes the cache, but is
    /// rejected before it reads the result, so it must not be charged with these events.
    read_rows = total_rows;
    read_bytes = total_bytes;

    source_from_chunks = std::make_unique<SourceFromChunks>(header, std::move(chunks));

    if (totals.has_value())
    {
        Chunks chunks_totals;
        chunks_totals.emplace_back(totals->clone());
        source_from_chunks_totals = std::make_unique<SourceFromChunks>(header, std::move(chunks_totals));
    }

    if (extremes.has_value())
    {
        Chunks chunks_extremes;
        chunks_extremes.emplace_back(extremes->clone());
        source_from_chunks_extremes = std::make_unique<SourceFromChunks>(header, std::move(chunks_extremes));
    }
}

QueryResultCacheReader::QueryResultCacheReader(Source source_)
    : source(source_)
{
}

QueryResultCacheReader::QueryResultCacheReader(
    Source source_,
    SharedHeader header,
    QueryResultCache::Entry && entry,
    ResultColumnOrigins && result_column_origins_,
    std::chrono::time_point<std::chrono::system_clock> created_at_,
    std::chrono::time_point<std::chrono::system_clock> expires_at_,
    bool ignore_quota_,
    size_t on_disk_read_bytes_)
    : source(source_)
    , on_disk_read_bytes(on_disk_read_bytes_)
{
    buildSourceFromChunks(header, std::move(entry.chunks), entry.totals, entry.extremes);

    created_at = created_at_;
    expires_at = expires_at_;
    ignore_quota = ignore_quota_;
    result_column_origins = std::move(result_column_origins_);
}

QueryResultCacheReader::QueryResultCacheReader(Cache & cache_, const Cache::Key & key, const std::lock_guard<std::mutex> &)
{
    auto entry = cache_.getWithKey(key);

    if (!entry.has_value())
    {
        LOG_TRACE(logger, "No query result found for query {}", doubleQuoteString(key.query_string));
        return;
    }

    const auto & entry_key = entry->key;
    const auto & entry_mapped = entry->mapped;

    if (!QueryResultCache::IsAccessible()(key, entry_key))
    {
        LOG_TRACE(logger, "Inaccessible query result found for query {}", doubleQuoteString(key.query_string));
        return;
    }

    if (QueryResultCache::IsStale()(entry_key))
    {
        LOG_TRACE(logger, "Stale query result found for query {}", doubleQuoteString(key.query_string));
        return;
    }

    if (!entry_key.is_compressed)
    {
        // Cloning chunks isn't exactly great. It could be avoided by another indirection, i.e. wrapping Entry's members chunks, totals and
        // extremes into shared_ptrs and assuming that the lifecycle of these shared_ptrs coincides with the lifecycle of the Entry
        // shared_ptr. This is not done 1. to keep things simple 2. this case (uncompressed chunks) is the exceptional case, in the other
        // case (the default case aka. compressed chunks) we need to decompress the entry anyways and couldn't apply the potential
        // optimization.

        Chunks cloned_chunks;
        for (const auto & chunk : entry_mapped->chunks)
            cloned_chunks.push_back(chunk.clone());

        buildSourceFromChunks(entry_key.header, std::move(cloned_chunks), entry_mapped->totals, entry_mapped->extremes);
    }
    else
    {
        Chunks decompressed_chunks;
        const Chunks & chunks = entry_mapped->chunks;
        for (const auto & chunk : chunks)
        {
            const Columns & columns = chunk.getColumns();
            Columns decompressed_columns;
            for (const auto & column : columns)
            {
                auto decompressed_column = column->decompress();
                decompressed_columns.push_back(decompressed_column);
            }
            Chunk decompressed_chunk(decompressed_columns, chunk.getNumRows());
            decompressed_chunks.push_back(std::move(decompressed_chunk));
        }

        buildSourceFromChunks(entry_key.header, std::move(decompressed_chunks), entry_mapped->totals, entry_mapped->extremes);
    }

    created_at = entry_key.created_at;
    expires_at = entry_key.expires_at;
    ignore_quota = entry_key.ignore_quota;
    result_column_origins = entry_key.result_column_origins;

    LOG_TRACE(logger, "Query result found for query {}", doubleQuoteString(key.query_string));
}

bool QueryResultCacheReader::hasCacheEntryForKey(bool update_profile_events) const
{
    bool has_entry = (source_from_chunks != nullptr);

    if (update_profile_events)
    {
        /// Only the per-backend breakdown of the on-disk cache is recorded here. `QueryCacheHits` / `QueryCacheMisses` describe
        /// the query result cache as a whole and are recorded by `recordProbeResult` once every backend has been probed: with
        /// both backends enabled, a miss in memory followed by a hit on disk is a hit of the query result cache.
        if (source == Source::OnDisk)
            ProfileEvents::increment(has_entry ? ProfileEvents::QueryCacheOnDiskHits : ProfileEvents::QueryCacheOnDiskMisses);

        if (has_entry)
        {
            ProfileEvents::increment(ProfileEvents::QueryCacheReadRows, read_rows);
            ProfileEvents::increment(ProfileEvents::QueryCacheReadBytes, read_bytes);
            if (on_disk_read_bytes)
                ProfileEvents::increment(ProfileEvents::QueryCacheOnDiskReadBytes, on_disk_read_bytes);
        }

        /// The age of the entry is a property of the hit and not of the backend that served it, so it is recorded for both.
        if (has_entry)
        {
            auto age = std::chrono::duration_cast<std::chrono::seconds>(std::chrono::system_clock::now() - created_at).count();
            ProfileEvents::increment(ProfileEvents::QueryCacheAgeSeconds, age);
        }
    }

    return has_entry;
}

void QueryResultCacheReader::recordProbeResult(bool has_entry)
{
    ProfileEvents::increment(has_entry ? ProfileEvents::QueryCacheHits : ProfileEvents::QueryCacheMisses);
}

void QueryResultCacheReader::recordMiss(bool probed_on_disk)
{
    if (probed_on_disk)
        ProfileEvents::increment(ProfileEvents::QueryCacheOnDiskMisses);
    recordProbeResult(false);
}


std::chrono::time_point<std::chrono::system_clock> QueryResultCacheReader::entryCreatedAt()
{
    chassert(hasCacheEntryForKey(false));
    return created_at;
}

std::chrono::time_point<std::chrono::system_clock> QueryResultCacheReader::entryExpiresAt()
{
    chassert(hasCacheEntryForKey(false));
    return expires_at;
}

bool QueryResultCacheReader::entryIgnoresQuota() const
{
    chassert(hasCacheEntryForKey(false));
    return ignore_quota;
}

const ResultColumnOrigins & QueryResultCacheReader::entryResultColumnOrigins() const
{
    chassert(hasCacheEntryForKey(false));
    return result_column_origins;
}

std::unique_ptr<SourceFromChunks> QueryResultCacheReader::getSource()
{
    return std::move(source_from_chunks);
}

std::unique_ptr<SourceFromChunks> QueryResultCacheReader::getSourceTotals()
{
    return std::move(source_from_chunks_totals);
}

std::unique_ptr<SourceFromChunks> QueryResultCacheReader::getSourceExtremes()
{
    return std::move(source_from_chunks_extremes);
}

QueryResultCache::QueryResultCache(size_t max_size_in_bytes, size_t max_entries, size_t max_entry_size_in_bytes_, size_t max_entry_size_in_rows_)
    : cache(std::make_unique<TTLCachePolicy<Key, Entry, KeyHasher, EntryWeight, IsStale, IsAccessible>>(
            CurrentMetrics::QueryCacheBytes, CurrentMetrics::QueryCacheEntries, std::make_unique<PerUserTTLCachePolicyUserQuota>()))
{
    updateConfiguration(max_size_in_bytes, max_entries, max_entry_size_in_bytes_, max_entry_size_in_rows_);
}

void QueryResultCache::updateConfiguration(size_t max_size_in_bytes, size_t max_entries, size_t max_entry_size_in_bytes_, size_t max_entry_size_in_rows_)
{
    std::lock_guard lock(mutex);
    cache.setMaxSizeInBytes(max_size_in_bytes);
    cache.setMaxCount(max_entries);
    max_entry_size_in_bytes = max_entry_size_in_bytes_;
    max_entry_size_in_rows = max_entry_size_in_rows_;

    /// A cache with a zero limit can not store entries, so no writer will ever insert into it again (see `canStoreEntries`).
    /// The eviction is lazy and happens only upon insert, hence drop the existing entries now, otherwise they would linger.
    if (max_size_in_bytes == 0 || max_entries == 0 || max_entry_size_in_bytes_ == 0 || max_entry_size_in_rows_ == 0)
    {
        cache.clear();
        times_executed.clear();
    }
}

QueryResultCacheReader QueryResultCache::createReader(const Key & key)
{
    std::lock_guard lock(mutex);
    return QueryResultCacheReader(cache, key, lock);
}

QueryResultCacheWriter QueryResultCache::createWriter(
    const Key & key,
    std::chrono::milliseconds min_query_runtime,
    bool squash_partial_results,
    size_t max_block_size,
    size_t max_query_result_cache_size_in_bytes_quota,
    size_t max_query_result_cache_entries_quota,
    bool write_to_memory_cache,
    QueryResultCacheOnDiskPtr on_disk_cache)
{
    /// Update the per-user cache quotas with the values stored in the query context. This happens per query which writes into the query
    /// cache. Obviously, this is overkill but I could find the good place to hook into which is called when the settings profiles in
    /// users.xml change.
    /// user_id == std::nullopt is the internal user for which no quota can be configured
    if (key.user_id.has_value())
        cache.setQuotaForUser(*key.user_id, max_query_result_cache_size_in_bytes_quota, max_query_result_cache_entries_quota);

    size_t max_entry_size_in_bytes_copy = 0;
    size_t max_entry_size_in_rows_copy = 0;
    {
        /// Don't construct the writer under the mutex: the writer ctor may probe the on-disk cache (i.e. do disk IO).
        std::lock_guard lock(mutex);
        max_entry_size_in_bytes_copy = max_entry_size_in_bytes;
        max_entry_size_in_rows_copy = max_entry_size_in_rows;
    }
    return QueryResultCacheWriter(
        cache, key, max_entry_size_in_bytes_copy, max_entry_size_in_rows_copy, min_query_runtime, squash_partial_results, max_block_size,
        write_to_memory_cache, on_disk_cache);
}

void QueryResultCache::clear(const std::optional<String> & tag)
{
    if (tag)
    {
        auto predicate = [tag](const Key & key, const Cache::MappedPtr &) { return key.tag == tag.value(); };
        cache.remove(predicate);
    }
    else
    {
        cache.clear();
    }

    std::lock_guard lock(mutex);
    times_executed.clear();

    /// Bump generation so new queries don't coalesce onto pre-clear executors. Already-waiting queries are unaffected.
    /// Bumped unconditionally even for tagged clears (we're assuming that SYSTEM CLEAR QUERY CACHE is rare)
    ++clear_generation;
}

bool QueryResultCache::canStoreEntries() const
{
    return entrySizeLimitsAllowEntries() && cache.maxSizeInBytes() != 0 && cache.maxCount() != 0;
}

bool QueryResultCache::entrySizeLimitsAllowEntries() const
{
    std::lock_guard lock(mutex);
    return max_entry_size_in_bytes != 0 && max_entry_size_in_rows != 0;
}

size_t QueryResultCache::maxSizeInBytes() const
{
    return cache.maxSizeInBytes();
}

size_t QueryResultCache::maxCount() const
{
    return cache.maxCount();
}

size_t QueryResultCache::maxEntrySizeInBytes() const
{
    std::lock_guard lock(mutex);
    return max_entry_size_in_bytes;
}

size_t QueryResultCache::sizeInBytes() const
{
    return cache.sizeInBytes();
}

size_t QueryResultCache::count() const
{
    return cache.count();
}

size_t QueryResultCache::recordQueryRun(const Key & key)
{
    std::lock_guard lock(mutex);
    size_t times = ++times_executed[key];
    // Regularly drop times_executed to avoid DOS-by-unlimited-growth.
    static constexpr auto TIMES_EXECUTED_MAX_SIZE = 10'000uz;
    if (times_executed.size() > TIMES_EXECUTED_MAX_SIZE)
        times_executed.clear();
    return times;
}

std::vector<QueryResultCache::Cache::KeyMapped> QueryResultCache::dump() const
{
    return cache.dump();
}

}
