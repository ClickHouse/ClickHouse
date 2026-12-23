#include <Interpreters/QueryOracles/OracleFixture.h>

#include <Access/ContextAccess.h>
#include <Access/EnabledRowPolicies.h>
#include <Interpreters/Context.h>
#include <Core/Settings.h>
#include <Poco/String.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Databases/IDatabase.h>
#include <Access/Common/AccessEntityType.h>
#include <Parsers/ASTDropQuery.h>
#include <Parsers/Access/ASTDropAccessEntityQuery.h>
#include <Parsers/Access/ASTRowPolicyName.h>
#include <Parsers/ParserQuery.h>
#include <Parsers/parseQuery.h>
#include <Common/Hex.h>
#include <Common/SettingsChanges.h>
#include <Common/quoteString.h>
#include <Common/SipHash.h>

#include <mutex>

namespace DB
{

namespace Setting
{
    extern const SettingsUInt64 readonly;
    extern const SettingsBool allow_ddl;
    extern const SettingsUInt64 max_table_size_to_drop;
    extern const SettingsUInt64 max_partition_size_to_drop;
    extern const SettingsBool apply_deleted_mask;
    extern const SettingsBool apply_patch_parts;
}

namespace
{
/// The names allocated by the live fixtures of the server: two fixtures never get the same name.
std::mutex live_names_mutex;
std::unordered_set<std::string> live_names TSA_GUARDED_BY(live_names_mutex);

/// The tag of the names of the fixtures of this thread, see `ScopedOracleFixtureNaming`.
thread_local std::string current_name_tag;

std::string nameTagOf(const std::string & query_id)
{
    return getHexUIntLowercase(sipHash64(query_id));
}

bool isIdentifierChar(char c)
{
    return c == '_' || (c >= '0' && c <= '9') || (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z');
}

/// True if `name` occurs in `sql` as a whole identifier token, not merely as a substring. Needed
/// because fixture names share a prefix and differ only by a trailing number, so a plain
/// `sql.contains("__oracle_fx_x_t_1")` would also match `__oracle_fx_x_t_10` and wrongly arm a DROP
/// of a table this instance never created (e.g. a preserved repro).
bool sqlNamesIdentifier(const std::string & sql, const std::string & name)
{
    for (size_t pos = sql.find(name); pos != std::string::npos; pos = sql.find(name, pos + 1))
    {
        const bool left_boundary = pos == 0 || !isIdentifierChar(sql[pos - 1]);
        const size_t end = pos + name.size();
        const bool right_boundary = end >= sql.size() || !isIdentifierChar(sql[end]);
        if (left_boundary && right_boundary)
            return true;
    }
    return false;
}

bool environmentAllowsFixtures(const ContextMutablePtr & context)
{
    /// Read-only sessions (CLI `--readonly`, idempotent HTTP methods, a leaked `SET readonly`) and
    /// sessions with `allow_ddl = 0` must never be used to create or drop scratch objects: these are
    /// caller-owned access gates, so fail closed and let the fixture oracles skip.
    const auto & settings = context->getSettingsRef();
    if (settings[Setting::readonly] != 0 || !settings[Setting::allow_ddl])
        return false;

    const String db = context->getCurrentDatabase();
    if (db.empty() || db == "system" || db == "INFORMATION_SCHEMA" || db == "information_schema")
        return false;

    /// A Replicated database engine turns fixture DDL into replicated log entries — out of scope
    /// and potentially disruptive; skip it.
    try
    {
        auto database = DatabaseCatalog::instance().tryGetDatabase(db);
        if (!database || database->getEngineName() == "Replicated")
            return false;
    }
    catch (...)
    {
        /// Ok: fail-close: an unusable probe result means the oracle cannot evaluate, so skip.
        return false;
    }

    return true;
}
}

namespace
{
/// The context of the fixture statements: the caller's user and session, but not the caller's
/// settings. A setting of the caller can change what a fixture statement does in ways the
/// fixture cannot foresee (`async_insert`, `create_if_not_exists`, `max_table_size_to_drop`,
/// `ignore_drop_queries_probability`, ... each did), so instead of neutralizing them one by one the
/// fixture starts from the default settings. Only the defaults of the user's settings profiles are
/// applied on top, so that profile restrictions such as `readonly` or resource limits still hold;
/// the caller's own `SET`s and `SETTINGS` are dropped. Access is computed for the same user, so the
/// fixture never acts with more privileges than the caller (and `environmentAllowsFixtures` has
/// already refused a read-only or DDL-less caller).
ContextMutablePtr makeFixtureContext(const ContextMutablePtr & caller)
{
    auto context = Context::createCopy(caller);
    Settings settings;
    /// `compatibility` brings the defaults of an older version with it, for every setting at once.
    SettingsChanges profile_defaults = caller->getAccess()->getDefaultSettings();
    std::erase_if(profile_defaults, [](const SettingChange & change) { return change.name == "compatibility"; });
    settings.applyChanges(profile_defaults);
    /// The fixture statements are written for the default semantics of a query. A profile may change
    /// them (join strictness, NULL handling, set operations, aliases, the analyzer, the columns of `*`,
    /// the dialect, ...), and a probe would then compare two results of different meaning: the
    /// settings that change what a query means, as opposed to how fast it runs, are reset.
    for (const auto * name : {
             "join_default_strictness", "join_any_take_last_row", "join_use_nulls", "any_join_distinct_right_table_keys",
             "joined_subquery_requires_alias", "cross_to_inner_join_rewrite",
             "analyzer_compatibility_join_using_top_level_identifier",
             "transform_null_in", "aggregate_functions_null_for_empty", "cast_keep_nullable", "data_type_default_nullable",
             "group_by_use_nulls", "insert_null_as_default", "use_variant_as_common_type", "decimal_check_overflow",
             "union_default_mode", "except_default_mode", "intersect_default_mode",
             "prefer_column_name_to_alias", "enable_positional_arguments", "enable_named_columns_in_function_tuple",
             "asterisk_include_materialized_columns", "asterisk_include_alias_columns",
             "count_distinct_implementation", "totals_mode", "totals_auto_threshold", "final",
             "do_not_merge_across_partitions_select_final", "optimize_on_insert", "insert_deduplicate",
             "async_insert", "wait_for_async_insert", "lightweight_delete_mode",
             "session_timezone", "dialect", "allow_experimental_analyzer", "flatten_nested",
             "default_table_engine", "default_temporary_table_engine",
             "sql_compatible_division_for_integers", "function_concat_appends_elements_to_arrays_and_tuples",
             "group_by_unwrap_nested_tuples", "lag_lead_use_nulls", "to_start_of_interval_preserves_argument_type",
             "implicit_merge_of_aggregate_function_states", "json_extract_use_cast_string_to_date_time_mode",
             "json_use_optimized_type_conversion",
             /// The query-construction settings wrap every fixture query (`select = '0'` reads `SELECT 0 FROM (<probe>)`),
             /// and result or table filters and the query cache change the rows a probe reads.
             "select", "filter", "order", "sort", "page", "limit", "offset",
             "additional_result_filter", "additional_table_filters", "use_query_cache",
             /// The parts a seed INSERT makes: a probe may count on them.
             "max_block_size", "max_insert_block_size", "min_insert_block_size_rows", "min_insert_block_size_bytes",
             "max_insert_threads", "max_threads",
             /// A fixture reads only what it wrote itself. With parallel replicas or a distributed plan, a profile
             /// sends its reads to other sessions, which run with the settings profile of the user again (a
             /// `limit`, ...), not with the settings of the fixture.
             "allow_experimental_parallel_reading_from_replicas", "parallel_replicas_for_non_replicated_merge_tree",
             "max_parallel_replicas", "automatic_parallel_replicas_mode", "make_distributed_plan"})
        settings.setDefaultValue(name);
    /// The fixture drops the tables it made, whatever their size.
    settings[Setting::max_table_size_to_drop] = 0;
    settings[Setting::max_partition_size_to_drop] = 0;
    /// The reads of a fixture see every write it made: a profile must not hide deleted rows or the
    /// patch parts of lightweight updates from them.
    settings[Setting::apply_deleted_mask] = true;
    settings[Setting::apply_patch_parts] = true;
    context->setSettings(settings);
    /// The filters an HTTP request adds (`?filter=`, the URL path) are kept on the context, not in a setting.
    context->setHTTPCombinedFilter("");
    return context;
}
}

bool isLiveFixtureTableName(const std::string & table_name)
{
    std::lock_guard lock(live_names_mutex);
    return live_names.contains(table_name);
}

ScopedOracleFixtureNaming::ScopedOracleFixtureNaming(const std::string & query_id)
    : previous_tag(std::move(current_name_tag))
{
    current_name_tag = nameTagOf(query_id);
}

ScopedOracleFixtureNaming::~ScopedOracleFixtureNaming()
{
    current_name_tag = std::move(previous_tag);
}

OracleFixture::OracleFixture(std::string_view feature_, const ContextMutablePtr & caller_context)
    : feature(feature_)
    , name_tag(current_name_tag.empty() ? nameTagOf(caller_context->getCurrentQueryId()) : current_name_tag)
{
    valid_ = environmentAllowsFixtures(caller_context);
    if (valid_)
        base_context = makeFixtureContext(caller_context);
}

OracleFixture::~OracleFixture()
{
    /// Run the teardown in reverse creation order. It is not subject to the caller's quota, which the
    /// probe may have used up (see `executeTeardownStatement`). It is fail-close and never throws,
    /// so this is destructor-safe; a failed drop leaves the object behind.
    if (!preserved)
        for (auto it = teardown.rbegin(); it != teardown.rend(); ++it)
            OracleExec::executeTeardownStatement(*it, base_context);

    /// A preserved or left-behind table keeps its name taken: `canCreateTables` refuses to create it again.
    std::lock_guard lock(live_names_mutex);
    for (const auto & name : allocated)
        live_names.erase(name);
}

std::string OracleFixture::allocName(std::string_view suffix)
{
    std::string name;
    {
        std::lock_guard lock(live_names_mutex);
        do
        {
            name = "__oracle_fx_" + feature + "_" + name_tag + "_" + std::to_string(next_name_number++);
            if (!suffix.empty())
            {
                name += "_";
                name += suffix;
            }
        } while (!live_names.insert(name).second);
    }
    /// Only remembered here; `execute` arms its DROP once a CREATE naming it succeeds.
    allocated.push_back(name);
    return name;
}

bool OracleFixture::execute(const std::string & sql, const SettingsOverlay & overlay)
{
    return !tryExecute(sql, overlay).error_code;
}

OracleExec::StatementOutcome OracleFixture::tryExecute(const std::string & sql, const SettingsOverlay & overlay)
{
    if (!canCreateTables(sql))
        return {.error_code = -1, .error_message = "a fixture table name is taken or the caller may not drop it"};
    /// The names are free (checked above), so whatever exists under them after this statement was
    /// created by it: arm the drops before running it, so that a CREATE that takes effect but then
    /// reports an error still gets its table dropped.
    const std::vector<std::string> created_now = armDropsForCreate(sql);
    auto outcome = OracleExec::tryExecuteStatement(sql, base_context, overlay);
    if (outcome.error_code)
        return outcome;
    /// A row policy of the caller (on the table name or on the whole database) filters the reads of
    /// a fixture table, so two fixture tables with the same data could show different rows, and the
    /// oracle would take that for a bug of the feature it checks. Give up on such a fixture: the
    /// tables are dropped as usual.
    const String database = base_context->getCurrentDatabase();
    for (const auto & name : created_now)
    {
        const auto filter = base_context->getRowPolicyFilter(database, name, RowPolicyFilterType::SELECT_FILTER);
        if (filter && filter->expression)
            return {.error_code = -1, .error_message = "a row policy filters the reads of fixture table " + name};
    }
    return outcome;
}

namespace
{
bool isCreateStatement(const std::string & sql)
{
    const size_t start = sql.find_first_not_of(" \t\r\n");
    return start != std::string::npos && Poco::toUpper(sql.substr(start, 6)) == "CREATE";
}
}

bool OracleFixture::canCreateTables(const std::string & sql) const
{
    if (!isCreateStatement(sql))
        return true;
    const String database = base_context->getCurrentDatabase();
    /// Everything the fixture does with its tables: create, seed, read and drop them. All of it is
    /// checked for every name allocated so far before the first CREATE, so that a probe either can
    /// run to the end or creates nothing; a statement that fails for lack of a grant would otherwise
    /// look like a failure of the feature under test.
    const AccessFlags needed = AccessFlags(AccessType::CREATE_TABLE) | AccessType::INSERT | AccessType::SELECT
        | AccessType::DROP_TABLE;
    try
    {
        const auto access = base_context->getAccess();
        for (const auto & name : allocated)
            if (!armed.contains(name) && !access->isGranted(needed, database, name))
                return false;
        for (const auto & name : allocated)
        {
            if (armed.contains(name) || !sqlNamesIdentifier(sql, name))
                continue;
            /// The name must not resolve yet, neither to a table of the database (a table left by
            /// `preserve()`) nor to a temporary table of the caller's session: the fixture's
            /// statements name their tables without a database, so they would read and write that
            /// temporary table instead of the one the CREATE makes.
            const StorageID resolved = base_context->tryResolveStorageID(StorageID{"", name});
            if (!resolved || resolved.database_name == DatabaseCatalog::TEMPORARY_DATABASE
                || DatabaseCatalog::instance().isTableExist(resolved, base_context))
                return false;
        }
    }
    catch (...)
    {
        /// Ok: fail-close: an unusable probe result means the oracle cannot evaluate, so skip.
        return false;
    }
    return true;
}

std::vector<std::string> OracleFixture::armDropsForCreate(const std::string & sql)
{
    std::vector<std::string> armed_now;
    /// Only a CREATE that names an allocated table makes this instance the owner of that table, and
    /// it runs only after `canCreateTables` found the name free. A bare allocation must not arm a
    /// DROP: a later query with the same id gets the same names, so a name can collide with a table
    /// `preserve()` intentionally left behind for triage, which must survive that.
    if (!isCreateStatement(sql))
        return armed_now;
    for (const auto & name : allocated)
    {
        if (armed.contains(name) || !sqlNamesIdentifier(sql, name))
            continue;
        armed.insert(name);
        teardown.push_back("DROP TABLE IF EXISTS " + name + " SYNC");
        armed_now.push_back(name);
    }
    return armed_now;
}

std::optional<std::string> OracleFixture::prepareTeardown(const std::string & drop_sql) const
{
    try
    {
        const char * begin = drop_sql.data();
        const char * end = begin + drop_sql.size();
        ParserQuery parser(end, /*allow_settings_after_format_in_insert=*/ false, /*implicit_select=*/ false);
        const ASTPtr ast = parseQuery(
            parser, begin, end, "", DBMS_DEFAULT_MAX_QUERY_SIZE, DBMS_DEFAULT_MAX_PARSER_DEPTH, DBMS_DEFAULT_MAX_PARSER_BACKTRACKS);
        const String current_database = base_context->getCurrentDatabase();
        const auto access = base_context->getAccess();

        if (const auto * drop = ast->as<ASTDropQuery>())
        {
            /// The access `InterpreterDropQuery` checks: a materialized view is a view.
            if (drop->kind != ASTDropQuery::Kind::Drop || !drop->table || !(drop->is_view || drop->is_dictionary))
                return std::nullopt;
            const String database = drop->getDatabase().empty() ? current_database : drop->getDatabase();
            const String name = drop->getTable();
            if (!access->isGranted(drop->is_dictionary ? AccessType::DROP_DICTIONARY : AccessType::DROP_VIEW, database, name))
                return std::nullopt;
            /// The name must not resolve yet, neither to a table of the database nor to a temporary table of the caller's
            /// session: an unqualified DROP of the object would drop that temporary table and leave the object behind.
            const StorageID resolved = base_context->tryResolveStorageID(StorageID{drop->getDatabase(), name});
            if (!resolved || resolved.database_name == DatabaseCatalog::TEMPORARY_DATABASE
                || DatabaseCatalog::instance().isTableExist(resolved, base_context)
                || DatabaseCatalog::instance().isDictionaryExist(StorageID{database, name}))
                return std::nullopt;
            return String(drop->is_dictionary ? "DROP DICTIONARY IF EXISTS " : "DROP VIEW IF EXISTS ") + backQuoteIfNeed(database) + "."
                + backQuoteIfNeed(name);
        }

        if (const auto * drop = ast->as<ASTDropAccessEntityQuery>();
            drop && drop->type == AccessEntityType::ROW_POLICY && drop->row_policy_names)
        {
            /// The access `InterpreterDropAccessEntityQuery` checks for a row policy: on its table.
            for (const auto & name : drop->row_policy_names->full_names)
            {
                const String database = name.database.empty() ? current_database : name.database;
                if (!access->isGranted(AccessType::DROP_ROW_POLICY, database, name.table_name))
                    return std::nullopt;
            }
            if (drop->row_policy_names->full_names.empty())
                return std::nullopt;
            return drop_sql;
        }
        return std::nullopt;
    }
    catch (...)
    {
        /// Ok: fail-close: an unverifiable teardown means the object is not created.
        return std::nullopt;
    }
}

bool OracleFixture::createAuxiliary(const std::string & create_sql, const std::string & drop_sql)
{
    auto teardown_sql = prepareTeardown(drop_sql);
    if (!teardown_sql)
        return false;
    if (!OracleExec::executeStatement(create_sql, base_context))
        return false;
    teardown.push_back(std::move(*teardown_sql));
    return true;
}

}
