#include <Interpreters/QueryOracles/OracleFixture.h>

#include <Access/ContextAccess.h>
#include <Access/EnabledRowPolicies.h>
#include <Interpreters/Context.h>
#include <Core/Settings.h>
#include <Poco/String.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Databases/IDatabase.h>

#include <atomic>

namespace DB
{

namespace Setting
{
    extern const SettingsUInt64 readonly;
    extern const SettingsBool allow_ddl;
    extern const SettingsUInt64 max_table_size_to_drop;
    extern const SettingsUInt64 max_partition_size_to_drop;
}

namespace
{
/// Process-global sequence for collision-free fixture names (no Date/rand available here).
std::atomic<UInt64> fixture_sequence{0};

bool isIdentifierChar(char c)
{
    return c == '_' || (c >= '0' && c <= '9') || (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z');
}

/// True if `name` occurs in `sql` as a whole identifier token, not merely as a substring. Needed
/// because fixture names share a prefix and differ only by a trailing sequence number, so a plain
/// `sql.contains("__oracle_fx_x_1")` would also match `__oracle_fx_x_10` and wrongly arm a DROP of
/// a table this instance never created (e.g. a preserved repro after a restart).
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
    settings.applyChanges(caller->getAccess()->getDefaultSettings());
    /// The fixture drops the tables it made, whatever their size.
    settings[Setting::max_table_size_to_drop] = 0;
    settings[Setting::max_partition_size_to_drop] = 0;
    context->setSettings(settings);
    return context;
}
}

OracleFixture::OracleFixture(std::string_view feature_, const ContextMutablePtr & caller_context)
    : feature(feature_)
{
    valid_ = environmentAllowsFixtures(caller_context);
    if (valid_)
        base_context = makeFixtureContext(caller_context);
}

OracleFixture::~OracleFixture()
{
    if (preserved)
        return;
    /// Drop in reverse creation order. executeStatement is fail-close and never throws, so this is
    /// destructor-safe; a failed drop just leaves the object for the next cleanup pass.
    for (auto it = teardown.rbegin(); it != teardown.rend(); ++it)
        OracleExec::executeStatement(*it, base_context);
}

std::string OracleFixture::allocName(std::string_view suffix)
{
    std::string name = "__oracle_fx_" + feature + "_" + std::to_string(fixture_sequence.fetch_add(1));
    if (!suffix.empty())
    {
        name += "_";
        name += suffix;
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
    /// DROP: after a server restart `fixture_sequence` starts over, so a name can collide with a
    /// table `preserve()` intentionally left behind for triage, which must survive that.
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

bool OracleFixture::createAuxiliary(const std::string & create_sql, const std::string & drop_sql)
{
    if (!OracleExec::executeStatement(create_sql, base_context))
        return false;
    teardown.push_back(drop_sql);
    return true;
}

}
