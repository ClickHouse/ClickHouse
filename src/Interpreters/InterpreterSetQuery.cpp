#include <Backups/BackupSettings.h>
#include <Backups/RestoreSettings.h>
#include <Core/Settings.h>
#include <Databases/DatabaseFactory.h>
#include <Databases/IDatabase.h>
#include <Formats/FormatFactory.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/InterpreterCreateQuery.h>
#include <Interpreters/InterpreterFactory.h>
#include <Interpreters/InterpreterSetQuery.h>
#include <Interpreters/ReplaceQueryParameterVisitor.h>
#include <Interpreters/executeQuery.h>
#include <Parsers/ASTBackupQuery.h>
#include <Parsers/ASTCreateQuery.h>
#include <Parsers/ASTExplainQuery.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTInsertQuery.h>
#include <Parsers/ASTQueryWithOutput.h>
#include <Parsers/ASTSelectQuery.h>
#include <Parsers/ASTSelectWithUnionQuery.h>
#include <Parsers/ASTSetQuery.h>
#include <Storages/MemorySettings.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Storages/StorageFactory.h>
#include <Common/SettingsChanges.h>

#include <utility>

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
}

namespace Setting
{
    extern const SettingsDefaultTableEngine default_table_engine;
    extern const SettingsDefaultTableEngine default_temporary_table_engine;
    extern const SettingsString input_format;
    extern const SettingsString format;
    extern const SettingsMap http_response_headers;
}

namespace
{
/// `compression` shapes the HTTP *response body*: `HTTPHandler` sets up the response buffers from it
/// before the query runs, so by the time an in-query `SETTINGS` clause is interpreted the buffers
/// are already fixed and the setting has no effect. Reject it with a clear message instead of
/// silently ignoring it; it must be supplied via the HTTP URL parameter, the URL path file
/// extension, or a user profile. (The query-construction settings `select`/`filter`/`order`/`sort`/
/// `page` are applied by the engine on the parsed AST, so they *do* work via an in-query SETTINGS
/// clause and are not rejected here.)
void rejectHTTPOnlyConstructionSettings(const ASTSetQuery & set_query)
{
    /// Both in-query forms set the setting: `name = value` lands in `changes`, `name = DEFAULT` in
    /// `default_settings`. A bare `compression = DEFAULT` would otherwise slip through and silently
    /// reset the setting after the response buffers were already built, so reject both forms.
    auto reject = [](std::string_view name)
    {
        if (name == "compression")
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Setting 'compression' shapes the HTTP response body and is consumed before the query "
                "is executed, so it has no effect when set via an in-query SETTINGS clause. Set it via "
                "the `compression` HTTP URL parameter, a compressed file extension in the URL path, or "
                "a user profile instead.");
    };
    for (const auto & change : set_query.changes)
        reject(change.name);
    for (const auto & name : set_query.default_settings)
        reject(name);
}

}

BlockIO InterpreterSetQuery::execute()
{
    const auto & ast = query_ptr->as<ASTSetQuery &>();
    /// Resolve query parameters used as setting values, e.g. `SET max_threads = {threads:UInt64}`.
    /// Work on a copy so the original AST keeps the placeholders: they are still needed by the
    /// old-server compatibility rewrite in ClientBase::processOrdinaryQuery.
    SettingsChanges changes = ast.changes;
    replaceQueryParametersInSettingsChanges(changes, getContext()->getQueryParameters(), getFormatSettings(getContext()));
    /// A session-wide value would also detach the `SET` that turns it back off,
    /// which is likely to cause confusion.
    if (changes.tryGet("run_query_in_background"))
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "run_query_in_background cannot be changed with SET, because it must be requested per query. "
            "Pass it as a query setting, or set it at the user or profile level");
    /// Pass as const on purpose: the non-const checkSettingsConstraints overload rewrites the
    /// changes (dropping no-op changes), which would lose the "changed" flag for a setting
    /// explicitly set to its current value. The original code applies const `ast.changes`.
    getContext()->checkSettingsConstraints(std::as_const(changes), SettingSource::QUERY);
    /// Checked before anything is applied, so that a violation leaves the whole statement without effect.
    getContext()->checkSettingsConstraintsForSettingsReset(ast.default_settings, changes, SettingSource::QUERY);
    auto session_context = getContext()->getSessionContext();
    /// An invalid value would fail every later HTTP query of the session.
    if (getContext()->getClientInfo().interface == ClientInfo::Interface::HTTP && changesHTTPResponseHeaders(ast))
    {
        auto scratch_context = Context::createCopy(getContext());
        scratch_context->applySettingsChanges(changes);
        scratch_context->resetSettingsToDefaultValue(ast.default_settings);
        QueryResultDetails result_details;
        fillHTTPResponseHeaders(scratch_context->getSettingsRef()[Setting::http_response_headers].value, result_details);
    }
    session_context->applySettingsChanges(changes);
    session_context->addQueryParameters(ast.getQueryParametersMap());
    session_context->resetSettingsToDefaultValue(ast.default_settings);
    session_context->reportObsoleteSettingsReset(ast.default_settings);
    return {};
}

bool InterpreterSetQuery::changesHTTPResponseHeaders(const ASTSetQuery & ast)
{
    return ast.changes.tryGet("http_response_headers") || ast.changes.tryGet("profile")
        || std::ranges::contains(ast.default_settings, "http_response_headers");
}


void InterpreterSetQuery::executeForCurrentContext(bool ignore_setting_constraints)
{
    const auto & ast = query_ptr->as<ASTSetQuery &>();
    /// Resolve query parameters used as setting values, e.g. `SELECT ... SETTINGS max_threads = {threads:UInt64}`.
    /// Work on a copy so the original AST keeps the placeholders (see the note in execute()).
    SettingsChanges changes = ast.changes;
    replaceQueryParametersInSettingsChanges(changes, getContext()->getQueryParameters(), getFormatSettings(getContext()));
    /// const on purpose - see the note in execute().
    if (!ignore_setting_constraints)
    {
        getContext()->checkSettingsConstraints(std::as_const(changes), SettingSource::QUERY);
        getContext()->checkSettingsConstraintsForSettingsReset(ast.default_settings, changes, SettingSource::QUERY);
        rejectHTTPOnlyConstructionSettings(ast);
    }
    getContext()->applySettingsChanges(changes);
    getContext()->resetSettingsToDefaultValue(ast.default_settings);
    getContext()->reportObsoleteSettingsReset(ast.default_settings);
}

static void applySettingsFromSelectWithUnion(const ASTSelectWithUnionQuery & select_with_union, ContextMutablePtr context)
{
    const ASTs & children = select_with_union.list_of_selects->children;
    if (children.empty())
        return;

    // We might have an arbitrarily complex UNION tree, so just give
    // up if the last first-order child is not a plain SELECT.
    // It is flattened later, when we process UNION ALL/DISTINCT.
    const auto * last_select = children.back()->as<ASTSelectQuery>();
    if (last_select && last_select->settings())
        InterpreterSetQuery(last_select->settings(), context).executeForCurrentContext(/* ignore_setting_constraints= */ false);
}

namespace
{
/// For `CREATE TABLE dst AS src [storage_clauses]` without an explicit ENGINE, the engine is inherited from the
/// source table `src` (see `InterpreterCreateQuery::setEngine`). Resolve that engine's name so the SETTINGS clause
/// is split (engine settings vs query settings) against the engine the table will actually have, rather than the
/// default one: otherwise an engine-specific setting of the inherited engine (for example `join_use_nulls` for a
/// `Join` source) would be misclassified as a query setting, hoisted into the context, and dropped from the
/// persisted table definition. Returns nullopt when the source cannot be inspected or has no engine of its own
/// (for example a table function source); the caller then falls back to the default engine, which matches what
/// `setEngine` does in those cases.
std::optional<String> getInheritedEngineName(const ASTCreateQuery & create, ContextMutablePtr context)
{
    if (create.as_table.empty())
        return {};

    auto database = DatabaseCatalog::instance().tryGetDatabase(context->resolveDatabase(create.as_database));
    if (!database)
        return {};

    auto as_create_ptr = database->tryGetCreateTableQuery(create.as_table, context);
    if (!as_create_ptr)
        return {};

    const auto & as_create = as_create_ptr->as<ASTCreateQuery &>();

    /// For a materialized view source the engine and keys live in the inner storage definition.
    const ASTStorage * as_storage = as_create.is_materialized_view ? as_create.getTargetInnerEngine(ViewTarget::To) : as_create.storage;
    if (as_storage && as_storage->engine)
        return as_storage->engine->name;

    return {};
}

std::optional<String> getTableStorageName(const ASTCreateQuery & create, ContextMutablePtr context)
{
    if ((create.database && !create.table) || create.isView())
        return {};
    if (create.storage->engine)
        return create.storage->engine->name;

    /// Temporary tables never inherit the source engine: `InterpreterCreateQuery::setEngine` resolves their
    /// engine to `default_temporary_table_engine` regardless of the `AS` source. Mirror that here so the SETTINGS
    /// clause is split against the engine the temporary table will actually have, instead of the inherited source
    /// engine. Otherwise an engine-specific setting of the source (for example `join_use_nulls` for a `Join` source)
    /// would be kept in the storage definition and then rejected by the actual engine (for example `Memory`).
    if (create.isTemporary())
    {
        auto default_temporary_engine = context->getSettingsRef()[Setting::default_temporary_table_engine];
        if (default_temporary_engine == DefaultTableEngine::None)
            return {};
        return default_temporary_engine.toString();
    }

    if (auto inherited_engine = getInheritedEngineName(create, context))
        return inherited_engine;

    if (auto engine_name = InterpreterCreateQuery::getDatabaseDefaultTableEngineName(create, context); !engine_name.empty())
        return engine_name;

    auto default_engine = context->getSettingsRef()[Setting::default_table_engine];
    if (default_engine == DefaultTableEngine::None)
        return {};
    return default_engine.toString();
}

/// `CREATE DATABASE` / `ATTACH DATABASE`: the query names a database and no table.
bool isDatabaseCreateQuery(const ASTCreateQuery & create)
{
    return create.database && !create.table;
}

/// Resolve the engine a `CREATE DATABASE`/`ATTACH DATABASE` will get, so its SETTINGS clause can be
/// split into engine settings and query settings. `Atomic` is the only default there is
/// (`default_database_engine` is obsolete), matching what `InterpreterCreateQuery::createDatabase`
/// fills in for a query without an `ENGINE` clause - keep the two in sync.
String getDatabaseEngineName(const ASTCreateQuery & create)
{
    if (create.storage && create.storage->engine)
        return create.storage->engine->name;
    return "Atomic";
}

/// Whether the engine the created object will have accepts settings, and which ones.
struct EngineSettingsSupport
{
    EngineSettingsSupport(bool supports_settings_, bool (*has_builtin_setting_fn_)(std::string_view))
        : supports_settings(supports_settings_), has_builtin_setting_fn(has_builtin_setting_fn_)
    {
        /// Both factories reject an engine that supports settings without naming them.
        chassert(!supports_settings || has_builtin_setting_fn);
    }

    [[nodiscard]] bool isEngineSetting(std::string_view name) const { return supports_settings && has_builtin_setting_fn(name); }

private:
    bool supports_settings;
    bool (*has_builtin_setting_fn)(std::string_view);
};

/// Returns nullopt when the engine cannot be resolved; the SETTINGS clause must then be left
/// untouched, so that the interpreter can report the engine problem itself.
std::optional<EngineSettingsSupport> getEngineSettingsSupport(const ASTCreateQuery & create, ContextMutablePtr context)
{
    if (isDatabaseCreateQuery(create))
    {
        const auto * features = DatabaseFactory::instance().tryGetDatabaseEngineFeatures(getDatabaseEngineName(create));
        if (!features)
            return {};
        return EngineSettingsSupport{features->supports_settings, features->has_builtin_setting_fn};
    }

    auto storage_name = getTableStorageName(create, context);
    if (!storage_name)
        return {};
    const auto & features = StorageFactory::instance().getStorageFeatures(*storage_name);
    return EngineSettingsSupport{features.supports_settings, features.has_builtin_setting_fn};
}
}


void InterpreterSetQuery::getQuerySettingsFromEngineSettings(
    const ASTCreateQuery & create, ContextMutablePtr context_, SettingsChanges & changes, std::vector<String> & default_settings)
{
    /// The same conditions as in `applySettingsFromQuery`.
    if (create.select || create.settings_ast || !create.storage || !create.storage->settings
        || context_->getApplicationType() == Context::ApplicationType::CLIENT)
        return;

    auto engine_settings_support = getEngineSettingsSupport(create, context_);
    if (!engine_settings_support)
        return;

    const Settings & context_settings = context_->getSettingsRef();
    const ASTSetQuery & engine_settings = *create.storage->settings;
    for (const auto & change : engine_settings.changes)
        if (!engine_settings_support->isEngineSetting(change.name) && context_settings.has(change.name))
            changes.push_back(change);
    for (const auto & name : engine_settings.default_settings)
        if (!engine_settings_support->isEngineSetting(name) && context_settings.has(name))
            default_settings.push_back(name);
}

bool InterpreterSetQuery::queryAddsQueryParameters(const ASTPtr & ast)
{
    if (!ast)
        return false;
    if (const auto * explain_query = ast->as<ASTExplainQuery>())
        return queryAddsQueryParameters(explain_query->getExplainedQuery());
    const auto * insert_query = ast->as<ASTInsertQuery>();
    return insert_query && insert_query->settings_ast && !insert_query->settings_ast->as<const ASTSetQuery &>().query_parameters.empty();
}

void InterpreterSetQuery::applySettingsFromQuery(const ASTPtr & ast, ContextMutablePtr context_)
{
    if (!ast)
        return;

    /// First apply the outermost settings. Then they could be overridden by deeper settings.
    if (const auto * query_with_output = dynamic_cast<ASTQueryWithOutput *>(ast.get()))
    {
        if (query_with_output->settings_ast)
            InterpreterSetQuery(query_with_output->settings_ast, context_).executeForCurrentContext(/* ignore_setting_constraints= */ false);

        if (const auto * create_query = ast->as<ASTCreateQuery>(); create_query)
        {
            std::optional<EngineSettingsSupport> engine_settings_support;
            if (create_query->select)
            {
                applySettingsFromSelectWithUnion(create_query->select->as<ASTSelectWithUnionQuery &>(), context_);
            }
            else if (
                !create_query->settings_ast && create_query->storage && create_query->storage->settings
                && context_->getApplicationType() != Context::ApplicationType::CLIENT)
            {
                engine_settings_support = getEngineSettingsSupport(*create_query, context_);
            }

            if (engine_settings_support)
            {
                /// If we parsed one set of settings we don't know if it was the engine settings or the query settings
                /// We also want to allow users to mix them (so they don't need to declare SETTINGS engine_setting=0 SETTINGS query_setting=0
                /// So what we are going to do now is to check if each setting belongs to the engine or not, and if it doesn't
                /// then move it to the context

                const Settings & context_settings = context_->getSettingsRef();
                ASTSetQuery * engine_settings = create_query->storage->settings;
                for (auto it = engine_settings->changes.begin(); it != engine_settings->changes.end();)
                {
                    String & name = it->name;
                    if (!engine_settings_support->isEngineSetting(name) && context_settings.has(name))
                    {
                        /// A value-less `SETTINGS name` in a `CREATE` reaches the context here
                        /// rather than through `executeForCurrentContext`, and the constraint check
                        /// below converts the value first, so this has to come before it.
                        context_settings.checkShorthandChange(*it);
                        context_->checkSettingsConstraints(*it, SettingSource::QUERY);
                        context_->applySettingChange(*it);
                        it = engine_settings->changes.erase(it);
                    }
                    else
                    {
                        it++;
                    }
                }

                /// `SETTINGS name = DEFAULT` is parsed into `default_settings`, not `changes`; a reset of a
                /// query setting is hoisted the same way, otherwise it would be silently dropped below.
                for (auto it = engine_settings->default_settings.begin(); it != engine_settings->default_settings.end();)
                {
                    const String & name = *it;
                    if (!engine_settings_support->isEngineSetting(name) && context_settings.has(name))
                    {
                        std::vector<String> names{name};
                        context_->checkSettingsConstraintsForSettingsReset(names, SettingSource::QUERY);
                        context_->resetSettingsToDefaultValue(names);
                        context_->reportObsoleteSettingsReset(names);
                        it = engine_settings->default_settings.erase(it);
                    }
                    else
                    {
                        it++;
                    }
                }

                /// Prune the clause only when nothing at all is left for the engine, so that a
                /// remaining `= DEFAULT` or `param_x = ...` entry is still reported by the engine.
                if (engine_settings->changes.empty() && engine_settings->default_settings.empty()
                    && engine_settings->query_parameters.empty())
                    create_query->storage->reset(create_query->storage->settings);
            }
        }
    }

    if (const auto * select_query = ast->as<ASTSelectQuery>())
    {
        if (auto new_settings = select_query->settings())
            InterpreterSetQuery(new_settings, context_).executeForCurrentContext(/* ignore_setting_constraints= */ false);
    }
    else if (const auto * select_with_union_query = ast->as<ASTSelectWithUnionQuery>())
    {
        applySettingsFromSelectWithUnion(*select_with_union_query, context_);
    }
    else if (const auto * explain_query = ast->as<ASTExplainQuery>())
    {
        if (explain_query->settings_ast)
            InterpreterSetQuery(explain_query->settings_ast, context_).executeForCurrentContext(/* ignore_setting_constraints= */ false);

        applySettingsFromQuery(explain_query->getExplainedQuery(), context_);
    }
    else if (auto * insert_query = ast->as<ASTInsertQuery>())
    {
        context_->setInsertFormat(insert_query->format);
        if (insert_query->settings_ast)
        {
            /// INSERT parameters also bind placeholders in settings used to parse inline VALUES.
            const auto & settings = insert_query->settings_ast->as<const ASTSetQuery &>();
            if (!settings.query_parameters.empty())
                context_->addQueryParameters(settings.getQueryParametersMap());
            InterpreterSetQuery(insert_query->settings_ast, context_).executeForCurrentContext(/* ignore_setting_constraints= */ false);
        }
        /// Let `input_format` / `format` override the FORMAT used for `input()` schema inference too
        /// (mirrors `getSourceFromASTInsertQuery`, which resolves the reader format the same way).
        /// This runs after the INSERT's own `SETTINGS` clause is applied, so a
        /// `SETTINGS input_format = ...` on the INSERT is taken into account.
        if (const auto & s = context_->getSettingsRef(); !s[Setting::input_format].value.empty())
            context_->setInsertFormat(s[Setting::input_format]);
        else if (!s[Setting::format].value.empty())
            context_->setInsertFormat(s[Setting::format]);
    }
    else if (const auto * backup_query = ast->as<ASTBackupQuery>())
    {
        /// `BACKUP`/`RESTORE` queries store their settings in `ASTBackupQuery::settings`
        /// (not `settings_ast`), so they are not handled by the `settings_ast` branch
        /// above. We apply only the core query settings here, before `ProcessList::insert`,
        /// so that the `ProcessListElement` and `CancellationChecker` see the correct
        /// limits from the start. `BACKUP`/`RESTORE`-specific settings (`async`, `password`, etc.)
        /// are filtered out and are not applied to the context.
        ///
        /// We deliberately use the lightweight `extractCoreSettingsFromQuery` helpers
        /// here rather than `fromBackupQuery`/`fromRestoreQuery`, because this code path
        /// also runs on the client side (`ClientBase::processOrdinaryQuery`) BEFORE
        /// `ReplaceQueryParameterVisitor` has substituted query parameters in the AST.
        /// `BackupInfo::fromAST` (called from `fromBackupQuery` for `base_backup_name`)
        /// only accepts `ASTLiteral` arguments and would throw `BAD_ARGUMENTS` on an
        /// `ASTQueryParameter`. The lightweight helpers do not look at `base_backup_name`
        /// at all, so they work with parameterized queries. See issue #103324.
        if (backup_query->settings)
        {
            CoreSettingsFromQuery core = (backup_query->kind == ASTBackupQuery::Kind::BACKUP)
                ? BackupSettings::extractCoreSettingsFromQuery(*backup_query)
                : RestoreSettings::extractCoreSettingsFromQuery(*backup_query);
            replaceQueryParametersInSettingsChanges(core.changes, context_->getQueryParameters(), getFormatSettings(context_));

            /// Both carriers are checked before either is applied, so a violation leaves the statement without
            /// effect.
            ///
            /// The `changes` check keeps its emptiness guard, since it also runs a sanity clamp. const on
            /// purpose - see the note in execute().
            if (!core.changes.empty())
                context_->checkSettingsConstraints(std::as_const(core.changes), SettingSource::QUERY);
            context_->checkSettingsConstraintsForSettingsReset(core.default_names, core.changes, SettingSource::QUERY);
            rejectHTTPOnlyConstructionSettings(backup_query->settings->as<const ASTSetQuery &>());

            if (!core.changes.empty())
                context_->applySettingsChanges(core.changes);

            /// After the overrides, so a name in both carriers ends at its default, as in `SET x = 1, x = DEFAULT`.
            context_->resetSettingsToDefaultValue(core.default_names);
            context_->reportObsoleteSettingsReset(core.default_names);
        }
    }
}

void registerInterpreterSetQuery(InterpreterFactory & factory);
void registerInterpreterSetQuery(InterpreterFactory & factory)
{
    auto create_fn = [] (const InterpreterFactory::Arguments & args)
    {
        return std::make_unique<InterpreterSetQuery>(args.query, args.context);
    };
    factory.registerInterpreter("InterpreterSetQuery", create_fn);
}
}
