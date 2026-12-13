#include <TableFunctions/TableFunctionFactory.h>

#include <Interpreters/Context.h>
#include <Common/CurrentThread.h>
#include <Common/ThreadStatus.h>
#include <Common/Exception.h>
#include <Common/KnownObjectNames.h>
#include <Core/Settings.h>
#include <IO/WriteHelpers.h>
#include <Parsers/ASTFunction.h>


namespace DB
{
namespace Setting
{
    extern const SettingsBool log_queries;
}

namespace ErrorCodes
{
    extern const int UNKNOWN_FUNCTION;
    extern const int LOGICAL_ERROR;
}

void TableFunctionFactory::registerFunction(
    const std::string & name, Value value, Case case_sensitiveness)
{
    if (value.secret_arguments.hasArgumentSecrets())
        lowercase_names_with_argument_secrets.insert(Poco::toLower(name));

    if (!table_functions.emplace(name, value).second)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "TableFunctionFactory: the table function name '{}' is not unique", name);

    if (case_sensitiveness == Case::Insensitive
        && !case_insensitive_table_functions.emplace(Poco::toLower(name), value).second)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "TableFunctionFactory: "
                        "the case insensitive table function name '{}' is not unique", name);

    KnownTableFunctionNames::instance().add(name, (case_sensitiveness == Case::Insensitive));
}

TableFunctionPtr TableFunctionFactory::get(
    const ASTPtr & ast_function,
    ContextPtr context,
    bool is_replayed_definition,
    bool creates_table) const
{
    const auto * table_function = ast_function->as<ASTFunction>();
    if (!table_function)
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "Expected a table function (ASTFunction) but got '{}'", ast_function->formatForErrorMessage());

    auto res = tryGet(table_function->name, context);
    if (!res)
    {
        auto hints = getHints(table_function->name);
        if (!hints.empty())
            throw Exception(ErrorCodes::UNKNOWN_FUNCTION, "Unknown table function {}. Maybe you meant: {}", table_function->name, toString(hints));
        throw Exception(ErrorCodes::UNKNOWN_FUNCTION, "Unknown table function {}", table_function->name);
    }

    if (context->runsWithOverriddenSQLSecurity())
    {
        res->checkCanBeUsedWithOverriddenSQLSecurity();
        checkNestedTableFunctionsCanBeUsedWithOverriddenSQLSecurity(ast_function, context);
    }

    res->setReplayedDefinition(is_replayed_definition);
    res->setCreatesTable(creates_table);
    res->parseArguments(ast_function, context);
    return res;
}

TableFunctionPtr TableFunctionFactory::tryGet(
        const std::string & name_param,
        ContextPtr) const
{
    String name = getAliasToOrName(name_param);
    TableFunctionPtr res;

    auto it = table_functions.find(name);
    if (table_functions.end() != it)
    {
        res = it->second.creator();
    }
    else
    {
        it = case_insensitive_table_functions.find(Poco::toLower(name));
        if (case_insensitive_table_functions.end() != it)
            res = it->second.creator();
    }

    if (!res)
        return nullptr;

    if (CurrentThread::isInitialized())
    {
        auto query_context = CurrentThread::get().tryGetQueryContext();
        if (query_context && query_context->getSettingsRef()[Setting::log_queries])
            query_context->addQueryFactoriesInfo(Context::QueryLogFactories::TableFunction, name);
    }

    return res;
}

bool TableFunctionFactory::isTableFunctionName(const std::string & name) const
{
    String canonical_name = getAliasToOrName(name);
    if (table_functions.contains(canonical_name))
        return true;
    return case_insensitive_table_functions.contains(Poco::toLower(canonical_name));
}

const SecretArgumentsSpec * TableFunctionFactory::tryGetSecretArgumentsSpec(const String & name_param) const
{
    String name = getAliasToOrName(name_param);
    if (auto it = table_functions.find(name); it != table_functions.end())
        return &it->second.secret_arguments;
    if (auto it = case_insensitive_table_functions.find(Poco::toLower(name)); it != case_insensitive_table_functions.end())
        return &it->second.secret_arguments;
    return nullptr;
}

bool TableFunctionFactory::hasArgumentSecretsIgnoringCase(const String & name) const
{
    return lowercase_names_with_argument_secrets.contains(Poco::toLower(name));
}

std::optional<FunctionDocumentation> TableFunctionFactory::tryGetDocumentation(const String & name) const
{
    return tryGetDocumentationImpl(name);
}

std::optional<FunctionDocumentation> TableFunctionFactory::tryGetDocumentationImpl(const String & name_param) const
{
    String name = getAliasToOrName(name_param);
    Value found;

    /// Find by exact match.
    if (auto it = table_functions.find(name); it != table_functions.end())
    {
        found = it->second;
    }

    if (auto jt = case_insensitive_table_functions.find(Poco::toLower(name)); jt != case_insensitive_table_functions.end())
        found = jt->second;

    if (found.creator)
        return found.documentation;

    return {};
}

std::optional<TableFunctionProperties> TableFunctionFactory::tryGetProperties(const String & name) const
{
    return tryGetPropertiesImpl(name);
}

std::optional<TableFunctionProperties> TableFunctionFactory::tryGetPropertiesImpl(const String & name_param) const
{
    String name = getAliasToOrName(name_param);
    Value found;

    /// Find by exact match.
    if (auto it = table_functions.find(name); it != table_functions.end())
    {
        found = it->second;
    }

    if (auto jt = case_insensitive_table_functions.find(Poco::toLower(name)); jt != case_insensitive_table_functions.end())
        found = jt->second;

    if (found.creator)
        return found.properties;

    return {};
}

TableFunctionFactory & TableFunctionFactory::instance()
{
    static TableFunctionFactory ret;
    return ret;
}

void forEachNestedTableFunction(
    const ASTPtr & ast, const ContextPtr & context, const std::function<void(const ASTFunction &, const ITableFunction &)> & visit)
{
    for (const auto & child : ast->children)
    {
        if (const auto * function = child->as<ASTFunction>())
            if (const auto table_function = TableFunctionFactory::instance().tryGet(function->name, context))
                visit(*function, *table_function);
        forEachNestedTableFunction(child, context, visit);
    }
}

void checkNestedTableFunctionsCanBeUsedWithOverriddenSQLSecurity(const ASTPtr & ast, const ContextPtr & context)
{
    forEachNestedTableFunction(
        ast, context, [](const ASTFunction &, const ITableFunction & table_function) { table_function.checkCanBeUsedWithOverriddenSQLSecurity(); });
}

}
