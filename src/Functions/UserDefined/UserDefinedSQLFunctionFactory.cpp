#include <Functions/UserDefined/UserDefinedSQLFunctionFactory.h>
#include <Common/CurrentThread.h>
#include <Common/logger_useful.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/ThreadStatus.h>

#include <AggregateFunctions/AggregateFunctionFactory.h>
#include <Analyzer/Resolve/FunctionCompositionRewrite.h>
#include <WindowFunctions/WindowFunctionFactory.h>
#include <Backups/RestorerFromBackup.h>
#include <Core/Settings.h>
#include <Functions/FunctionFactory.h>
#include <Functions/UserDefined/IUserDefinedSQLObjectsStorage.h>
#include <Functions/UserDefined/UserDefinedExecutableFunctionDriverUtils.h>
#include <Functions/UserDefined/UserDefinedExecutableFunctionFactory.h>
#include <Functions/UserDefined/UserDefinedSQLObjectType.h>
#include <Functions/UserDefined/UserDefinedSQLObjectsBackup.h>
#include <Functions/UserDefined/UserDefinedWebAssembly.h>
#include <Interpreters/Context.h>
#include <Interpreters/FunctionNameNormalizer.h>
#include <Interpreters/InterpreterFactory.h>
#include <Interpreters/NormalizeSelectWithUnionQueryVisitor.h>
#include <Interpreters/SelectIntersectExceptQueryVisitor.h>
#include <Parsers/ParserCreateFunctionQuery.h>
#include <Parsers/parseQuery.h>

#include <filesystem>
#include <Parsers/ASTCreateFunctionWithDriverQuery.h>
#include <Parsers/ASTCreateSQLFunctionQuery.h>
#include <Parsers/ASTCreateWasmFunctionQuery.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTTablesInSelectQuery.h>
#include <Common/escapeForFileName.h>
#include <Common/quoteString.h>

#include <optional>

namespace DB
{
namespace Setting
{
    extern const SettingsSetOperationMode except_default_mode;
    extern const SettingsSetOperationMode intersect_default_mode;
    extern const SettingsSetOperationMode union_default_mode;
    extern const SettingsBool log_queries;
    extern const SettingsUInt64 max_parser_backtracks;
    extern const SettingsUInt64 max_parser_depth;
}

namespace ErrorCodes
{
    extern const int FUNCTION_ALREADY_EXISTS;
    extern const int CANNOT_DROP_FUNCTION;
    extern const int CANNOT_CREATE_RECURSIVE_FUNCTION;
    extern const int BAD_ARGUMENTS;
    extern const int ILLEGAL_STREAM;
}


namespace
{
    void validateLambdaArgumentList(const ASTFunction & lambda_arguments_tuple)
    {
        UnorderedSetWithMemoryTracking<String> arguments;

        for (const auto & argument : lambda_arguments_tuple.arguments->children)
        {
            const auto * argument_identifier = argument->as<ASTIdentifier>();

            if (!argument_identifier)
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Lambda argument must be identifier");

            if (argument_identifier->name_parts.size() > 1)
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "Lambda argument identifier must contain single part. Actual {}",
                    argument_identifier->full_name);

            const auto & argument_name = argument_identifier->name();
            auto [_, inserted] = arguments.insert(argument_name);
            if (!inserted)
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Identifier {} already used as function parameter", argument_name);
        }
    }

    void validateNestedLambdaArgumentLists(const IAST & node)
    {
        const auto * nested_lambda = node.as<ASTFunction>();

        /// isASTLambdaFunction has established that the first argument is a `tuple` function carrying arguments.
        if (nested_lambda && isASTLambdaFunction(*nested_lambda))
            validateLambdaArgumentList(*nested_lambda->arguments->children[0]->as<ASTFunction>());

        for (const auto & child : node.children)
            validateNestedLambdaArgumentLists(*child);
    }

    void validateSQLFunctionRecursiveness(const IAST & node, const String & function_to_create)
    {
        for (const auto & child : node.children)
        {
            if (const auto * function = child->as<ASTFunction>(); function && !canBeUserDefinedSQLFunctionCall(*function))
            {
                validateSQLFunctionRecursiveness(*child, function_to_create);
                continue;
            }

            auto function_name_opt = tryGetFunctionName(child);
            if (function_name_opt && function_name_opt.value() == function_to_create
                && !isFunctionComposition(child->as<ASTFunction &>()))
                throw Exception(ErrorCodes::CANNOT_CREATE_RECURSIVE_FUNCTION, "You cannot create recursive function");

            validateSQLFunctionRecursiveness(*child, function_to_create);
        }
    }

    void validateSQLFunctionHasNoStream(const IAST & node)
    {
        const auto * table_expression = node.as<ASTTableExpression>();
        if (table_expression && table_expression->stream_settings)
            throw Exception(ErrorCodes::ILLEGAL_STREAM, "STREAM is not supported in a SQL user defined function");

        for (const auto & child : node.children)
            validateSQLFunctionHasNoStream(*child);
    }

    void validateSQLFunction(ASTPtr function, const String & name)
    {
        ASTFunction * lambda_function = function->as<ASTFunction>();

        if (!lambda_function)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Expected function, got: {}", function->formatForErrorMessage());

        if (lambda_function->name != "lambda")
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Expected lambda expression, got: {}", function->formatForErrorMessage());

        if (!lambda_function->arguments || lambda_function->arguments->children.size() != 2)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Lambda must have arguments and body");

        auto & lambda_function_expression_list = lambda_function->arguments->children;

        const ASTFunction * tuple_function_arguments = lambda_function_expression_list[0]->as<ASTFunction>();

        if (!tuple_function_arguments || !tuple_function_arguments->arguments || tuple_function_arguments->name != "tuple"
            || tuple_function_arguments->parameters)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Lambda must have valid arguments");

        validateLambdaArgumentList(*tuple_function_arguments);

        ASTPtr function_body = lambda_function_expression_list[1];
        if (!function_body)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Lambda must have valid function body");

        validateNestedLambdaArgumentLists(*function_body);
        validateSQLFunctionRecursiveness(*function_body, name);
        validateSQLFunctionHasNoStream(*function_body);
    }
}

ASTPtr normalizeCreateFunctionQuery(const IAST & create_function_query, const ContextPtr & context)
{
    auto ptr = create_function_query.clone();

    if (auto * query = typeid_cast<ASTCreateSQLFunctionQuery *>(ptr.get()))
    {
        query->if_not_exists = false;
        query->or_replace = false;
        FunctionNameNormalizer::visit(query->function_core.get());

        {
            SelectIntersectExceptQueryVisitor::Data data{context->getSettingsRef()[Setting::intersect_default_mode], context->getSettingsRef()[Setting::except_default_mode]};
            SelectIntersectExceptQueryVisitor{data}.visit(query->function_core);
        }
        {
            NormalizeSelectWithUnionQueryVisitor::Data data{context->getSettingsRef()[Setting::union_default_mode]};
            NormalizeSelectWithUnionQueryVisitor{data}.visit(query->function_core);
        }
    }

    if (auto * query = typeid_cast<ASTCreateWasmFunctionQuery *>(ptr.get()))
    {
        query->if_not_exists = false;
        query->or_replace = false;
    }

    if (auto * query = typeid_cast<ASTCreateFunctionWithDriverQuery *>(ptr.get()))
    {
        query->if_not_exists = false;
        query->or_replace = false;
        query->is_attach = true;
    }

    return ptr;
}

void checkFunctionDefinitionIsParsable(const IAST & create_function_query, const ContextPtr & context)
{
    if (!context->canQueryASTBeUnparsable())
        return;

    ParserCreateFunctionQuery parser;
    reparseDefinition(
        parser,
        create_function_query,
        "definition to store",
        context->getSettingsRef()[Setting::max_parser_depth],
        context->getSettingsRef()[Setting::max_parser_backtracks]);
}

bool canBeUserDefinedSQLFunctionCall(const ASTFunction & function)
{
    return !function.isOperator();
}

UserDefinedSQLFunctionFactory & UserDefinedSQLFunctionFactory::instance()
{
    static UserDefinedSQLFunctionFactory result;
    return result;
}

UserDefinedSQLFunctionFactory::UserDefinedSQLFunctionFactory()
    : WithContext(Context::getGlobalContextInstance())
{}

/// The shape of a definition that `UserDefinedSQLFunctionVisitor` relies on; `validateSQLFunction` adds the rules for new definitions.
static void validateSQLFunctionShape(const IAST & function)
{
    const auto * lambda_function = function.as<ASTFunction>();
    const auto * lambda_arguments = lambda_function && lambda_function->arguments && lambda_function->arguments->children.size() >= 2
        ? lambda_function->arguments->children[0]->as<ASTFunction>()
        : nullptr;

    if (!lambda_arguments || !lambda_arguments->arguments
        || !std::ranges::all_of(lambda_arguments->arguments->children, [](const ASTPtr & argument) { return argument->as<ASTIdentifier>() != nullptr; }))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Invalid SQL user defined function: {}", function.formatForErrorMessage());

    UnorderedSetWithMemoryTracking<String> argument_names;
    for (const auto & argument : lambda_arguments->arguments->children)
    {
        const auto & argument_name = argument->as<ASTIdentifier &>().name();
        if (!argument_names.insert(argument_name).second)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Identifier {} already used as function parameter", argument_name);
    }
}

static void checkIsNotBuiltIn(const String & function_name)
{
    if (FunctionFactory::instance().hasNameOrAlias(function_name))
        throw Exception(ErrorCodes::FUNCTION_ALREADY_EXISTS, "The function '{}' already exists", function_name);

    if (AggregateFunctionFactory::instance().hasNameOrAlias(function_name))
        throw Exception(ErrorCodes::FUNCTION_ALREADY_EXISTS, "The aggregate function '{}' already exists", function_name);

    if (WindowFunctionFactory::instance().hasNameOrAlias(function_name))
        throw Exception(ErrorCodes::FUNCTION_ALREADY_EXISTS, "The window function '{}' already exists", function_name);
}

static bool isBuiltInFunctionName(const String & function_name)
{
    return FunctionFactory::instance().hasNameOrAlias(function_name)
        || AggregateFunctionFactory::instance().hasNameOrAlias(function_name)
        || WindowFunctionFactory::instance().hasNameOrAlias(function_name);
}

/// Checks that a specified function can be registered, throws an exception if not.
static void checkCanBeRegistered(const ContextPtr & context, const String & function_name, const IAST & create_function_query, bool throw_if_exists)
{
    if (UserDefinedExecutableFunctionFactory::instance().has(function_name, context)) /// NOLINT(readability-static-accessed-through-instance)
        throw Exception(ErrorCodes::FUNCTION_ALREADY_EXISTS, "User defined executable function '{}' already exists", function_name);

    if (throw_if_exists && UserDefinedWebAssemblyFunctionFactory::instance().has(function_name)) /// NOLINT(readability-static-accessed-through-instance)
        throw Exception(ErrorCodes::FUNCTION_ALREADY_EXISTS, "User defined wasm function '{}' already exists", function_name);

    if (const auto * create_sql_function_query = typeid_cast<const ASTCreateSQLFunctionQuery *>(&create_function_query))
        validateSQLFunctionShape(*create_sql_function_query->function_core);
}

static void checkCanBeUnregistered(const ContextPtr & context, const String & function_name)
{
    /// A stored function can have the name of a built-in (it can predate the built-in); it must stay droppable.
    if (!context->getUserDefinedSQLObjectsStorage().has(function_name) && isBuiltInFunctionName(function_name))
        throw Exception(ErrorCodes::CANNOT_DROP_FUNCTION, "Cannot drop system function '{}'", function_name);

    if (UserDefinedExecutableFunctionFactory::instance().has(function_name, context)) // NOLINT(readability-static-accessed-through-instance)
        throw Exception(ErrorCodes::CANNOT_DROP_FUNCTION, "Cannot drop user defined executable function '{}'", function_name);
}

bool UserDefinedSQLFunctionFactory::registerFunction(const ContextMutablePtr & current_context, const String & function_name, ASTPtr create_function_query, bool throw_if_exists, bool replace_if_exists)
{
    checkCanBeRegistered(current_context, function_name, *create_function_query, throw_if_exists);
    create_function_query = normalizeCreateFunctionQuery(*create_function_query, current_context);
    checkFunctionDefinitionIsParsable(*create_function_query, current_context);

    try
    {
        auto & wasm_factory = UserDefinedWebAssemblyFunctionFactory::instance();
        std::optional<UserDefinedWebAssemblyFunctionFactory::RegisteredFunction> wasm_function;
        if (create_function_query->as<ASTCreateWasmFunctionQuery>())
            wasm_function = wasm_factory.prepareFunction(create_function_query, current_context->getWasmModuleManager());

        auto & loader = current_context->getUserDefinedSQLObjectsStorage();
        bool stored = loader.storeObject(
            current_context,
            UserDefinedSQLObjectType::Function,
            function_name,
            create_function_query,
            throw_if_exists,
            replace_if_exists,
            current_context->getSettingsRef());
        if (!stored)
            return false;

        if (wasm_function)
            wasm_factory.addOrReplace(std::move(*wasm_function));
        else if (replace_if_exists && wasm_factory.has(function_name))
            wasm_factory.dropIfExists(function_name);
    }
    catch (Exception & exception)
    {
        exception.addMessage(fmt::format("while adding user defined function {}", backQuote(function_name)));
        throw;
    }

    return true;
}

bool UserDefinedSQLFunctionFactory::createFunction(const ContextMutablePtr & current_context, const String & function_name, ASTPtr create_function_query, bool throw_if_exists, bool replace_if_exists)
{
    if (const auto * create_sql_function_query = typeid_cast<const ASTCreateSQLFunctionQuery *>(create_function_query.get()))
        validateSQLFunction(create_sql_function_query->function_core, function_name);

    checkIsNotBuiltIn(function_name);

    return registerFunction(current_context, function_name, std::move(create_function_query), throw_if_exists, replace_if_exists);
}

bool UserDefinedSQLFunctionFactory::unregisterFunction(const ContextMutablePtr & current_context, const String & function_name, bool throw_if_not_exists)
{
    checkCanBeUnregistered(current_context, function_name);

    try
    {
        auto & storage = current_context->getUserDefinedSQLObjectsStorage();
        bool removed = storage.removeObject(
            current_context,
            UserDefinedSQLObjectType::Function,
            function_name,
            throw_if_not_exists);
        if (!removed)
            return false;
    }
    catch (Exception & exception)
    {
        exception.addMessage(fmt::format("while removing user defined function {}", backQuote(function_name)));
        throw;
    }

    /// If deleted function is a WASM function, remove it from WASM function factory as well
    /// After that wasm modules can be safely dropped as well, since no functions refer to them
    UserDefinedWebAssemblyFunctionFactory::instance().dropIfExists(function_name);

    return true;
}

/// Records the use of a SQL user-defined function in system.query_log. Driver-created executable
/// functions are persisted in the same SQL-object storage, but they are executable UDFs (recorded
/// separately as ExecutableUserDefinedFunction), so they must not be reported as SQL UDFs here.
static void recordSQLUserDefinedFunctionUse(const ASTPtr & ast, const String & function_name)
{
    if (!ast || ast->as<ASTCreateFunctionWithDriverQuery>() || !CurrentThread::isInitialized())
        return;

    auto query_context = CurrentThread::get().tryGetQueryContext();
    if (query_context && query_context->getSettingsRef()[Setting::log_queries])
        query_context->addQueryFactoriesInfo(Context::QueryLogFactories::SQLUserDefinedFunction, function_name);
}

ASTPtr UserDefinedSQLFunctionFactory::get(const String & function_name) const
{
    ASTPtr ast = getContext()->getUserDefinedSQLObjectsStorage().get(function_name);
    recordSQLUserDefinedFunctionUse(ast, function_name);
    return ast;
}

ASTPtr UserDefinedSQLFunctionFactory::tryGet(const std::string & function_name) const
{
    ASTPtr ast = getContext()->getUserDefinedSQLObjectsStorage().tryGet(function_name);
    /// A definition stored under the name of a built-in is not used: the name means the built-in.
    if (ast && isBuiltInFunctionName(function_name))
        return nullptr;
    recordSQLUserDefinedFunctionUse(ast, function_name);
    return ast;
}

bool UserDefinedSQLFunctionFactory::has(const String & function_name) const
{
    return getContext()->getUserDefinedSQLObjectsStorage().has(function_name) && !isBuiltInFunctionName(function_name);
}

bool UserDefinedSQLFunctionFactory::canHaveName(const String & function_name, const ContextPtr & query_context) const
{
    /// WebAssembly and driver-based functions are in the storage too, and `CREATE OR REPLACE FUNCTION` can replace them.
    return !isBuiltInFunctionName(function_name)
        && (getContext()->getUserDefinedSQLObjectsStorage().has(function_name)
            || !UserDefinedExecutableFunctionFactory::instance().has(function_name, query_context)); /// NOLINT(readability-static-accessed-through-instance)
}

VectorWithMemoryTracking<String> UserDefinedSQLFunctionFactory::getAllRegisteredNames() const
{
    return getContext()->getUserDefinedSQLObjectsStorage().getAllObjectNames();
}

bool UserDefinedSQLFunctionFactory::empty() const
{
    return getContext()->getUserDefinedSQLObjectsStorage().empty();
}

void UserDefinedSQLFunctionFactory::backup(BackupEntriesCollector & backup_entries_collector, const String & data_path_in_backup) const
{
    backupUserDefinedSQLObjects(
        backup_entries_collector,
        data_path_in_backup,
        UserDefinedSQLObjectType::Function,
        getContext()->getUserDefinedSQLObjectsStorage().getAllObjects());
}

void UserDefinedSQLFunctionFactory::restore(RestorerFromBackup & restorer, const String & data_path_in_backup)
{
    auto restored_functions = restoreUserDefinedSQLObjects(restorer, data_path_in_backup, UserDefinedSQLObjectType::Function);
    const auto & restore_settings = restorer.getRestoreSettings();
    bool throw_if_exists = (restore_settings.create_function == RestoreUDFCreationMode::kCreate);
    bool replace_if_exists = (restore_settings.create_function == RestoreUDFCreationMode::kReplace);
    auto restore_context = restorer.getContext();
    for (const auto & [function_name, create_function_query] : restored_functions)
        registerFunction(restore_context, function_name, create_function_query, throw_if_exists, replace_if_exists);
}

void UserDefinedSQLFunctionFactory::loadFunctions(IUserDefinedSQLObjectsStorage & function_storage, WasmModuleManager & wasm_module_manager)
{
    for (const auto & [name, create_function_query] : function_storage.getAllObjects())
    {
        try
        {
            if (create_function_query->as<ASTCreateWasmFunctionQuery>())
                UserDefinedWebAssemblyFunctionFactory::instance().addOrReplace(create_function_query, wasm_module_manager);
        }
        catch (Exception & exception)
        {
            exception.addMessage(fmt::format("while loading user defined function {}", backQuote(name)));
            throw;
        }
    }
}

void UserDefinedSQLFunctionFactory::reloadDriverBasedFunctions(
    const ContextMutablePtr & current_context, IUserDefinedSQLObjectsStorage & function_storage)
{
    auto log = getLogger("UserDefinedSQLFunctionFactory");

    String dynamic_dir = current_context->getDynamicUserDefinedExecutableFunctionsPath();
    if (!dynamic_dir.empty() && !dynamic_dir.ends_with('/'))
        dynamic_dir.push_back('/');

    for (const auto & [name, create_function_query] : function_storage.getAllObjects())
    {
        const auto * driver_ast = create_function_query->as<ASTCreateFunctionWithDriverQuery>();
        if (!driver_ast)
            continue;

        if (dynamic_dir.empty())
        {
            LOG_WARNING(log, "Cannot recreate driver-based function '{}' - dynamic_user_defined_executable_functions_path is not configured", name);
            continue;
        }

        /// Both XML and YAML are valid generated configuration formats - either is fine.
        const String escaped_name = escapeForFileName(name);
        const bool config_present = std::filesystem::exists(dynamic_dir + escaped_name + ".xml")
            || std::filesystem::exists(dynamic_dir + escaped_name + ".yaml");

        /// The generated config alone is not enough: it references the function's working
        /// directory, so a missing or invalid `.workdir` sidecar (or a missing directory it
        /// points to) also means the dynamic state has to be recreated.
        bool working_dir_present = false;
        if (config_present)
        {
            try
            {
                const String working_dir = UserDefinedExecutableFunctionDriverUtils::readDriverWorkingDirectory(current_context, name);
                working_dir_present = !working_dir.empty() && std::filesystem::is_directory(working_dir);
            }
            catch (...)
            {
                tryLogCurrentException(log, fmt::format("while reading the working directory of driver-based function {}", backQuote(name)));
            }
        }

        if (config_present && working_dir_present)
            continue;

        LOG_INFO(log, "Recreating driver-based function '{}' - dynamic {} is missing", name, config_present ? "working directory" : "configuration");

        try
        {
            /// Re-run the create flow via the interpreter, replacing the existing function.
            auto recreate_ast = create_function_query->clone();
            auto & recreate_driver_ast = recreate_ast->as<ASTCreateFunctionWithDriverQuery &>();
            recreate_driver_ast.is_attach = false;
            recreate_driver_ast.or_replace = true;
            recreate_driver_ast.if_not_exists = false;

            ASTPtr query = recreate_ast;
            auto interpreter = InterpreterFactory::instance().get(query, current_context);
            interpreter->execute();
        }
        catch (...)
        {
            tryLogCurrentException(log, fmt::format("while recreating driver-based function {}", backQuote(name)));
        }
    }
}

}
