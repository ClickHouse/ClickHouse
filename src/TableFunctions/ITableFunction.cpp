#include <Access/ContextAccess.h>
#include <Analyzer/FunctionNode.h>
#include <Analyzer/IdentifierNode.h>
#include <Analyzer/TableFunctionNode.h>
#include <TableFunctions/ITableFunction.h>
#include <Storages/StorageFactory.h>
#include <Storages/StorageTableFunction.h>
#include <Access/Common/AccessFlags.h>
#include <Common/ProfileEvents.h>
#include <TableFunctions/TableFunctionFactory.h>
#include <Interpreters/Context.h>


namespace ProfileEvents
{
    extern const Event TableFunctionExecute;
}

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;;
}

namespace DB
{

const char * ITableFunction::getNonClusteredStorageEngineName() const
{
    throw Exception(ErrorCodes::LOGICAL_ERROR, "Not implemented");
}

std::optional<AccessTypeObjects::Source> ITableFunction::getSourceAccessObject() const
{
    if (isClusterFunction())
        return StorageFactory::instance().getSourceAccessObject(getNonClusteredStorageEngineName());
    return StorageFactory::instance().getSourceAccessObject(getStorageEngineName());
}

void ITableFunction::checkSourceAccess(ContextPtr context, bool is_insert_query) const
{
    if (const auto access_object = getSourceAccessObject())
    {
        AccessType type_to_check = AccessType::READ;
        if (is_insert_query)
            type_to_check = AccessType::WRITE;

        context->getAccess()->checkAccessWithFilter(type_to_check, toStringSource(*access_object), getFunctionURINormalized());
    }
}

bool ITableFunction::isSourceAccessGranted(ContextPtr context, bool is_insert_query) const
{
    const auto access_object = getSourceAccessObject();
    return !access_object
        || context->getAccess()->isGrantedWithFilter(
            is_insert_query ? AccessType::WRITE : AccessType::READ, toStringSource(*access_object), getFunctionURINormalized());
}

void ITableFunction::checkEngineAccess(ContextPtr context) const
{
    if (!requiresTableEngineGrant())
        return;

    const char * engine = isClusterFunction() ? getNonClusteredStorageEngineName() : getStorageEngineName();
    if (engine && *engine)
        context->checkAccess(AccessType::TABLE_ENGINE, engine);
}

void ITableFunction::checkCreateTemporaryTableAccess(ContextPtr context, bool is_insert_query) const
{
    auto table_function_properties = TableFunctionFactory::instance().tryGetProperties(getName());
    if (is_insert_query || !(table_function_properties && table_function_properties->allow_readonly))
        context->checkAccess(AccessType::CREATE_TEMPORARY_TABLE);
}

ColumnsDescription ITableFunction::getActualTableStructureWithAccess(ContextPtr context, bool is_insert_query) const
{
    /// Resolving table structure is always a read operation.
    checkSourceAccess(context, /*is_insert_query*/ false);
    checkEngineAccess(context);
    /// Resolving the structure may access the source (e.g. schema inference fetches a URL), so it must be
    /// gated in the same way as `execute`: otherwise `DESCRIBE TABLE url(...)` would let a user who cannot
    /// run the table function (e.g. under `readonly = 1`) make the server request an endpoint.
    checkCreateTemporaryTableAccess(context, /*is_insert_query*/ false);
    return getActualTableStructure(context, is_insert_query);
}

StoragePtr ITableFunction::execute(const ASTPtr & ast_function, ContextPtr context, const std::string & table_name,
                                   ColumnsDescription cached_columns, bool use_global_context, bool is_insert_query) const
{
    ProfileEvents::increment(ProfileEvents::TableFunctionExecute);

    checkSourceAccess(context, is_insert_query);

    /// Deliberately not under `check_source_access`: no caller takes over the engine check.
    checkEngineAccess(context);

    checkCreateTemporaryTableAccess(context, is_insert_query);

    auto context_to_use = use_global_context ? context->getGlobalContext() : context;

    if (cached_columns.empty())
        return executeImpl(ast_function, context, table_name, std::move(cached_columns), is_insert_query);

    if (hasStaticStructure() && cached_columns == getActualTableStructure(context, is_insert_query))
        return executeImpl(ast_function, context_to_use, table_name, std::move(cached_columns), is_insert_query);

    auto this_table_function = shared_from_this();
    auto get_storage = [=]() -> StoragePtr
    {
        return this_table_function->executeImpl(ast_function, context_to_use, table_name, cached_columns, is_insert_query);
    };

    /// It will request actual table structure and create underlying storage lazily
    return std::make_shared<StorageTableFunctionProxy>(StorageID(getDatabaseName(), table_name), std::move(get_storage),
                                                       std::move(cached_columns), needStructureConversion());
}

String ITableFunction::getFunctionURINormalized() const
{
    try
    {
        Poco::URI uri(getFunctionURI());
        uri.normalize();
        return uri.toString();
    }
    catch (const Poco::Exception &)
    {
        return "";
    }
}

void ITableFunction::appendNamedArgumentIndexes(
    const QueryTreeNodePtr & query_node_table_function, std::vector<size_t> & result, const Strings & wrapper_names)
{
    const auto & arguments = query_node_table_function->as<TableFunctionNode &>().getArguments().getNodes();
    auto is_wrapper = [&](const FunctionNode * function_node)
    { return function_node && std::ranges::find(wrapper_names, function_node->getFunctionName()) != wrapper_names.end(); };

    for (size_t i = 0; i < arguments.size(); ++i)
        if (is_wrapper(arguments[i]->as<FunctionNode>()))
            result.push_back(i);

    for (size_t i = arguments.size(); i-- > 0;)
    {
        const auto * function_node = arguments[i]->as<FunctionNode>();
        if (!function_node)
            break;
        if (is_wrapper(function_node))
            continue;
        const auto & function_arguments = function_node->getArguments().getNodes();
        if (function_node->getFunctionName() != "equals" || function_arguments.size() != 2 || !function_arguments[0]->as<IdentifierNode>())
            break;
        result.push_back(i);
    }
}

}
