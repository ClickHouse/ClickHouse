#include <Access/Common/AccessFlags.h>
#include <Core/Settings.h>
#include <Storages/StoragePropertyGraph.h>
#include <Storages/StorageFactory.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTLiteral.h>

namespace DB
{

namespace Setting
{
    extern const SettingsBool enable_property_graph;
}

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int NO_SUCH_COLUMN_IN_TABLE;
    extern const int SUPPORT_IS_DISABLED;
}

namespace
{

const ASTFunction & getFunction(const ASTPtr & ast)
{
    const auto * function = ast->as<ASTFunction>();
    if (!function || !function->arguments || function->parameters || function->isWindowFunction())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Invalid property graph expression {}", ast->formatForErrorMessage());
    return *function;
}

const ASTs & getArguments(const ASTPtr & ast, std::string_view name)
{
    const auto & function = getFunction(ast);
    if (function.name != name)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Expected {} in property graph, got {}", name, function.name);
    return function.arguments->children;
}

String getName(const ASTPtr & ast, bool allow_empty = false)
{
    const auto * literal = ast->as<ASTLiteral>();
    if (!literal || literal->value.getType() != Field::Types::String || (!allow_empty && literal->value.safeGet<String>().empty()))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Invalid property graph name {}", ast->formatForErrorMessage());
    return literal->value.safeGet<String>();
}

Names getNames(const ASTPtr & ast, std::string_view name)
{
    Names result;
    NameSet seen;
    for (const auto & arg : getArguments(ast, name))
    {
        auto column = getName(arg);
        if (!seen.emplace(column).second)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Duplicate column {} in {}", column, name);
        result.push_back(std::move(column));
    }
    return result;
}

StoragePropertyGraph::Endpoint getEndpoint(const ASTPtr & ast, std::string_view role, const StoragePropertyGraph::Elements & elements)
{
    const auto & args = getArguments(ast, role);
    if (args.size() != 3)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Invalid {} in property graph", role);
    auto vertex = getName(args[1]);
    auto it = elements.find(vertex);
    if (it == elements.end() || it->second.isEdge())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unknown vertex table {} in {}", vertex, role);
    auto key = getNames(args[0], "graphKey");
    auto referenced_key = getNames(args[2], "graphKey");
    if (key.size() != it->second.key.size() || (!referenced_key.empty() && referenced_key != it->second.key))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The {} key must reference the declared key of {}", role, vertex);
    return {std::move(vertex), std::move(key)};
}

void checkColumns(const StoragePropertyGraph::Element & element, const ContextPtr & context)
{
    StorageID id(element.database, element.table);
    context->checkAccess(AccessType::SHOW_COLUMNS, id);
    auto table = DatabaseCatalog::instance().getTable(id, context);
    auto metadata = table->getInMemoryMetadataPtr(context, false);
    auto check = [&](const Names & names)
    {
        for (const auto & name : names)
            if (!metadata->getColumns().has(name))
                throw Exception(ErrorCodes::NO_SUCH_COLUMN_IN_TABLE, "No column {} in {}", name, id.getNameForLogs());
    };
    check(element.key);
    check(element.source.key);
    check(element.destination.key);
    if (element.properties)
        check(*element.properties);
}

StoragePtr createPropertyGraph(const StorageFactory::Arguments & args)
{
    if (isFreshDefinition(args.mode))
        StoragePropertyGraph::checkEnabled(args.getLocalContext());

    if (args.engine_args.empty() || !args.columns.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "A property graph requires vertex tables and no column declarations");

    StoragePropertyGraph::Elements elements;
    bool trusted = false;
    for (const auto & arg : args.engine_args)
    {
        const auto & function = getFunction(arg);
        const bool edge = function.name == "edge";
        auto & fields = function.arguments->children;
        if (function.name == "trustedMode" && fields.empty() && !elements.empty() && &arg == &args.engine_args.back())
        {
            trusted = true;
            continue;
        }
        if ((!edge && function.name != "vertex") || fields.size() != (edge ? 8 : 6))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Invalid property graph element table {}", arg->formatForErrorMessage());

        StoragePropertyGraph::Element element;
        element.database = getName(fields[0], true);
        if (element.database.empty())
        {
            /// Persist the source database so moving the graph cannot rebind it on reload.
            element.database = args.table_id.database_name;
            fields[0] = make_intrusive<ASTLiteral>(element.database);
        }
        element.table = getName(fields[1]);
        auto alias = getName(fields[2]);
        element.key = getNames(fields[3], "graphKey");
        if (edge)
        {
            element.source = getEndpoint(fields[4], "source", elements);
            element.destination = getEndpoint(fields[5], "destination", elements);
        }
        else if (element.key.empty())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Vertex table {} needs a key", alias);

        element.label = getName(fields[fields.size() - 2]);
        if (getFunction(fields.back()).name == "properties")
            element.properties = getNames(fields.back(), "properties");
        else if (!getArguments(fields.back(), "allProperties").empty())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unexpected arguments to allProperties");

        /// Never open other tables during metadata loading. They can be attached in any order.
        if (isFreshDefinition(args.mode))
            checkColumns(element, args.getLocalContext());
        if (!elements.emplace(alias, std::move(element)).second)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Duplicate property graph element table {}", alias);
    }
    return std::make_shared<StoragePropertyGraph>(args.table_id, std::move(elements), trusted);
}

}

void StoragePropertyGraph::checkEnabled(const ContextPtr & context)
{
    if (!context->getSettingsRef()[Setting::enable_property_graph])
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "Property graphs are experimental. Set enable_property_graph = 1 to enable them");
}

StoragePropertyGraph::StoragePropertyGraph(const StorageID & id, Elements elements_, bool trusted_)
    : IStorage(id), elements(std::move(elements_)), trusted(trusted_)
{
}

void registerStoragePropertyGraph(StorageFactory & factory);
void registerStoragePropertyGraph(StorageFactory & factory)
{
    factory.registerStorage("PropertyGraph", createPropertyGraph, SecretArgumentsSpec{}, {.supports_schema_inference = true},
        Documentation{.description = "Stores the element table mappings of a `CREATE PROPERTY GRAPH` statement for use in `GRAPH_TABLE`."});
}

}
