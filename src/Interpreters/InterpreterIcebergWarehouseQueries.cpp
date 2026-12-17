#include <Interpreters/InterpreterIcebergWarehouseQueries.h>

#include <Access/Common/AccessFlags.h>
#include <Columns/ColumnString.h>
#include <Common/quoteString.h>
#include <Core/ServerSettings.h>
#include <DataTypes/DataTypeString.h>
#include <Interpreters/Context.h>
#include <Interpreters/InterpreterFactory.h>
#include <Interpreters/formatWithPossiblyHidingSecrets.h>
#include <Parsers/ASTAlterIcebergWarehouseQuery.h>
#include <Parsers/ASTCreateIcebergWarehouseQuery.h>
#include <Parsers/ASTDropIcebergWarehouseQuery.h>
#include <Parsers/ASTShowCreateIcebergWarehouseQuery.h>
#include <Processors/Sources/SourceFromSingleChunk.h>
#include <QueryPipeline/BlockIO.h>
#include <Server/IcebergRESTCatalog/IcebergRESTCatalogWarehouseDefinition.h>
#include <Server/IcebergRESTCatalog/IcebergRESTCatalogWarehouseRegistry.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int CONCURRENT_ACCESS_NOT_SUPPORTED;
    extern const int SUPPORT_IS_DISABLED;
}

namespace ServerSetting
{
    extern const ServerSettingsBool enable_iceberg_rest_catalog;
}

namespace
{

/// Registry for one statement. Catalog server reads Keeper on each request, so it sees the change.
IcebergRESTCatalogWarehouseRegistry createRegistry(const ContextPtr & context)
{
    if (!context->getServerSettings()[ServerSetting::enable_iceberg_rest_catalog])
        throw Exception(
            ErrorCodes::SUPPORT_IS_DISABLED,
            "The Iceberg REST catalog is experimental. Enable the server setting `enable_iceberg_rest_catalog` to use it");

    return IcebergRESTCatalogWarehouseRegistry(context->getGlobalContext());
}

constexpr auto BASE_LOCATION = "base_location";
constexpr auto ROLE_ARN = "role_arn";
constexpr auto EXTERNAL_ID = "external_id";
constexpr auto ROLE_SESSION_NAME = "role_session_name";
constexpr auto CREDENTIAL_TYPE = "credential_type";

String getStringValue(const SettingChange & change)
{
    if (change.value.getType() != Field::Types::String)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Setting `{}` of an Iceberg warehouse must be a string", change.name);
    return change.value.safeGet<String>();
}

/// Each setting is one field of the definition.
IcebergRESTCatalogWarehouseDefinition definitionFromSettings(const SettingsChanges & changes)
{
    IcebergRESTCatalogWarehouseDefinition definition;
    for (const auto & change : changes)
    {
        if (change.name == BASE_LOCATION)
            definition.base_location = getStringValue(change);
        else if (change.name == ROLE_ARN)
            definition.credential.role_arn = getStringValue(change);
        else if (change.name == EXTERNAL_ID)
            definition.credential.external_id = getStringValue(change);
        else if (change.name == ROLE_SESSION_NAME)
            definition.credential.role_session_name = getStringValue(change);
        else if (change.name == CREDENTIAL_TYPE)
            definition.credential.type = IcebergRESTCatalogWarehouseCredential::parseType(getStringValue(change));
        else
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unknown setting `{}` of an Iceberg warehouse", change.name);
    }

    definition.validate();
    return definition;
}

SettingsChanges settingsFromDefinition(const IcebergRESTCatalogWarehouseDefinition & definition)
{
    SettingsChanges changes;
    changes.emplace_back(BASE_LOCATION, definition.base_location);
    /// Type `aws_role` is the default, so it is not shown.
    if (definition.credential.usesServerIdentity())
    {
        changes.emplace_back(CREDENTIAL_TYPE, String(definition.credential.getTypeName()));
        return changes;
    }
    changes.emplace_back(ROLE_ARN, definition.credential.role_arn);
    if (!definition.credential.external_id.empty())
        changes.emplace_back(EXTERNAL_ID, definition.credential.external_id);
    if (!definition.credential.role_session_name.empty())
        changes.emplace_back(ROLE_SESSION_NAME, definition.credential.role_session_name);
    return changes;
}

}

BlockIO InterpreterCreateIcebergWarehouseQuery::execute()
{
    const auto & query = query_ptr->as<const ASTCreateIcebergWarehouseQuery &>();

    getContext()->checkAccess(AccessType::CREATE_ICEBERG_WAREHOUSE);

    IcebergRESTCatalogWarehouseDefinition::validateName(query.warehouse_name);
    auto definition = definitionFromSettings(query.changes);

    using Result = IcebergRESTCatalogWarehouseRegistry::CreateResult;
    auto registry = createRegistry(getContext());
    switch (registry.create(query.warehouse_name, std::move(definition)))
    {
        case Result::Created:
            return {};
        case Result::AlreadyExists:
            if (query.if_not_exists)
                return {};
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Iceberg warehouse {} already exists", backQuote(query.warehouse_name));
        case Result::Conflict:
            throw Exception(
                ErrorCodes::CONCURRENT_ACCESS_NOT_SUPPORTED, "Another Iceberg warehouse was created concurrently. Retry the query");
    }
    UNREACHABLE();
}

BlockIO InterpreterAlterIcebergWarehouseQuery::execute()
{
    const auto & query = query_ptr->as<const ASTAlterIcebergWarehouseQuery &>();

    getContext()->checkAccess(AccessType::ALTER_ICEBERG_WAREHOUSE);

    /// Settings absent from `SET` keep their stored values.
    IcebergRESTCatalogWarehouseRegistry::CredentialChanges changes;
    for (const auto & change : query.changes)
    {
        if (change.name == ROLE_ARN)
            changes.role_arn = getStringValue(change);
        else if (change.name == EXTERNAL_ID)
            changes.external_id = getStringValue(change);
        else if (change.name == ROLE_SESSION_NAME)
            changes.role_session_name = getStringValue(change);
        else if (change.name == CREDENTIAL_TYPE)
            changes.type = IcebergRESTCatalogWarehouseCredential::parseType(getStringValue(change));
        else
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS, "Setting `{}` of an Iceberg warehouse cannot be changed. Only the credential can", change.name);
    }

    using Result = IcebergRESTCatalogWarehouseRegistry::ReplaceCredentialResult;
    switch (createRegistry(getContext()).updateCredential(query.warehouse_name, changes))
    {
        case Result::Replaced:
            return {};
        case Result::NotFound:
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Iceberg warehouse {} does not exist", backQuote(query.warehouse_name));
        case Result::Conflict:
            throw Exception(
                ErrorCodes::CONCURRENT_ACCESS_NOT_SUPPORTED,
                "Iceberg warehouse {} was changed concurrently. Retry the query",
                backQuote(query.warehouse_name));
    }
    UNREACHABLE();
}

BlockIO InterpreterDropIcebergWarehouseQuery::execute()
{
    const auto & query = query_ptr->as<const ASTDropIcebergWarehouseQuery &>();

    getContext()->checkAccess(AccessType::DROP_ICEBERG_WAREHOUSE);

    using Result = IcebergRESTCatalogWarehouseRegistry::DropResult;
    switch (createRegistry(getContext()).drop(query.warehouse_name))
    {
        case Result::Dropped:
            return {};
        case Result::NotFound:
            if (query.if_exists)
                return {};
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Iceberg warehouse {} does not exist", backQuote(query.warehouse_name));
        case Result::NotEmpty:
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS, "Iceberg warehouse {} is not empty. Drop its namespaces first", backQuote(query.warehouse_name));
    }
    UNREACHABLE();
}

BlockIO InterpreterShowCreateIcebergWarehouseQuery::execute()
{
    const auto & query = query_ptr->as<const ASTShowCreateIcebergWarehouseQuery &>();

    getContext()->checkAccess(AccessType::SHOW_ICEBERG_WAREHOUSES);

    const auto definition = createRegistry(getContext()).tryGetDefinition(query.warehouse_name);
    if (!definition)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Iceberg warehouse {} does not exist", backQuote(query.warehouse_name));

    auto create_query = make_intrusive<ASTCreateIcebergWarehouseQuery>();
    create_query->warehouse_name = query.warehouse_name;
    create_query->changes = settingsFromDefinition(*definition);

    /// Secrets are shown under same rules as in `SHOW CREATE TABLE`.
    MutableColumnPtr column = ColumnString::create();
    column->insert(format({.ctx = getContext(), .query = *create_query, .one_line = false}));

    BlockIO res;
    res.pipeline = QueryPipeline(std::make_shared<SourceFromSingleChunk>(
        std::make_shared<const Block>(Block{{std::move(column), make_intrusive<DataTypeString>(), "statement"}})));
    return res;
}

void registerInterpreterIcebergWarehouseQueries(InterpreterFactory & factory);
void registerInterpreterIcebergWarehouseQueries(InterpreterFactory & factory)
{
    factory.registerInterpreter("InterpreterCreateIcebergWarehouseQuery", [](const InterpreterFactory::Arguments & args)
    {
        return std::make_unique<InterpreterCreateIcebergWarehouseQuery>(args.query, args.context);
    });
    factory.registerInterpreter("InterpreterAlterIcebergWarehouseQuery", [](const InterpreterFactory::Arguments & args)
    {
        return std::make_unique<InterpreterAlterIcebergWarehouseQuery>(args.query, args.context);
    });
    factory.registerInterpreter("InterpreterDropIcebergWarehouseQuery", [](const InterpreterFactory::Arguments & args)
    {
        return std::make_unique<InterpreterDropIcebergWarehouseQuery>(args.query, args.context);
    });
    factory.registerInterpreter("InterpreterShowCreateIcebergWarehouseQuery", [](const InterpreterFactory::Arguments & args)
    {
        return std::make_unique<InterpreterShowCreateIcebergWarehouseQuery>(args.query, args.context);
    });
}

}
