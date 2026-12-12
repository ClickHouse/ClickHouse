#include <Interpreters/checkProjectionRowPolicies.h>

#include <Access/ContextAccess.h>
#include <Analyzer/ConstantNode.h>
#include <Analyzer/TableFunctionNode.h>
#include <Analyzer/TableNode.h>
#include <Common/checkStackSize.h>
#include <Common/quoteString.h>
#include <Common/typeid_cast.h>
#include <Functions/UserDefined/UserDefinedSQLFunctionFactory.h>
#include <Functions/UserDefined/UserDefinedSQLFunctionVisitor.h>
#include <Interpreters/Context.h>
#include <Interpreters/DDLTask.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/misc.h>
#include <Parsers/ASTAlterQuery.h>
#include <Parsers/ASTColumnDeclaration.h>
#include <Parsers/ASTCreateQuery.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTProjectionDeclaration.h>
#include <Parsers/ASTSelectQuery.h>
#include <Parsers/ASTSelectWithUnionQuery.h>
#include <Parsers/ASTSubquery.h>
#include <Parsers/ASTTablesInSelectQuery.h>
#include <Storages/IStorage.h>
#include <Storages/StorageDummy.h>
#include <Storages/StorageInMemoryMetadata.h>
#include <Storages/StorageProxy.h>
#include <Storages/getEffectiveRowPolicyFilter.h>

#include <algorithm>
#include <optional>

namespace DB
{

namespace ErrorCodes
{
    extern const int ACCESS_DENIED;
}

namespace
{

[[noreturn]] void throwReadsOtherTables(const String & projection_name, const String & what)
{
    throw Exception(ErrorCodes::ACCESS_DENIED,
        "Projection {} cannot read {} while a row policy filters rows for the current user: its rows can come from "
        "other tables, and a projection is computed from all rows of the tables it reads",
        backQuoteIfNeed(projection_name), what);
}

[[noreturn]] void throwNeedsInitiatorUser(const String & what)
{
    throw Exception(ErrorCodes::ACCESS_DENIED,
        "{} is refused because a row policy filters rows for the current user, and the other hosts would analyze it "
        "without the user, against their own metadata. Let every host check it as the initiating user: enable the "
        "server setting distributed_ddl_use_initial_user_and_roles on every host, and set "
        "distributed_ddl_entry_format_version to at least {}",
        what, DDLLogEntry::INITIATOR_USER_VERSION);
}

bool astCanReadTable(const IAST & ast)
{
    if (ast.as<ASTSubquery>() || ast.as<ASTSelectQuery>() || ast.as<ASTSelectWithUnionQuery>() || ast.as<ASTTableIdentifier>()
        || ast.as<ASTTableExpression>())
        return true;

    if (const auto * function = ast.as<ASTFunction>())
    {
        if (functionIsJoinGet(function->name))
            return true;

        /// `x IN t` reads the table `t`, or the table a `WITH` alias of that name stands for
        if (functionIsInOrGlobalInOperator(function->name) && function->arguments && !function->arguments->children.empty()
            && function->arguments->children.back()->as<ASTIdentifier>())
            return true;
    }

    return std::ranges::any_of(ast.children, [](const auto & child) { return child && astCanReadTable(*child); });
}

/// Decided on the AST, with SQL UDFs expanded: the hosts resolve the names against their own catalog.
bool projectionDefinitionCanReadTable(const ASTPtr & ast, const ContextPtr & context)
{
    ASTPtr expanded = ast->clone();
    if (!UserDefinedSQLFunctionFactory::instance().empty())
        UserDefinedSQLFunctionVisitor::visit(expanded, context);
    return astCanReadTable(*expanded);
}

bool isAliasDeclaration(const IAST * column_ast)
{
    const auto * column = column_ast ? column_ast->as<ASTColumnDeclaration>() : nullptr;
    return column && column->default_specifier == ColumnDefaultSpecifier::Alias && column->getDefaultExpression();
}

}

void checkTablesReadByProjectionQuery(const QueryTreeNodePtr & node, const ContextPtr & context, const String & projection_name)
{
    checkStackSize();

    if (const auto * table_node = node->as<TableNode>())
    {
        const auto & storage = table_node->getStorage();
        if (!typeid_cast<const StorageDummy *>(storage.get()) && !storage->isSyntheticDataSource())
        {
            const auto & storage_id = table_node->getStorageID();
            if (storage_id.hasDatabase())
                context->checkAccess(AccessType::SELECT, storage_id);

            if (mayExposeRowsHiddenByRowPolicy(storage, context))
            {
                if (getEffectiveRowPolicyFilter(*storage, context))
                    throw Exception(ErrorCodes::ACCESS_DENIED,
                        "Projection {} cannot read table {}: a row policy filters its rows for the current user, and a "
                        "projection is computed from all rows of the tables it reads",
                        backQuoteIfNeed(projection_name), storage_id.getFullTableName());

                throwReadsOtherTables(projection_name, fmt::format("{} table {}", storage->getName(), storage_id.getFullTableName()));
            }
        }
    }
    else if (const auto * table_function_node = node->as<TableFunctionNode>())
    {
        /// Judged by the function, not by the storage it gave: that can depend on the access of the user (`viewIfPermitted`).
        if (context->getAccess()->hasRowPoliciesFilteringAnyTable())
            throwReadsOtherTables(projection_name, fmt::format("table function {}", table_function_node->getTableFunctionName()));
    }
    else if (const auto * constant_node = node->as<ConstantNode>(); constant_node && constant_node->hasSourceExpression())
    {
        checkTablesReadByProjectionQuery(constant_node->getSourceExpression(), context, projection_name);
    }

    for (const auto & child : node->getChildren())
        if (child)
            checkTablesReadByProjectionQuery(child, context, projection_name);
}

void rejectProjectionChangesWithoutInitiatorUser(const ASTAlterQuery & alter, const String & default_database, const ContextPtr & context)
{
    if (!alter.command_list || !context->getAccess()->hasRowPoliciesFilteringAnyTable())
        return;

    /// An `ALIAS` that names another `ALIAS` can chain into a table read, so a table with projections counts too.
    std::optional<bool> target_has_projections;
    auto target_has_projections_or_is_missing = [&]
    {
        if (!target_has_projections)
        {
            auto table = DatabaseCatalog::instance().tryGetTable(StorageID(default_database, alter.getTable()), context);
            if (table)
            {
                auto metadata = resolveStorageProxyLoading(table)->getInMemoryMetadataPtr(context, /*bypass_metadata_cache=*/ true);
                target_has_projections = !metadata->projections.empty();
            }
            else
                target_has_projections = true;
        }
        return *target_has_projections;
    };

    for (const auto & child : alter.command_list->children)
    {
        const auto & command = child->as<const ASTAlterCommand &>();
        if (command.type == ASTAlterCommand::ADD_PROJECTION && command.projection_decl)
        {
            throwNeedsInitiatorUser(
                fmt::format("Adding projection {}", backQuoteIfNeed(command.projection_decl->as<const ASTProjectionDeclaration &>().name)));
        }
        else if ((command.type == ASTAlterCommand::ADD_COLUMN || command.type == ASTAlterCommand::MODIFY_COLUMN)
            && isAliasDeclaration(command.col_decl))
        {
            const auto & column = command.col_decl->as<const ASTColumnDeclaration &>();
            if (projectionDefinitionCanReadTable(column.getDefaultExpression(), context) || target_has_projections_or_is_missing())
                throwNeedsInitiatorUser(fmt::format("Changing ALIAS column {}", backQuoteIfNeed(column.name)));
        }
    }
}

void rejectTableReadingProjectionsWithoutInitiatorUser(const ASTCreateQuery & create, const ContextPtr & context)
{
    if (!create.columns_list || !create.columns_list->projections || create.columns_list->projections->children.empty()
        || !context->getAccess()->hasRowPoliciesFilteringAnyTable())
        return;

    for (const auto & projection : create.columns_list->projections->children)
        if (const auto * declaration = projection->as<ASTProjectionDeclaration>();
            declaration && projectionDefinitionCanReadTable(projection, context))
            throwNeedsInitiatorUser(fmt::format("Projection {}, which can read a table,", backQuoteIfNeed(declaration->name)));

    if (create.columns_list->columns)
        for (const auto & column_ast : create.columns_list->columns->children)
            if (isAliasDeclaration(column_ast.get()))
            {
                const auto & column = column_ast->as<const ASTColumnDeclaration &>();
                if (projectionDefinitionCanReadTable(column.getDefaultExpression(), context))
                    throwNeedsInitiatorUser(fmt::format("ALIAS column {}, which can read a table,", backQuoteIfNeed(column.name)));
            }
}

}
