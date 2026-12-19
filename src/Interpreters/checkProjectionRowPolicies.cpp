#include <Interpreters/checkProjectionRowPolicies.h>

#include <Access/ContextAccess.h>
#include <Analyzer/ConstantNode.h>
#include <Analyzer/TableFunctionNode.h>
#include <Analyzer/TableNode.h>
#include <Common/checkStackSize.h>
#include <Common/quoteString.h>
#include <Common/typeid_cast.h>
#include <Interpreters/Context.h>
#include <Storages/IStorage.h>
#include <Storages/StorageDummy.h>
#include <Storages/getEffectiveRowPolicyFilter.h>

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

}
