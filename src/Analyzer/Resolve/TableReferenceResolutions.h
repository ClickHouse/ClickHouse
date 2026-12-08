#pragma once

#include <Interpreters/StorageID.h>
#include <Parsers/IAST_fwd.h>

#include <unordered_map>
#include <vector>


namespace DB
{

/// What a name written where a table is allowed was resolved to.
struct TableReferenceResolution
{
    enum class Kind : uint8_t
    {
        CatalogTable,
        TemporaryTable,
        CTE,
        /// A subquery or a table function of the same query, referenced by its alias.
        TableExpression,
        /// A column, an alias or a function: possible for the right operand of `IN`.
        Expression,
    };

    Kind kind = Kind::Expression;
    /// Set for `CatalogTable` and `TemporaryTable`.
    StorageID storage_id = StorageID::createEmpty();

    bool isCatalogTable() const { return kind == Kind::CatalogTable; }

    /// Whether the name gets the same text: the same table of the catalog, or no table of the catalog at all.
    bool isSameForStoredDefinition(const TableReferenceResolution & rhs) const
    {
        if (!isCatalogTable() || !rhs.isCatalogTable())
            return isCatalogTable() == rhs.isCatalogTable();
        return storage_id.database_name == rhs.storage_id.database_name && storage_id.table_name == rhs.storage_id.table_name;
    }
};

/// Filled by `QueryAnalyzer` on request. Keys are original AST nodes: `ASTTableExpression` (a table of the join tree),
/// `ASTIdentifier` (the right operand of `IN`), `ASTFunction` (a parameterized view). One per reference of a CTE body.
struct TableReferenceResolutions
{
    std::unordered_map<const IAST *, std::vector<TableReferenceResolution>> by_ast;

    void add(const ASTPtr & ast, TableReferenceResolution resolution)
    {
        auto & resolutions = by_ast[ast.get()];
        for (const auto & existing : resolutions)
            if (existing.isSameForStoredDefinition(resolution))
                return;
        resolutions.push_back(std::move(resolution));
    }
};

}
