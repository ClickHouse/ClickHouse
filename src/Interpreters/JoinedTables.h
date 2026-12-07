#pragma once

#include <Interpreters/DatabaseAndTableWithAlias.h>
#include <Interpreters/Context_fwd.h>
#include <Interpreters/StorageID.h>
#include <Storages/IStorage_fwd.h>

namespace DB
{

class ASTSelectQuery;
class TableJoin;
struct SelectQueryOptions;
struct StorageInMemoryMetadata;
using StorageMetadataPtr = std::shared_ptr<const StorageInMemoryMetadata>;

/// The table expressions of the `FROM` clause of a `SELECT` query and the storage of the first (left) one.
class JoinedTables
{
public:
    JoinedTables(ContextPtr context_, const ASTSelectQuery & select_query_);

    StoragePtr getLeftTableStorage();

    [[nodiscard]] bool isLeftTableSubquery() const;
    [[nodiscard]] bool isLeftTableFunction() const;
    [[nodiscard]] size_t tablesCount() const { return table_expressions.size(); }

private:
    ContextPtr context;
    std::vector<const ASTTableExpression *> table_expressions;

    ASTPtr left_table_expression;
    std::optional<DatabaseAndTableWithAlias> left_db_and_table;
    const ASTSelectQuery & select_query;
};

}
