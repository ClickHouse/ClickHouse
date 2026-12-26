#pragma once

#include <Parsers/InDepthNodeVisitor.h>

namespace DB
{

class ASTAssignment;
class ASTFunction;
class ASTIdentifier;
class ColumnsDescription;

/// Data for RenameColumnVisitor which traverse tree and rename all columns with
/// name column_name to rename_to
struct RenameColumnData
{
    String column_name;
    String rename_to;
    /// Also rename the column in a reference to its subcolumn, such as `column_name.x`. This is for the key expressions of
    /// a table: a column that holds a subcolumn of a key cannot be renamed in `MergeTree`, but can in a data lake (`Iceberg`),
    /// which refers to the key fields by id.
    bool rename_subcolumns = false;
    /// With `rename_subcolumns`: the columns of the table. A name `column_name.x` is renamed only if it is not a column of
    /// the table itself or a subcolumn of one.
    const ColumnsDescription * columns = nullptr;

    void visit(ASTIdentifier & identifier, ASTPtr & ast) const;
    /// The column that is assigned is a name in the node, not an identifier: `SET column_name = ...` of `TTL ... GROUP BY`.
    void visit(ASTAssignment & assignment) const;
};

class RenameColumnMatcher
{
public:
    using Data = RenameColumnData;

    static bool needChildVisit(const ASTPtr &, const ASTPtr &) { return true; }
    static void visit(ASTPtr & ast, Data & data);
};

using RenameColumnVisitor = InDepthNodeVisitor<RenameColumnMatcher, true>;

/// Renames the column in an expression of a table with `RenameColumnVisitor`, and checks the result.
///
/// The visitor renames by spelling, and it renames the arguments of lambdas too. The text that it makes is what the
/// replicas of a table and the other versions store, so it stays as it is. But inside a lambda a name can be the argument
/// of the lambda: a rename of the column `c` to `x` makes `x -> x + x` out of `x -> x + c`, where the column has become
/// the argument. This function throws an exception if a name of the expression refers to another argument of a lambda
/// after the rename than before it, or to an argument instead of the column, or the other way around. It also throws if
/// the rename changes a name inside a subquery, a table name in a TTL (`is_ttl`: `t` of `x IN t`, the first argument of
/// `joinGet` and `dictGet`; the other expressions read such a name as the column when the table has one), or an
/// expression with an alias with the old or the new name of the column: `(a AS x) + x` out of `(a AS x) + c`, where the
/// column has become the alias.
///
/// It is for the query that decides whether the rename is allowed. A query that runs again a DDL that its initiator has
/// committed (`isSecondaryDDLReplay`) has to make what the initiator has made, and the visitor is what it uses.
void renameColumnInStoredExpression(ASTPtr & ast, RenameColumnData & data, bool is_ttl = false);

/// The same for the defaults of all columns, which share their aliases. Without `check` it only renames.
void renameColumnInColumnDefaults(ColumnsDescription & columns, RenameColumnData & data, bool check);

/// The argument that is the name of a table in a TTL, also when a column has that name: `t` of `x IN t`, the first argument of `joinGet` and
/// `dictGet`. It can be another expression, such as a subquery. `nullptr` for other functions.
const IAST * getTableArgumentOfFunctionInTTL(const ASTFunction & function);

}
