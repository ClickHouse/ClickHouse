#pragma once

#include <Interpreters/InDepthNodeVisitor.h>

namespace DB
{

class ASTAssignment;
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
}
