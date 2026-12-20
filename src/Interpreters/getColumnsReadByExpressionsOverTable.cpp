#include <Interpreters/getColumnsReadByExpressionsOverTable.h>

#include <Access/AccessRights.h>
#include <Access/ContextAccess.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseAndTableWithAlias.h>
#include <Interpreters/MarkTableIdentifiersVisitor.h>
#include <Interpreters/QueryAliasesVisitor.h>
#include <Interpreters/RequiredSourceColumnsVisitor.h>
#include <Interpreters/TranslateQualifiedNamesVisitor.h>
#include <Interpreters/misc.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTSubquery.h>

namespace DB
{

namespace
{

/// The identifiers of the expressions, in the two forms that the check needs.
struct CollectedNames
{
    /// Every identifier after the passes of `TreeRewriter`, except the parameters of lambdas and the names of tables.
    RequiredSourceColumnsVisitor::Data identifiers;

    /// The dotted identifiers as written, before the prefix of the table is stripped: `tt.s` is the subcolumn `s` of a
    /// column `tt` as well as the column `s` of the table `tt`, and the stripping leaves only the second reading.
    NameSet dotted_names_as_written;

    /// The operands of `IN` that name a table, as a mutation reads them: `x` as `db.x`. The analyzer takes such a name
    /// for a table first, but when the database exists and the table does not, for the column `x` of a table named
    /// `db`, or the subcolumn `x` of a column named `db`. So a table named like its database reads the column.
    NameSet in_operands;
};

/// Collects the dotted identifiers of `ast`, without the names of tables and without the subqueries, which
/// `RequiredSourceColumnsVisitor` does not count either.
void collectDottedNames(const ASTPtr & ast, NameSet & names)
{
    if (ast->as<ASTSubquery>())
        return;
    if (const auto * identifier = ast->as<ASTIdentifier>(); identifier && !identifier->as<ASTTableIdentifier>() && identifier->compound())
        names.insert(identifier->name());
    for (const auto & child : ast->children)
        collectDottedNames(child, names);
}

/// Collects the operands of `IN` that are marked as tables, qualified with the database as a mutation qualifies them.
/// Without the database, the name of the table stands in: the hosts of `ON CLUSTER` qualify with their own then.
void collectInOperands(const ASTPtr & ast, const StorageID & table_id, NameSet & operands)
{
    if (ast->as<ASTSubquery>())
        return;
    if (const auto * function = ast->as<ASTFunction>();
        function && functionIsInOrGlobalInOperator(function->name) && function->arguments && function->arguments->children.size() == 2)
    {
        if (const auto * operand = function->arguments->children[1]->as<ASTTableIdentifier>())
        {
            const auto & parts = operand->name_parts;
            if (parts.size() == 1)
                operands.insert((table_id.hasDatabase() ? table_id.database_name : table_id.table_name) + "." + parts[0]);
            else if (parts.size() == 2)
                operands.insert(parts[0] + "." + parts[1]);
        }
    }
    for (const auto & child : ast->children)
        collectInOperands(child, table_id, operands);
}

/// Returns the identifiers of `expressions` that may be columns of the table `table_id`: the ones that remain after the
/// aliases, the tables and the prefix of the table are dealt with, the dotted ones as written, and the operands of `IN`.
CollectedNames collectNames(const ASTs & expressions, const StorageID & table_id)
{
    /// The table as `TreeRewriter` describes the tables of a `SELECT`, without its columns.
    DatabaseAndTableWithAlias table;
    table.database = table_id.database_name;
    table.table = table_id.table_name;
    const TablesWithColumns tables{TableWithColumnNamesAndTypes(table, NamesAndTypesList{})};

    CollectedNames collected;
    for (const auto & expression : expressions)
    {
        if (!expression)
            continue;

        /// A copy, because the passes below rewrite the tree. They are the passes `TreeRewriter` runs on a `SELECT`
        /// before it collects the source columns.
        ASTPtr copy = expression->clone();

        /// The right side of `IN` and the names in `dictGet` / `joinGet` are tables, unless they are aliases of the expression.
        Aliases aliases;
        QueryAliasesNoSubqueriesVisitor(aliases).visit(copy);
        MarkTableIdentifiersVisitor::Data mark_tables_data{aliases};
        MarkTableIdentifiersVisitor(mark_tables_data).visit(copy);

        collectDottedNames(copy, collected.dotted_names_as_written);
        collectInOperands(copy, table_id, collected.in_operands);

        /// `t.col` and `db.t.col` become `col`. The table has no columns here, so nothing else happens: no check that
        /// the column exists, no expansion of `*`.
        TranslateQualifiedNamesVisitor::Data translate_data(/* source_columns_= */ {}, tables, /* has_columns_= */ false);
        TranslateQualifiedNamesVisitor(translate_data).visit(copy);

        RequiredSourceColumnsVisitor(collected.identifiers).visit(copy);
    }
    return collected;
}

/// With the metadata of the table: the columns `requiredColumns` reports, and besides them the names that it leaves
/// out but the statement may read anyway.
Names filterColumnNamesWithMetadata(const CollectedNames & collected, const StorageID & table_id, const StorageInMemoryMetadata & metadata)
{
    const auto is_column = [&](const String & name)
    {
        return metadata.getColumns().hasColumnOrSubcolumn(GetColumnsOptions::All, name) || metadata.isVirtualColumn(name);
    };

    /// `requiredColumns` leaves out a name that an alias of the expression defines, like `secret` in
    /// `(f(x) AS secret) != '' AND secret = 'y'`. But with `prefer_column_name_to_alias` the analyzer reads the column
    /// of that name, so such a name is required too when it is a column.
    const NameSet required = collected.identifiers.requiredColumns();
    Names names;
    for (const auto & [name, _] : collected.identifiers.required_names)
        if (required.contains(name) || is_column(name))
            names.push_back(name);

    /// A dotted name as written that is a column or a subcolumn is read as such, whatever the stripping made of it.
    /// A subcolumn is checked as its column at the end.
    for (const auto & name : collected.dotted_names_as_written)
        if (is_column(name))
            names.push_back(name);

    /// An operand of `IN` is read as a column when the mutated table is named like its database, `db.x` as `x`, or when
    /// a column is, `db.x` as the subcolumn `x` of the column `db`.
    for (const auto & operand : collected.in_operands)
    {
        const size_t dot = operand.find('.');
        if (operand.substr(0, dot) == table_id.table_name && is_column(operand.substr(dot + 1)))
            names.push_back(operand.substr(dot + 1));
        if (is_column(operand))
            names.push_back(operand);
    }

    return names;
}

/// Without the metadata of the table, which the initiator of `ON CLUSTER` does not have or must not rely on, the names
/// to check are:
///  - every identifier, also one that an alias defines: a host may have a column of that name;
///  - of a dotted name, its first part: a subcolumn cannot be mapped to its column, and the first part is that column;
///  - of a dotted name, each longer prefix that a grant or a revoke names itself, like `secret.x` of a `Nested` column
///    or a revoked `tup.s`, as `getColumnNamesForSelectAccessCheck` lets such an entry take precedence;
///  - of a dotted name as written, before the prefix of the table was stripped, the same prefixes, but the first part
///    only when an entry names it: `tt.s` is read as the column `tt` when `tt` is granted or revoked, while `t.col`
///    keeps working with a grant on `col`;
///  - of an operand of `IN`, `db.x`, the same as of a name as written, and `x` when the table is named like the
///    database, since the operand is read as the column `x` then.
Names filterColumnNamesWithoutMetadata(const CollectedNames & collected, const StorageID & table_id, const ContextPtr & context)
{
    const auto access_rights = context->getAccess()->getAccessRightsWithImplicit();
    const String database = table_id.hasDatabase() ? table_id.database_name : context->getCurrentDatabase();
    const auto has_explicit_grant = [&](const String & column_name)
    {
        return access_rights->isGranted(AccessType::SELECT, database, table_id.table_name, column_name)
            != access_rights->isGrantedInherited(AccessType::SELECT, database, table_id.table_name, column_name);
    };

    Names names;
    const auto add_prefixes = [&](const String & name, bool first_part_always)
    {
        size_t pos = name.find('.');
        const String first_part = name.substr(0, pos);
        if (first_part_always || has_explicit_grant(first_part))
            names.push_back(first_part);
        while (pos != String::npos)
        {
            pos = name.find('.', pos + 1);
            const String prefix = name.substr(0, pos);
            if (has_explicit_grant(prefix))
                names.push_back(prefix);
        }
    };
    for (const auto & [name, _] : collected.identifiers.required_names)
        add_prefixes(name, /* first_part_always= */ true);
    for (const auto & name : collected.dotted_names_as_written)
        add_prefixes(name, /* first_part_always= */ false);
    for (const auto & operand : collected.in_operands)
    {
        add_prefixes(operand, /* first_part_always= */ false);
        const size_t dot = operand.find('.');
        if (operand.substr(0, dot) == table_id.table_name)
            add_prefixes(operand.substr(dot + 1), /* first_part_always= */ true);
    }
    return names;
}

/// Whether `name` is one of `columns`, or a subcolumn of one of them.
bool isColumnOrSubcolumnOf(const String & name, const NameSet & columns)
{
    return std::ranges::any_of(columns, [&](const String & column)
    {
        return name == column || (name.starts_with(column) && name.size() > column.size() && name[column.size()] == '.');
    });
}

}

Names getColumnsReadByExpressionsOverTable(
    const ASTs & expressions,
    const StorageID & table_id,
    const StorageMetadataHandle & metadata,
    const ContextPtr & context,
    const NameSet & columns_to_skip)
{
    const CollectedNames collected = collectNames(expressions, table_id);
    Names names = metadata
        ? filterColumnNamesWithMetadata(collected, table_id, *metadata)
        : filterColumnNamesWithoutMetadata(collected, table_id, context);

    std::erase_if(names, [&](const String & name) { return isColumnOrSubcolumnOf(name, columns_to_skip); });

    /// A name may come from several rules. Sorted, so that an error message is the same every time.
    std::ranges::sort(names);
    names.erase(std::unique(names.begin(), names.end()), names.end());

    /// A subcolumn is checked as its column, like `SELECT` does.
    if (metadata)
        names = metadata->getColumns().getColumnNamesForSelectAccessCheck(names, context, table_id);
    return names;
}

}
