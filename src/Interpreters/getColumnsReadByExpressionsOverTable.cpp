#include <Interpreters/getColumnsReadByExpressionsOverTable.h>

#include <Access/AccessRights.h>
#include <Access/ContextAccess.h>
#include <Core/QualifiedTableName.h>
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

#include <fmt/ranges.h>

namespace DB
{

namespace
{

/// The identifiers of the expressions, in the forms that the check needs.
struct CollectedNames
{
    /// Every identifier after the passes of `TreeRewriter`, except the parameters of lambdas and the names of tables.
    RequiredSourceColumnsVisitor::Data identifiers;

    /// The dotted identifiers as written, and the names without the qualifier of the table. The passes below strip the
    /// prefix of the table on the copy, so `tt.s` comes out as the column `s` of the table `tt`, while the analyzer
    /// that runs the mutation sees the original and reads the subcolumn `s` of a column `tt` when there is one.
    NameSet dotted_names_as_written;

    /// The identifiers on the right side of `IN`, as a mutation reads them: `x` as the table `db.x`, an alias of the
    /// expression included, since the mutation does not know the aliases. The analyzer takes such a name for a table
    /// first, but when the database exists and the table does not, for the column `x` of a table named `db`, or the
    /// subcolumn `x` of a column named `db`. So a table named like its database reads the column.
    std::vector<QualifiedTableName> in_operands;
};

/// The name without the qualifier of the table: `tup.s` of `t.tup.s` and of `db.t.tup.s`, empty when there is no qualifier.
String withoutTableQualifier(const Strings & parts, const StorageID & table_id)
{
    size_t qualifier_size = 0;
    if (parts.size() > 2 && table_id.hasDatabase() && parts[0] == table_id.database_name && parts[1] == table_id.table_name)
        qualifier_size = 2;
    else if (parts.size() > 1 && parts[0] == table_id.table_name)
        qualifier_size = 1;
    if (!qualifier_size)
        return {};
    return fmt::format("{}", fmt::join(parts.begin() + qualifier_size, parts.end(), "."));
}

/// Collects from `ast` as written: the dotted identifiers, which may be column references, and the identifiers on the
/// right side of `IN`, which a mutation qualifies with the database and the analyzer may still read as a column. The
/// other table identifiers, the names in `dictGet` / `joinGet`, must be constants, and the identifiers of a subquery
/// belong to its own tables. Without the database, the table's name stands in: the hosts of `ON CLUSTER` qualify with
/// their own. `lambda_parameters` are the parameters of the enclosing lambdas: in `x -> x.s` the name `x.s` is not a
/// column `x`. The right side of `IN` is not exempt from the qualification, whatever the lambda binds or the expression
/// defines as an alias: `'a' IN s` is `db.s` there, which may be a column.
void collectNamesAsWritten(const ASTPtr & ast, const StorageID & table_id, const NameSet & lambda_parameters, CollectedNames & collected)
{
    /// In `WHERE id IN (SELECT k FROM src WHERE v = 'x')` the names `k` and `v` belong to `src`.
    if (ast->as<ASTSubquery>())
        return;

    if (const auto * identifier = ast->as<ASTIdentifier>(); identifier && identifier->compound() && !identifier->as<ASTTableIdentifier>()
        && !lambda_parameters.contains(identifier->name_parts[0]))
    {
        collected.dotted_names_as_written.insert(identifier->name());

        /// `w.tup.s` in `tup -> w.tup.s` reads the column `tup`: the analyzer resolves a name qualified with the table
        /// before it looks at the parameters of the lambda, while the stripped copy sees `tup.s`, a field of the
        /// parameter. So the name without the qualifier counts as written too.
        if (const String rest = withoutTableQualifier(identifier->name_parts, table_id); !rest.empty())
            collected.dotted_names_as_written.insert(rest);
    }

    const auto * function = ast->as<ASTFunction>();
    if (function && function->name == "lambda")
    {
        NameSet inner_parameters = lambda_parameters;
        for (const auto & name : RequiredSourceColumnsMatcher::extractNamesFromLambda(*function))
            inner_parameters.insert(name);
        collectNamesAsWritten(function->arguments->children[1], table_id, inner_parameters, collected);
        return;
    }

    if (function && functionIsInOrGlobalInOperator(function->name) && function->arguments && function->arguments->children.size() == 2)
    {
        /// Marked as a table or not: `AddDefaultDatabaseVisitor` turns the operand into a table the same way.
        const auto & right_side = function->arguments->children[1];
        const ASTIdentifier * operand = right_side->as<ASTTableIdentifier>();
        if (!operand)
            operand = right_side->as<ASTIdentifier>();
        if (operand)
        {
            if (const auto table_identifier = operand->createTable())
            {
                StorageID operand_id = table_identifier->getTableId();
                if (!operand_id.hasDatabase())
                    operand_id.database_name = table_id.hasDatabase() ? table_id.database_name : table_id.table_name;
                collected.in_operands.push_back({operand_id.database_name, operand_id.table_name});
            }
        }
    }

    for (const auto & child : ast->children)
        collectNamesAsWritten(child, table_id, lambda_parameters, collected);
}

/// A field of a lambda parameter, such as `x.s` in `arrayMap(x -> x.s, arr)`, is read through the parameter and is not
/// a column. `RequiredSourceColumnsVisitor` knows the parameters of lambdas but not their fields, so each such field
/// is replaced by its parameter.
void replaceFieldsOfLambdaParameters(ASTPtr & ast, const NameSet & lambda_parameters)
{
    if (ast->as<ASTSubquery>())
        return;

    if (const auto * identifier = ast->as<ASTIdentifier>())
    {
        if (identifier->compound() && !ast->as<ASTTableIdentifier>() && lambda_parameters.contains(identifier->name_parts.front()))
            ast = make_intrusive<ASTIdentifier>(identifier->name_parts.front());
        return;
    }

    const auto * function = ast->as<ASTFunction>();
    if (function && function->name == "lambda")
    {
        NameSet inner_parameters = lambda_parameters;
        for (const auto & name : RequiredSourceColumnsMatcher::extractNamesFromLambda(*function))
            inner_parameters.insert(name);
        replaceFieldsOfLambdaParameters(function->arguments->children[1], inner_parameters);
        return;
    }

    for (auto & child : ast->children)
        replaceFieldsOfLambdaParameters(child, lambda_parameters);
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

        /// The right side of `IN` and the names in `dictGet` / `joinGet` are tables, unless they are aliases of the expression,
        /// for the two visitors below. The operands of `IN` are collected whether marked or not.
        Aliases aliases;
        QueryAliasesNoSubqueriesVisitor(aliases).visit(copy);
        MarkTableIdentifiersVisitor::Data mark_tables_data{aliases};
        MarkTableIdentifiersVisitor(mark_tables_data).visit(copy);

        collectNamesAsWritten(copy, table_id, /* lambda_parameters= */ {}, collected);

        /// `t.col` and `db.t.col` become `col`. The table has no columns here, so nothing else happens: no check that
        /// the column exists, no expansion of `*`.
        TranslateQualifiedNamesVisitor::Data translate_data(/* source_columns_= */ {}, tables, /* has_columns_= */ false);
        TranslateQualifiedNamesVisitor(translate_data).visit(copy);

        replaceFieldsOfLambdaParameters(copy, /* lambda_parameters= */ {});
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

    /// A dotted name that is no column or subcolumn of the table as it is now may become one through an earlier command
    /// of the statement, like `hidden.s` after `MODIFY COLUMN hidden Tuple(s String)`. It is read through the column it
    /// starts with, so every prefix that is a column is required too.
    const auto add_columns_of_unknown_name = [&](const String & name)
    {
        for (size_t pos = name.find('.'); pos != String::npos; pos = name.find('.', pos + 1))
            if (const String prefix = name.substr(0, pos); is_column(prefix))
                names.push_back(prefix);
    };

    for (const auto & [name, _] : collected.identifiers.required_names)
    {
        if (required.contains(name) || is_column(name))
            names.push_back(name);
        if (!is_column(name))
            add_columns_of_unknown_name(name);
    }

    /// A dotted name as written that is a column or a subcolumn is read as such, whatever the stripped copy says.
    /// A subcolumn is checked as its column at the end.
    for (const auto & name : collected.dotted_names_as_written)
    {
        if (is_column(name))
            names.push_back(name);
        else
            add_columns_of_unknown_name(name);
    }

    /// An operand of `IN` is read as a column when the mutated table is named like its database, `db.x` as `x`, or when
    /// a column is, `db.x` as the subcolumn `x` of the column `db`.
    for (const auto & operand : collected.in_operands)
    {
        if (operand.database == table_id.table_name && is_column(operand.table))
            names.push_back(operand.table);
        if (const String full_name = operand.getFullName(); is_column(full_name))
            names.push_back(full_name);
    }

    return names;
}

/// Without the metadata of the table, which the initiator of `ON CLUSTER` does not have or must not rely on, the names
/// to check are:
///  - every identifier, also one that an alias defines: a host may have a column of that name;
///  - of a dotted name, its first part: a subcolumn cannot be mapped to its column, and the first part is that column;
///  - of a dotted name, each longer prefix that a grant or a revoke names itself, like `secret.x` of a `Nested` column
///    or a revoked `tup.s`, as `getColumnNamesForSelectAccessCheck` lets such an entry take precedence;
///  - of a dotted name as written, before the prefix of the table was stripped, the same: `tt.s` and `db.t.col` are
///    also read as the subcolumn of a column `tt` or `db`, so `t.col` needs a grant on `t` here, not only on `col`;
///  - of an operand of `IN`, `db.x`, the prefixes that an entry names, and `x` when the table is named like the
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
        add_prefixes(name, /* first_part_always= */ true);
    for (const auto & operand : collected.in_operands)
    {
        if (has_explicit_grant(operand.database))
            names.push_back(operand.database);
        if (const String full_name = operand.getFullName(); has_explicit_grant(full_name))
            names.push_back(full_name);
        if (operand.database == table_id.table_name)
            add_prefixes(operand.table, /* first_part_always= */ true);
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
