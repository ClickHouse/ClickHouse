#include <Interpreters/getColumnsReadByExpressionsOverTable.h>

#include <Access/AccessRights.h>
#include <Access/ContextAccess.h>
#include <Analyzer/Resolve/FunctionCompositionRewrite.h>
#include <Core/QualifiedTableName.h>
#include <Functions/FunctionFactory.h>
#include <Functions/UserDefined/UserDefinedSQLFunctionFactory.h>
#include <Interpreters/Aliases.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseAndTableWithAlias.h>
#include <Interpreters/ExpressionContainsColumnMatcher.h>
#include <Interpreters/MarkTableIdentifiersVisitor.h>
#include <Interpreters/RequiredSourceColumnsVisitor.h>
#include <Interpreters/TranslateQualifiedNamesVisitor.h>
#include <Interpreters/misc.h>
#include <Parsers/ASTColumnsTransformers.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTSelectQuery.h>
#include <Parsers/ASTSelectWithUnionQuery.h>
#include <Parsers/ASTSubquery.h>

#include <fmt/ranges.h>

#include <algorithm>
#include <array>
#include <string_view>

namespace DB
{

namespace
{

/// The identifiers of the expressions, in the forms that the check needs.
struct CollectedNames
{
    /// Every identifier after the passes of `TreeRewriter`, except the parameters of lambdas and the names of tables.
    RequiredSourceColumnsVisitor::Data identifiers;

    Aliases aliases;

    /// The dotted identifiers as written, and the names without the qualifier of the table. The passes below strip the
    /// prefix of the table on the copy, so `tt.s` comes out as the column `s` of the table `tt`, while the analyzer
    /// that runs the mutation sees the original and reads the subcolumn `s` of a column `tt` when there is one.
    NameSet dotted_names_as_written;

    /// The identifiers on the right side of `IN`, as a mutation reads them: `x` as the table `db.x`, an alias of the
    /// expression included, since the mutation does not know the aliases. The analyzer takes such a name for a table
    /// first, but when the database exists and the table does not, for the column `x` of a table named `db`, or the
    /// subcolumn `x` of a column named `db`. So a table named like its database reads the column.
    std::vector<QualifiedTableName> in_operands;

    /// The operands of `IN` without a database: a mutation does not qualify the name of a temporary table, so it may be a column.
    NameSet in_operands_as_written;

    /// The identifiers as written, except the parameters of lambdas and the names of tables.
    NameSet names_as_written;

    Strings other_table_names;
};

/// Stored expressions (`DEFAULT`, `ALIAS`, `TTL`) are analyzed against a table with one of these names: `dummy.s` is the column `s`.
constexpr std::array<std::string_view, 4> placeholder_table_names
    = {"dummy", "dummy.dummy", "_analyze_expression_table", "_analyze_expression_db._analyze_expression_table"};

/// Every reading of a name without the qualifier of the table: on `x.x`, `x.x.s` is `x.s` and `s`. A table name may have dots.
Strings withoutTableQualifier(const Strings & parts, const StorageID & table_id, const Strings & other_table_names)
{
    Strings names;
    for (size_t size = 1; size < parts.size(); ++size)
    {
        const auto qualifier_end = parts.begin() + size;
        const String qualifier = fmt::format("{}", fmt::join(parts.begin(), qualifier_end, "."));
        if (qualifier == table_id.table_name || (table_id.hasDatabase() && qualifier == table_id.getFullNameNotQuoted())
            || std::ranges::contains(placeholder_table_names, qualifier) || std::ranges::contains(other_table_names, qualifier))
            names.push_back(fmt::format("{}", fmt::join(qualifier_end, parts.end(), ".")));
    }
    return names;
}

/// Collects the aliases of `ast`, except those inside subqueries. A name may repeat: every lambda is a scope of its own.
void collectAliases(const ASTPtr & ast, Aliases & aliases)
{
    if (const String alias = ast->tryGetAlias(); !alias.empty())
        aliases.emplace(alias, ast);

    if (ast->as<ASTSubquery>())
        return;

    for (const auto & child : ast->children)
        collectAliases(child, aliases);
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

    const auto * identifier = ast->as<ASTIdentifier>();
    const bool may_be_column = identifier && !identifier->as<ASTTableIdentifier>() && !lambda_parameters.contains(identifier->name_parts[0]);
    if (may_be_column)
        collected.names_as_written.insert(identifier->name());

    if (may_be_column && identifier->compound())
    {
        collected.dotted_names_as_written.insert(identifier->name());

        /// `w.tup.s` in `tup -> w.tup.s` reads the column `tup`: the analyzer resolves a name qualified with the table
        /// before it looks at the parameters of the lambda, while the stripped copy sees `tup.s`, a field of the
        /// parameter. So the name without the qualifier counts as written too.
        for (const String & rest : withoutTableQualifier(identifier->name_parts, table_id, collected.other_table_names))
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
                {
                    collected.in_operands_as_written.insert(operand_id.table_name);
                    operand_id.database_name = table_id.hasDatabase() ? table_id.database_name : table_id.table_name;
                }
                collected.in_operands.push_back({operand_id.database_name, operand_id.table_name});
            }
        }
    }

    for (const auto & child : ast->children)
        collectNamesAsWritten(child, table_id, lambda_parameters, collected);
}

/// `t.col` and `db.t.col` become `col`, `count(*)` becomes `count()`. The table has no columns here, so `*` is not expanded.
void translateQualifiedNames(ASTPtr & expression, const StorageID & table_id)
{
    /// The table as `TreeRewriter` describes the tables of a `SELECT`, without its columns.
    DatabaseAndTableWithAlias table;
    table.database = table_id.database_name;
    table.table = table_id.table_name;
    const TablesWithColumns tables{TableWithColumnNamesAndTypes(table, NamesAndTypesList{})};

    TranslateQualifiedNamesVisitor::Data translate_data(/* source_columns_= */ {}, tables, /* has_columns_= */ false);
    TranslateQualifiedNamesVisitor(translate_data).visit(expression);
}

/// Returns the identifiers of `expressions` that may be columns of the table `table_id`: the ones that remain after the
/// aliases, the tables and the prefix of the table are dealt with, the dotted ones as written, and the operands of `IN`.
CollectedNames collectNames(const ASTs & expressions, const StorageID & table_id, const Strings & other_table_names)
{
    CollectedNames collected;
    collected.other_table_names = other_table_names;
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
        collectAliases(copy, aliases);
        MarkTableIdentifiersVisitor::Data mark_tables_data{aliases};
        MarkTableIdentifiersVisitor(mark_tables_data).visit(copy);

        collectNamesAsWritten(copy, table_id, /* lambda_parameters= */ {}, collected);

        translateQualifiedNames(copy, table_id);

        RequiredSourceColumnsVisitor(collected.identifiers).visit(copy);

        collected.aliases.merge(aliases);
    }
    return collected;
}

/// With the metadata of the table: the identifiers that are no aliases, and the names that the statement may read anyway.
Names filterColumnNamesWithMetadata(const CollectedNames & collected, const StorageID & table_id, const StorageInMemoryMetadata & metadata)
{
    const auto is_column = [&](const String & name)
    {
        return metadata.getColumns().hasColumnOrSubcolumn(GetColumnsOptions::All, name) || metadata.isVirtualColumn(name);
    };

    Names names;

    /// A name can be a column, a subcolumn of a column above it, or a flattened `Nested` of the columns below it. Columns may change
    /// before the analysis, so all are required. `getColumnNamesForSelectAccessCheck` maps a subcolumn to its own column.
    const auto add_columns_around = [&](const String & name)
    {
        const auto column = metadata.getColumns().tryGetColumnOrSubcolumn(GetColumnsOptions::All, name);
        const bool is_subcolumn = column && column->isSubcolumn();
        for (size_t pos = name.find('.'); pos != String::npos; pos = name.find('.', pos + 1))
        {
            const String prefix = name.substr(0, pos);
            if (is_subcolumn ? metadata.getColumns().has(prefix) && prefix != column->getNameInStorage() : is_column(prefix))
                names.push_back(prefix);
        }

        const String nested_prefix = name + ".";
        for (const auto & other : metadata.getColumns())
            if (other.name.starts_with(nested_prefix))
                names.push_back(other.name);
    };

    /// With `prefer_column_name_to_alias` the analyzer reads the column of a name that is also an alias.
    for (const auto & [name, _] : collected.identifiers.required_names)
    {
        if (!collected.aliases.contains(name) || is_column(name))
            names.push_back(name);
        add_columns_around(name);
    }

    /// A dotted name as written that is a column or a subcolumn is read as such, whatever the stripped copy says.
    /// A subcolumn is checked as its column at the end.
    for (const auto * names_as_written : {&collected.dotted_names_as_written, &collected.in_operands_as_written})
    {
        for (const auto & name : *names_as_written)
        {
            if (is_column(name))
                names.push_back(name);
            add_columns_around(name);
        }
    }

    /// An operand of `IN` is read as a column when the mutated table is named like its database, `db.x` as `x`, or when
    /// a column is, `db.x` as the subcolumn `x` of the column `db`.
    for (const auto & operand : collected.in_operands)
    {
        for (const String & name : withoutTableQualifier({operand.database, operand.table}, table_id, collected.other_table_names))
        {
            if (is_column(name))
                names.push_back(name);
            add_columns_around(name);
        }
        const String full_name = operand.getFullName();
        if (is_column(full_name))
            names.push_back(full_name);
        add_columns_around(full_name);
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
        for (const String & name : withoutTableQualifier({operand.database, operand.table}, table_id, collected.other_table_names))
            add_prefixes(name, /* first_part_always= */ true);
    }
    return names;
}

/// Whether `name` is `qualifier`, a dot and at least one more part.
bool isQualifiedWith(std::string_view name, std::string_view qualifier)
{
    return name.size() > qualifier.size() && name[qualifier.size()] == '.' && name.starts_with(qualifier);
}

/// Whether `name` is one of `columns`, or a subcolumn of one of them.
bool isColumnOrSubcolumnOf(const String & name, const NameSet & columns)
{
    return std::ranges::any_of(columns, [&](const String & column) { return name == column || isQualifiedWith(name, column); });
}

bool canNameSQLFunction(const ASTPtr & argument, const ContextPtr & context)
{
    const auto * identifier = argument->as<ASTIdentifier>();
    return identifier && !identifier->compound() && UserDefinedSQLFunctionFactory::instance().canHaveName(identifier->name(), context);
}

bool hasBodyOutsideOfText(const ASTFunction & function, const ContextPtr & context)
{
    if (function.name == "lambda")
        return !function.alias.empty();

    const ASTs arguments = function.arguments ? function.arguments->children : ASTs{};
    if (isFunctionComposition(function))
        return std::ranges::any_of(arguments, [&](const ASTPtr & argument) { return canNameSQLFunction(argument, context); });

    if (canBeUserDefinedSQLFunctionCall(function) && UserDefinedSQLFunctionFactory::instance().canHaveName(function.name, context))
        return true;

    if (arguments.size() < 2 || !canNameSQLFunction(arguments[0], context))
        return false;
    const auto resolver = FunctionFactory::instance().tryGet(function.name, context);
    return resolver && resolver->isHigherOrderFunction();
}

}

bool mayReadAnyColumn(const ASTs & expressions, const ContextPtr & context)
{
    return std::ranges::any_of(expressions, [&](const ASTPtr & ast)
    {
        if (!ast || ast->as<ASTSubquery>())
            return false;
        if (const auto * function = ast->as<ASTFunction>(); function && hasBodyOutsideOfText(*function, context))
            return true;
        if (const auto * apply = ast->as<ASTColumnsApplyTransformer>(); apply && !apply->func_name.empty()
            && UserDefinedSQLFunctionFactory::instance().canHaveName(apply->func_name, context))
            return true;
        return mayReadAnyColumn(ast->children, context);
    });
}

bool mayReadColumnsAddedLater(
    const ASTs & expressions,
    const StorageID & table_id,
    const StorageMetadataHandle & metadata,
    const NameSet & columns_added_by_statement,
    const NameSet & nested_added_by_statement,
    const Strings & other_table_names,
    bool prefer_column_name_to_alias)
{
    const CollectedNames collected = collectNames(expressions, table_id, other_table_names);
    if (prefer_column_name_to_alias && !collected.aliases.empty())
        return true;

    /// `dummy.x` is the field `x` of a column `dummy` only while there is one, otherwise it is the column `x`. `a IN db.t` can
    /// read a column `db` in the same way. So each `ALTER` of such a column changes what the stored expression reads.
    const auto has_placeholder_qualifier = [&](const String & name)
    {
        const auto is_qualifier = [&](std::string_view table_name) { return isQualifiedWith(name, table_name); };
        return std::ranges::any_of(placeholder_table_names, is_qualifier) || std::ranges::any_of(other_table_names, is_qualifier);
    };
    if (!collected.in_operands.empty() || std::ranges::any_of(collected.names_as_written, has_placeholder_qualifier))
        return true;

    /// Also when an alias or a column has the same name: the analyzer may still read the `Nested`.
    const auto is_nested = [&](const String & name)
    {
        const String nested_prefix = name + ".";
        return (metadata && std::ranges::any_of(metadata->getColumns(), [&](const auto & column) { return column.name.starts_with(nested_prefix); }))
            || std::ranges::any_of(nested_added_by_statement, [&](const String & nested) { return nested == name || nested.starts_with(nested_prefix); });
    };
    if (std::ranges::any_of(collected.identifiers.required_names, [&](const auto & required) { return is_nested(required.first); })
        || std::ranges::any_of(collected.dotted_names_as_written, is_nested))
        return true;

    /// A name that is no column yet can become one, also while the statement waits for the lock of the table.
    NameSet known_names = columns_added_by_statement;
    for (const auto & [alias, _] : collected.aliases)
        known_names.insert(alias);
    const auto is_unknown = [&](const String & name)
    {
        return metadata && !metadata->getColumns().hasColumnOrSubcolumn(GetColumnsOptions::All, name) && !metadata->isVirtualColumn(name)
            && !isColumnOrSubcolumnOf(name, known_names);
    };
    if (std::ranges::any_of(collected.names_as_written, is_unknown))
        return true;

    return std::ranges::any_of(expressions, [&](const ASTPtr & expression)
    {
        if (!expression)
            return false;
        ASTPtr copy = expression->clone();
        translateQualifiedNames(copy, table_id);
        return findColumnMatcherInExpression(*copy) != nullptr;
    });
}

bool readThroughSubquery(const ASTs & expressions)
{
    return std::ranges::any_of(expressions, [](const ASTPtr & ast)
    {
        if (!ast)
            return false;
        if (ast->as<ASTSubquery>() || ast->as<ASTSelectQuery>() || ast->as<ASTSelectWithUnionQuery>())
            return true;

        /// Also when an alias or a parameter of a lambda has this name: the analyzer takes it for a table first.
        if (const auto * function = ast->as<ASTFunction>(); function && functionIsInOrGlobalInOperator(function->name)
            && function->arguments && function->arguments->children.size() == 2)
        {
            const auto & right_side = function->arguments->children[1];
            if (right_side->as<ASTIdentifier>() || right_side->as<ASTTableIdentifier>())
                return true;
        }
        return readThroughSubquery(ast->children);
    });
}

Names getColumnsReadByExpressionsOverTable(
    const ASTs & expressions,
    const StorageID & table_id,
    const StorageMetadataHandle & metadata,
    const ContextPtr & context,
    const NameSet & columns_to_skip,
    const Strings & other_table_names)
{
    const CollectedNames collected = collectNames(expressions, table_id, other_table_names);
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
