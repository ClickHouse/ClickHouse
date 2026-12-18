#include <Interpreters/getColumnsReadByExpressionsOverTable.h>

#include <Interpreters/DatabaseAndTableWithAlias.h>
#include <Interpreters/MarkTableIdentifiersVisitor.h>
#include <Interpreters/QueryAliasesVisitor.h>
#include <Interpreters/RequiredSourceColumnsVisitor.h>
#include <Interpreters/TranslateQualifiedNamesVisitor.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTSubquery.h>

namespace DB
{

namespace
{

/// The dotted identifiers of `ast` as written, without the names of tables and without the subqueries,
/// which `RequiredSourceColumnsVisitor` does not count either.
void collectCompoundIdentifiers(const ASTPtr & ast, std::vector<const ASTIdentifier *> & identifiers)
{
    if (ast->as<ASTSubquery>())
        return;
    if (const auto * identifier = ast->as<ASTIdentifier>(); identifier && !identifier->as<ASTTableIdentifier>() && identifier->compound())
        identifiers.push_back(identifier);
    for (const auto & child : ast->children)
        collectCompoundIdentifiers(child, identifiers);
}

}

Names getColumnsReadByExpressionsOverTable(
    const ASTs & expressions,
    const StorageID & table_id,
    const StorageMetadataHandle & metadata,
    const ContextPtr & context,
    const NameSet & columns_to_skip)
{
    /// The table as `TreeRewriter` describes the tables of a `SELECT`, without its columns: then the visitor only
    /// strips the prefix of `t.col` and `db.t.col`, and a name that is not a column is checked as written.
    DatabaseAndTableWithAlias table;
    table.database = table_id.database_name;
    table.table = table_id.table_name;
    const TablesWithColumns tables{TableWithColumnNamesAndTypes(table, NamesAndTypesList{})};

    NameSet names;
    RequiredSourceColumnsVisitor::Data required_columns;
    for (const auto & expression : expressions)
    {
        if (!expression)
            continue;
        ASTPtr copy = expression->clone();

        /// The passes `TreeRewriter` runs on a `SELECT` before it collects the source columns. First the right side of
        /// `IN` and the names in `dictGet` / `joinGet` are marked as tables, unless they are aliases of the expression.
        Aliases aliases;
        QueryAliasesNoSubqueriesVisitor(aliases).visit(copy);
        MarkTableIdentifiersVisitor::Data mark_tables_data{aliases};
        MarkTableIdentifiersVisitor(mark_tables_data).visit(copy);

        /// A dotted name is a column qualified with the table or a subcolumn, and stripping the prefix below hides the
        /// second reading: `tt.s` is also the subcolumn `s` of a column `tt` of the table `tt`. So such a name is also
        /// required as written: with the table, when it is a column or a subcolumn, which is checked as its column at
        /// the end; without the table, unless it is `db.t.col`, which is a column for sure. It is reduced to its first
        /// part at the end then: `tup.s` is read as the column `tup`, which this host may not know.
        std::vector<const ASTIdentifier *> compound_identifiers;
        collectCompoundIdentifiers(copy, compound_identifiers);
        for (const auto * identifier : compound_identifiers)
        {
            const auto & parts = identifier->name_parts;
            const bool qualified_for_sure = parts.size() >= 3 && parts[0] == table_id.database_name && parts[1] == table_id.table_name;
            const bool may_be_subcolumn = metadata
                ? metadata->getColumns().hasColumnOrSubcolumn(GetColumnsOptions::All, identifier->name())
                : !qualified_for_sure;
            if (may_be_subcolumn)
                names.insert(identifier->name());
        }

        /// Then `t.col` and `db.t.col` become `col`.
        TranslateQualifiedNamesVisitor::Data translate_data(/* source_columns_= */ {}, tables, /* has_columns_= */ false);
        TranslateQualifiedNamesVisitor(translate_data).visit(copy);

        /// Collects every identifier that is left, except the parameters of lambdas and the names marked as tables.
        RequiredSourceColumnsVisitor(required_columns).visit(copy);
    }

    /// Every name the visitor saw, except the parameters of lambdas and the tables. `requiredColumns` would leave out
    /// a name that an alias of the expression defines, like `secret` in `(f(x) AS secret) != '' AND secret = 'y'`,
    /// but with `prefer_column_name_to_alias` the analyzer reads the column of that name, and a host of `ON CLUSTER`
    /// may have a column that this host does not.
    for (const auto & [name, _] : required_columns.required_names)
        names.insert(name);

    /// Without the table a subcolumn cannot be mapped to its column, so a dotted name is checked by its first part:
    /// `tup.s` as `tup`. A `Nested` column granted per column is refused this way.
    if (!metadata)
    {
        NameSet first_parts;
        for (const auto & name : names)
            first_parts.insert(name.substr(0, name.find('.')));
        names = std::move(first_parts);
    }

    std::erase_if(names, [&](const String & name)
    {
        return std::ranges::any_of(columns_to_skip, [&](const String & skipped)
        {
            return name == skipped || (name.starts_with(skipped) && name.size() > skipped.size() && name[skipped.size()] == '.');
        });
    });

    Names columns(names.begin(), names.end());
    std::ranges::sort(columns);

    /// A subcolumn is checked as its column, like `SELECT` does.
    if (metadata)
        columns = metadata->getColumns().getColumnNamesForSelectAccessCheck(columns, context, table_id);
    return columns;
}

}
