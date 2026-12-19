#include <Interpreters/getColumnsReadByExpressionsOverTable.h>

#include <Access/AccessRights.h>
#include <Access/ContextAccess.h>
#include <Interpreters/Context.h>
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
    /// Without the table: the dotted names as written, before the stripping of the prefix.
    NameSet dotted_names_as_written;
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
        /// second reading: `tt.s` is also the subcolumn `s` of a column `tt` of the table `tt`. With the table, such a
        /// name is required as written when it is a column or a subcolumn, and the subcolumn is checked as its column
        /// at the end. Without the table, the name as written is kept for the end.
        std::vector<const ASTIdentifier *> compound_identifiers;
        collectCompoundIdentifiers(copy, compound_identifiers);
        for (const auto * identifier : compound_identifiers)
        {
            if (!metadata)
                dotted_names_as_written.insert(identifier->name());
            else if (metadata->getColumns().hasColumnOrSubcolumn(GetColumnsOptions::All, identifier->name()))
                names.insert(identifier->name());
        }

        /// Then `t.col` and `db.t.col` become `col`.
        TranslateQualifiedNamesVisitor::Data translate_data(/* source_columns_= */ {}, tables, /* has_columns_= */ false);
        TranslateQualifiedNamesVisitor(translate_data).visit(copy);

        /// Collects every identifier that is left, except the parameters of lambdas and the names marked as tables.
        RequiredSourceColumnsVisitor(required_columns).visit(copy);
    }

    /// `requiredColumns` leaves out a name that an alias of the expression defines, like `secret` in
    /// `(f(x) AS secret) != '' AND secret = 'y'`. But with `prefer_column_name_to_alias` the analyzer reads the column
    /// of that name, so such a name is required too when it is a column of the table, or always without the table.
    const NameSet required = required_columns.requiredColumns();
    for (const auto & [name, _] : required_columns.required_names)
    {
        if (!metadata || required.contains(name)
            || metadata->getColumns().hasColumnOrSubcolumn(GetColumnsOptions::All, name) || metadata->isVirtualColumn(name))
            names.insert(name);
    }

    if (!metadata)
    {
        /// Without the table a subcolumn cannot be mapped to its column. So a dotted name is checked by its first part,
        /// the column if the name is a subcolumn, and by each longer prefix that a grant or a revoke names itself, like
        /// `secret.x` of a `Nested` column or a revoked `tup.s`: `getColumnNamesForSelectAccessCheck` lets such an entry
        /// take precedence the same way. A name as written is checked like that too, but its first part only when an
        /// entry names it: `tt.s` is read as the column `tt` when `tt` is granted or revoked, while `t.col` keeps working
        /// with a grant on `col`.
        const auto access_rights = context->getAccess()->getAccessRightsWithImplicit();
        const String database = table_id.hasDatabase() ? table_id.database_name : context->getCurrentDatabase();
        const auto has_explicit_entry = [&](const String & name)
        {
            return access_rights->isGranted(AccessType::SELECT, database, table_id.table_name, name)
                != access_rights->isGrantedInherited(AccessType::SELECT, database, table_id.table_name, name);
        };

        NameSet checked_names;
        const auto add_prefixes = [&](const String & name, bool first_part_always)
        {
            size_t pos = name.find('.');
            const String first_part = name.substr(0, pos);
            if (first_part_always || has_explicit_entry(first_part))
                checked_names.insert(first_part);
            while (pos != String::npos)
            {
                pos = name.find('.', pos + 1);
                const String prefix = name.substr(0, pos);
                if (has_explicit_entry(prefix))
                    checked_names.insert(prefix);
            }
        };
        for (const auto & name : names)
            add_prefixes(name, /* first_part_always= */ true);
        for (const auto & name : dotted_names_as_written)
            add_prefixes(name, /* first_part_always= */ false);
        names = std::move(checked_names);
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
