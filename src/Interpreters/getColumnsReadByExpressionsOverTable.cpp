#include <Interpreters/getColumnsReadByExpressionsOverTable.h>

#include <Interpreters/DatabaseAndTableWithAlias.h>
#include <Interpreters/MarkTableIdentifiersVisitor.h>
#include <Interpreters/QueryAliasesVisitor.h>
#include <Interpreters/RequiredSourceColumnsVisitor.h>
#include <Interpreters/TranslateQualifiedNamesVisitor.h>

namespace DB
{

Names getColumnsReadByExpressionsOverTable(
    const ASTs & expressions,
    const StorageID & table_id,
    const StorageMetadataHandle & metadata,
    const ContextPtr & context,
    const NameSet & columns_to_skip)
{
    /// The table as `TreeRewriter` describes the tables of a `SELECT`. Without metadata it has no columns:
    /// then only the table prefix is stripped from the identifiers.
    DatabaseAndTableWithAlias table;
    table.database = table_id.database_name;
    table.table = table_id.table_name;
    TablesWithColumns tables;
    tables.emplace_back(table, metadata ? metadata->getColumns().getAll() : NamesAndTypesList{});
    if (metadata)
        tables.back().addHiddenColumns(metadata->virtuals.getNamesAndTypes(VirtualsKind::All, VirtualsMaterializationPlace::All));

    RequiredSourceColumnsVisitor::Data required_columns;
    for (const auto & expression : expressions)
    {
        if (!expression)
            continue;
        ASTPtr copy = expression->clone();

        /// The passes `TreeRewriter` runs on a `SELECT` before it collects the source columns: `t.col` becomes `col`,
        /// and the right side of `IN` and the names in `dictGet` / `joinGet` are marked as tables, unless they are
        /// aliases of the expression.
        TranslateQualifiedNamesVisitor::Data translate_data(/* source_columns_= */ {}, tables, /* has_columns_= */ static_cast<bool>(metadata));
        TranslateQualifiedNamesVisitor(translate_data).visit(copy);

        Aliases aliases;
        QueryAliasesNoSubqueriesVisitor(aliases).visit(copy);
        MarkTableIdentifiersVisitor::Data mark_tables_data{aliases};
        MarkTableIdentifiersVisitor(mark_tables_data).visit(copy);

        RequiredSourceColumnsVisitor(required_columns).visit(copy);
    }

    NameSet names = required_columns.requiredColumns();
    std::erase_if(names, [&](const String & name)
    {
        return std::ranges::any_of(columns_to_skip, [&](const String & skipped)
        {
            return name == skipped || (name.starts_with(skipped) && name.size() > skipped.size() && name[skipped.size()] == '.');
        });
    });

    Names columns(names.begin(), names.end());
    std::ranges::sort(columns);

    /// A subcolumn is checked as its column, like `SELECT` does. Not possible without the table.
    if (metadata)
        columns = metadata->getColumns().getColumnNamesForSelectAccessCheck(columns, context, table_id);
    return columns;
}

}
