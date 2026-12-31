#include <Interpreters/tryGetTableNameFromIdentifierOrLiteral.h>

#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/StorageID.h>


namespace DB
{

std::optional<QualifiedTableName> tryGetTableNameFromIdentifierOrLiteral(const ASTPtr & arg)
{
    QualifiedTableName name;
    if (const auto * identifier = arg->as<ASTIdentifier>())
    {
        /// A query parameter `{name:Identifier}` of a parameterized view gets its value when the view is called:
        /// here it names no table yet, and the value may bring its own database.
        if (identifier->isParam())
            return {};
        auto table_identifier = identifier->createTable();
        if (!table_identifier)
            return {};
        name = table_identifier->getTableId().getQualifiedName();
    }
    else if (const auto * literal = arg->as<ASTLiteral>(); literal && literal->value.getType() == Field::Types::String)
    {
        const auto & full_name = literal->value.safeGet<String>();
        name = QualifiedTableName::tryParseFromString(full_name).value_or(QualifiedTableName{.database = {}, .table = full_name});
    }
    else
        return {};

    if (name.table.empty())
        return {};
    return name;
}

}
