#include <Parsers/ASTNameTypePair.h>
#include <Parsers/ASTDataType.h>
#include <Parsers/ASTWithAlias.h>
#include <Common/quoteString.h>
#include <IO/Operators.h>
#include <Parsers/ASTJSONHelpers.h>
#include <Parsers/ASTJSONReadHelpers.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
}

ASTPtr ASTNameTypePair::clone() const
{
    auto res = make_intrusive<ASTNameTypePair>(*this);
    res->children.clear();

    if (type)
    {
        res->type = type->clone();
        res->children.push_back(res->type);
    }

    if (default_expression)
    {
        res->default_expression = default_expression->clone();
        res->children.push_back(res->default_expression);
    }

    return res;
}


void ASTNameTypePair::writeJSON(WriteBuffer & out) const
{
    JSONObjectWriter w(out, "NameTypePair");
    w.writeString("name", name);
    w.writeChild("name_type", type);
    /// A `Tuple`/`Nested` element can carry a `DEFAULT` expression (`Tuple(a UInt8 DEFAULT 1)`),
    /// which `pullUpTupleElementDefaults` normalizes away only after parsing. Serialize it, or the
    /// round-trip would silently drop the default.
    w.writeChild("default_expression", default_expression);
}

void ASTNameTypePair::readJSON(const Poco::JSON::Object & json)
{
    JSONObjectReader r(json);

    /// `ParserNameTypePair` produces a non-empty identifier followed by `ParserDataType`, and
    /// `DataTypeTuple`/`DataTypeNested` read `name` and pass `type` to `DataTypeFactory`. Require a
    /// non-empty name and a data-type `name_type` (`dynamic_cast`, since the type may be an
    /// `ASTDataType`/`ASTEnumDataType`/`ASTTupleDataType`) so malformed `clickhouse_json` fails closed.
    if (!r.has("name"))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Missing 'name' during AST JSON deserialization");
    name = r.getString("name");
    if (name.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Empty 'name' for `NameTypePair` during AST JSON deserialization");

    type = r.readChild("name_type");
    if (!type)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Missing 'name_type' during AST JSON deserialization");
    if (!dynamic_cast<const ASTDataType *>(type.get()))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "`NameTypePair` 'name_type' must be a data type during AST JSON deserialization");
    children.push_back(type);

    /// The optional element `DEFAULT` expression is an arbitrary expression, so it stays untyped
    /// (like the 'default_expression' of `ColumnDeclaration`).
    default_expression = r.readChild("default_expression");
    if (default_expression)
        children.push_back(default_expression);
}

void ASTNameTypePair::formatImpl(WriteBuffer & ostr, const FormatSettings & settings, FormatState & state, FormatStateStacked frame) const
{
    ostr << backQuoteIfNeed(name) << ' ';
    type->format(ostr, settings, state, frame);

    if (default_expression)
    {
        ostr << " DEFAULT ";
        /// Wrap an aliased expression in parentheses (like `ASTColumnDeclaration` does), otherwise
        /// `DEFAULT (b AS b)` is formatted as `DEFAULT (b) AS b`, which does not parse back the same way.
        auto nested_frame = frame;
        if (auto * ast_alias = dynamic_cast<ASTWithAlias *>(default_expression.get()); ast_alias && !ast_alias->tryGetAlias().empty())
            nested_frame.need_parens = true;
        default_expression->format(ostr, settings, state, nested_frame);
    }
}

}
