#include <Parsers/ASTCreateTypeQuery.h>
#include <Parsers/ASTJSONHelpers.h>
#include <Parsers/ASTJSONReadHelpers.h>

#include <Common/SipHash.h>
#include <Common/quoteString.h>
#include <IO/Operators.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
}

void ASTCreateTypeQuery::writeJSON(WriteBuffer & out) const
{
    JSONObjectWriter writer(out, "CreateTypeQuery");
    writer.writeString("name", name);
    writer.writeString("base_type", base_type);
    writer.writeBool("or_replace", or_replace);
    writer.writeBool("local", local);
    writer.writeChildren(children);
}

void ASTCreateTypeQuery::readJSON(const Poco::JSON::Object & json)
{
    JSONObjectReader reader(json);
    name = reader.getString("name");
    base_type = reader.getString("base_type");
    or_replace = reader.getBool("or_replace");
    local = reader.getBool("local");
    if (name.empty() || base_type.empty() || (local && or_replace))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Invalid type declaration in AST JSON");
    children = reader.readExpressionChildren();
}

ASTPtr ASTCreateTypeQuery::clone() const
{
    auto clone = make_intrusive<ASTCreateTypeQuery>(*this);
    clone->cloneChildren();
    return clone;
}

void ASTCreateTypeQuery::updateTreeHashImpl(SipHash & hash_state, bool ignore_aliases) const
{
    IAST::updateTreeHashImpl(hash_state, ignore_aliases);
    hash_state.update(or_replace);
    hash_state.update(local);
    hash_state.update(base_type.size());
    hash_state.update(base_type);
}

void ASTCreateTypeQuery::formatImpl(
    WriteBuffer & ostr, const FormatSettings & settings, FormatState & state, FormatStateStacked frame) const
{
    ostr << (local ? "LOCAL " : "CREATE ") << (or_replace ? "OR REPLACE " : "") << "TYPE " << backQuoteIfNeed(name)
         << " AS " << backQuoteIfNeed(base_type);

    for (const auto & check : checks())
    {
        ostr << " CHECK ";
        auto nested_frame = frame;
        if (!check->tryGetAlias().empty())
            nested_frame.need_parens = true;
        check->format(ostr, settings, state, nested_frame);
    }
}

}
