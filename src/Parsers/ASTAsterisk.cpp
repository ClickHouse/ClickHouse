#include <Parsers/ASTAsterisk.h>
#include <Parsers/ASTColumnsTransformers.h>
#include <Parsers/ASTJSONHelpers.h>
#include <Parsers/ASTJSONReadHelpers.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>
#include <IO/WriteBuffer.h>
#include <IO/Operators.h>

namespace DB
{

void formatMatcherExpression(const IAST & expression, WriteBuffer & ostr, const IAST::FormatSettings & settings, IAST::FormatState & state, IAST::FormatStateStacked frame)
{
    /// `1.*` would lex as the float `1.`, `x.*` is a qualified matcher, and `(t) AS x.*` would put the dot on the alias.
    const auto * literal = expression.as<ASTLiteral>();
    const bool parens = (literal && literal->value.getType() != Field::Types::Tuple && literal->value.getType() != Field::Types::Array)
        || expression.as<ASTIdentifier>() || !expression.tryGetAlias().empty();
    if (parens)
    {
        ostr << '(';
        frame.need_parens = false;
        frame.wrapped_in_parens = true;
        frame.current_function = nullptr;
    }
    else
    {
        /// Like the operand of `[]` and `.N`: an operator puts itself in parentheses.
        frame.need_parens = true;
        frame.allow_moving_operators_before_parens = false;
    }
    expression.format(ostr, settings, state, frame);
    if (parens)
        ostr << ')';
    ostr << '.';
}

void ASTAsterisk::writeJSON(WriteBuffer & out) const
{
    JSONObjectWriter w(out, "Asterisk");
    w.writeChild("expression", expression);
    w.writeChild("transformers", transformers);
}

void ASTAsterisk::readJSON(const Poco::JSON::Object & json)
{
    JSONObjectReader r(json);
    auto child = r.readChild("expression");
    if (child)
    {
        this->expression = child;
        this->children.push_back(this->expression);
    }
    /// The parser only attaches an `ASTColumnsTransformerList` here; analyzer paths call
    /// `buildColumnTransformers(asterisk->transformers, ...)` and treat it as the transformer-list
    /// container, so reject any other node type from malformed `clickhouse_json`.
    child = r.readChildOfType<ASTColumnsTransformerList>("transformers");
    if (child)
    {
        this->transformers = child;
        this->children.push_back(this->transformers);
    }
}

ASTPtr ASTAsterisk::clone() const
{
    auto clone = make_intrusive<ASTAsterisk>(*this);
    clone->children.clear();

    if (expression) { clone->expression = expression->clone(); clone->children.push_back(clone->expression); }
    if (transformers) { clone->transformers = transformers->clone(); clone->children.push_back(clone->transformers); }

    return clone;
}

void ASTAsterisk::appendColumnName(WriteBuffer & ostr) const
{
    if (expression)
    {
        expression->appendColumnName(ostr);
        writeCString(".", ostr);
    }

    ostr.write('*');
}

void ASTAsterisk::formatImpl(WriteBuffer & ostr, const FormatSettings & settings, FormatState & state, FormatStateStacked frame) const
{
    if (expression)
        formatMatcherExpression(*expression, ostr, settings, state, frame);

    ostr << "*";

    if (transformers)
    {
        transformers->format(ostr, settings, state, frame);
    }
}

}
