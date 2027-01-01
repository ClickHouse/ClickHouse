#pragma once

#include <Parsers/IAST.h>


namespace DB
{

/** SELECT * is expanded to all visible columns of the source table.
  * Optional transformers can be attached to further manipulate these expanded columns.
  */
class ASTAsterisk : public IAST
{
public:
    String getID(char) const override { return "Asterisk"; }
    ASTPtr clone() const override;
    void writeJSON(WriteBuffer & out) const override;
    void readJSON(const Poco::JSON::Object & json) override;
    void appendColumnName(WriteBuffer & ostr) const override;

    void forEachPointerToChild(std::function<void(IAST **, boost::intrusive_ptr<IAST> *)> f) override
    {
        f(nullptr, &expression);
        f(nullptr, &transformers);
    }

    ASTPtr expression;
    ASTPtr transformers;

protected:
    void formatImpl(WriteBuffer & ostr, const FormatSettings & settings, FormatState &, FormatStateStacked) const override;
};

/// Writes the `expression` of an expression matcher (`expression.*`, `expression.COLUMNS(...)`) followed by the dot.
void formatMatcherExpression(const IAST & expression, WriteBuffer & ostr, const IAST::FormatSettings & settings, IAST::FormatState & state, IAST::FormatStateStacked frame);

}
