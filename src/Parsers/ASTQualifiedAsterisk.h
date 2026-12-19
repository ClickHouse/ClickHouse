#pragma once

#include <Parsers/IAST.h>


namespace DB
{

/** Something like t.*
  * It will have qualifier as its child ASTIdentifier.
  * Optional transformers can be attached to further manipulate these expanded columns.
  */
class ASTQualifiedAsterisk : public IAST
{
public:
    String getID(char) const override { return "QualifiedAsterisk"; }
    void writeJSON(WriteBuffer & out) const override;
    void readJSON(const Poco::JSON::Object & json) override;
    MutableASTPtr clone() const override
    {
        auto clone = make_intrusive<ASTQualifiedAsterisk>(*this);
        clone->children.clear();

        if (transformers)
        {
            clone->transformers = transformers->clone();
            clone->children.push_back(clone->transformers);
        }

        clone->qualifier = qualifier->clone();
        clone->children.push_back(clone->qualifier);

        return clone;
    }
    void appendColumnName(WriteBuffer & ostr) const override;

    ASTPtr qualifier;
    ASTPtr transformers;

protected:
    void formatImpl(WriteBuffer & ostr, const FormatSettings & settings, FormatState & state, FormatStateStacked frame) const override;

    void forEachPointerToChild(std::function<void(const IAST **, ASTPtr *)> f) override
    {
        f(nullptr, &qualifier);
        f(nullptr, &transformers);
    }
};

}
