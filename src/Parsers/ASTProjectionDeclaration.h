#pragma once

#include <Parsers/IAST.h>

namespace Poco::JSON { class Object; }

namespace DB
{

class ASTFunction;
class ASTSetQuery;

class ASTProjectionDeclaration : public IAST
{
public:
    String name;
    const IAST * query = nullptr;
    const IAST * index = nullptr;
    const ASTFunction * type = nullptr;
    const ASTSetQuery * with_settings = nullptr;

    String getID(char) const override { return "Projection"; }

    MutableASTPtr clone() const override;
    void updateTreeHashImpl(SipHash & hash_state, bool ignore_aliases) const override;
    void writeJSON(WriteBuffer & out) const override;
    void readJSON(const Poco::JSON::Object & json) override;

    void forEachPointerToChild(std::function<void(const IAST **, ASTPtr *)> f) override
    {
        f(&query, nullptr);
        f(&index, nullptr);
        f(reinterpret_cast<const IAST **>(&type), nullptr);
        f(reinterpret_cast<const IAST **>(&with_settings), nullptr);
    }

    /// everything after the name, so a statement that prints the name itself can reuse it
    void formatBody(WriteBuffer & ostr, const FormatSettings & settings, FormatState & state, const FormatStateStacked & frame) const;

protected:
    void formatImpl(WriteBuffer & ostr, const FormatSettings & s, FormatState & state, FormatStateStacked frame) const override;
};

}
