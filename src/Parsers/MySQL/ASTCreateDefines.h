#pragma once

#include <Parsers/IAST.h>
#include <Parsers/IParserBase.h>
#include <Parsers/ASTExpressionList.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int NOT_IMPLEMENTED;
}

namespace MySQLParser
{

class ASTCreateDefines : public IAST
{
public:
    const ASTExpressionList * columns = nullptr;
    const ASTExpressionList * indices = nullptr;
    const ASTExpressionList * constraints = nullptr;

    MutableASTPtr clone() const override;

    String getID(char) const override { return "Create definitions"; }

protected:
    void formatImpl(WriteBuffer & /*ostr*/, const FormatSettings & /*settings*/, FormatState & /*state*/, FormatStateStacked /*frame*/) const override
    {
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Method formatImpl is not supported by MySQLParser::ASTCreateDefines.");
    }

    void forEachPointerToChild(std::function<void(const IAST **, ASTPtr *)> f) override
    {
        f(reinterpret_cast<const IAST **>(&columns), nullptr);
        f(reinterpret_cast<const IAST **>(&indices), nullptr);
        f(reinterpret_cast<const IAST **>(&constraints), nullptr);
    }
};

class ParserCreateDefines : public IParserBase
{
protected:
    bool parseImpl(Pos & pos, ASTPtr & node, Expected & expected) override;

    [[nodiscard]] const char * getName() const override { return "table property list (column, index, constraint)"; }
};

}

}
