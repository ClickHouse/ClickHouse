#pragma once

#include <Parsers/IAST.h>
#include <Parsers/IParserBase.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int NOT_IMPLEMENTED;
}

namespace MySQLParser
{

class ASTDeclarePartition : public IAST
{
public:
    String partition_name;
    ASTPtr less_than;
    ASTPtr in_expression;
    ASTPtr options;
    ASTPtr subpartitions;

    MutableASTPtr clone() const override;

    String getID(char /*delimiter*/) const override { return "partition declaration"; }

protected:
    void formatImpl(WriteBuffer & /*ostr*/, const FormatSettings & /*settings*/, FormatState & /*state*/, FormatStateStacked /*frame*/) const override
    {
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Method formatImpl is not supported by MySQLParser::ASTDeclarePartition.");
    }

    void forEachPointerToChild(std::function<void(const IAST **, ASTPtr *)> f) override
    {
        f(nullptr, &less_than);
        f(nullptr, &in_expression);
        f(nullptr, &options);
        f(nullptr, &subpartitions);
    }
};

class ParserDeclarePartition : public IParserBase
{
protected:
    [[nodiscard]] const char * getName() const override { return "partition declaration"; }

    bool parseImpl(Pos & pos, ASTPtr & node, Expected & expected) override;
};
}

}
