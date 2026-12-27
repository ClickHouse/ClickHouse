#pragma once

#include <Core/Field.h>
#include <Parsers/IAST.h>
#include <Parsers/IParserBase.h>


namespace DB
{

bool parseKeeperArg(IParser::Pos & pos, Expected & expected, String & result);
bool parseKeeperPath(IParser::Pos & pos, Expected & expected, String & path);
bool parseKeeperValue(IParser::Pos & pos, Expected & expected, String & value);


class ASTKeeperQuery : public IAST
{
public:
    String getID(char) const override { return "KeeperQuery"; }
    MutableASTPtr clone() const override { return make_intrusive<ASTKeeperQuery>(*this); }

    String command;
    std::vector<Field> args;
};

class KeeperParser : public IParserBase
{
protected:
    [[nodiscard]] const char * getName() const override { return "Keeper client query"; }

    bool parseImpl(Pos & pos, ASTPtr & node, Expected & expected) override;
};

}
