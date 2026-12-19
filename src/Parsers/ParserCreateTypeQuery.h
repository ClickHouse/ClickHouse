#pragma once

#include <Parsers/IParserBase.h>
#include <Common/MapWithMemoryTracking.h>

namespace DB
{

class ParserCreateTypeQuery : public IParserBase
{
public:
    explicit ParserCreateTypeQuery(bool local_ = false) : local(local_) {}
    [[nodiscard]] MapWithMemoryTracking<String, Documentation> getDocumentation() const override;

protected:
    [[nodiscard]] const char * getName() const override { return "CREATE TYPE query"; }
    bool parseImpl(Pos & pos, ASTPtr & node, Expected & expected) override;

private:
    bool local;
};

}
