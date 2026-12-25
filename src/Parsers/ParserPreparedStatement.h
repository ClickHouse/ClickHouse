#pragma once

#include <Parsers/IAST.h>
#include <Parsers/IParserBase.h>
#include <Common/VectorWithMemoryTracking.h>

namespace DB
{

class ASTPreparedStatement : public IAST
{
public:
    ASTPreparedStatement() = default;

    String function_name;
    String function_body;
    /// Ordered parameter OIDs for the extended `Bind` path.
    VectorWithMemoryTracking<Int32> parameter_types;

    String getID(char) const override { return "PreparedStatement"; }

    MutableASTPtr clone() const override;
};

class ASTExecute : public IAST
{
public:
    ASTExecute() = default;

    String function_name;
    VectorWithMemoryTracking<String> arguments;

    String getID(char) const override { return "Execute"; }

    MutableASTPtr clone() const override;
};

class ASTDeallocate : public IAST
{
public:
    ASTDeallocate() = default;

    bool all = false;
    String function_name;

    String getID(char) const override { return "Deallocate"; }

    MutableASTPtr clone() const override;
};

class ParserPrepare : public IParserBase
{
public:
    ParserPrepare() = default;

protected:
    [[nodiscard]] const char * getName() const override { return "PREPARE query"; }
    bool parseImpl(Pos & pos, ASTPtr & node, Expected & expected) override;
};

class ParserExecute : public IParserBase
{
public:
    ParserExecute() = default;

protected:
    [[nodiscard]] const char * getName() const override { return "EXECUTE query"; }
    bool parseImpl(Pos & pos, ASTPtr & node, Expected & expected) override;
};

class ParserDeallocate : public IParserBase
{
public:
    ParserDeallocate() = default;

protected:
    [[nodiscard]] const char * getName() const override { return "DEALLOCATE query"; }
    bool parseImpl(Pos & pos, ASTPtr & node, Expected & expected) override;
};

}
