#include <Parsers/ParserRunPlanQuery.h>

#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTRunPlanQuery.h>
#include <Parsers/CommonParsers.h>
#include <Parsers/ExpressionElementParsers.h>

namespace DB
{

bool ParserRunPlanQuery::parseImpl(Pos & pos, ASTPtr & node, Expected & expected)
{
    if (!ParserKeyword(Keyword::RUN_PLAN).ignore(pos, expected))
        return false;

    ASTPtr plan_document_literal;
    if (!ParserStringLiteral().parse(pos, plan_document_literal, expected))
        return false;

    node = make_intrusive<ASTRunPlanQuery>(plan_document_literal->as<ASTLiteral &>().value.safeGet<String>());
    return true;
}

}
