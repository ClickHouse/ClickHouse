#pragma once

#include <Parsers/IParserBase.h>
#include <Common/MapWithMemoryTracking.h>

namespace DB
{

class ParserCreateRewriteRuleQuery : public IParserBase
{
protected:
    const char * end;
    bool allow_settings_after_format_in_insert;

    [[nodiscard]] const char * getName() const override { return "CREATE RULE query"; }
    bool parseImpl(Pos & pos, ASTPtr & node, Expected & expected) override;
public:
    [[nodiscard]] MapWithMemoryTracking<String, Documentation> getDocumentation() const override;

    explicit ParserCreateRewriteRuleQuery(const char * end_, bool allow_settings_after_format_in_insert_ = false)
        : end(end_)
        , allow_settings_after_format_in_insert(allow_settings_after_format_in_insert_)
    {}
};
}
