#pragma once

#include <Parsers/IParserBase.h>
#include <Common/MapWithMemoryTracking.h>


namespace DB
{

struct SettingChange;

/** Query like this:
  * SET name1 = value1, name2 = value2, ...
  * SET name1,... (shorthand for 'name1 = 1')
  */
class ParserSetQuery : public IParserBase
{
public:
    using Parameter = std::pair<std::string, std::string>;

    explicit ParserSetQuery(bool parse_only_internals_ = false, bool shorthand_syntax_ = true) : parse_only_internals(parse_only_internals_), shorthand_syntax(shorthand_syntax_) {}

    static bool parseNameValuePair(SettingChange & change, IParser::Pos & pos, Expected & expected);

    static bool parseNameValuePairWithParameterOrDefault(SettingChange & change,
                                                         String & default_settings,
                                                         Parameter & parameter,
                                                         IParser::Pos & pos,
                                                         Expected & expected,
                                                         bool enable_shorthand_syntax);
    [[nodiscard]] MapWithMemoryTracking<String, Documentation> getDocumentation() const override;

protected:
    [[nodiscard]] const char * getName() const override { return "SET query"; }
    bool parseImpl(Pos & pos, ASTPtr & node, Expected & expected) override;
    /// Parse the list `name = value` pairs, without SET.
    bool parse_only_internals;
    bool shorthand_syntax;
};

/// True if the input starts with an unambiguous SET statement prefix. Raw-text dialect parsers
/// (PromQL, polyglot) use this to decide between `ParserSetQuery` and their own grammar, because
/// the `SET <setting>` shorthand would otherwise swallow queries over a metric named `set`.
bool isCommittedToSetQuery(IParser::Pos pos);

/// Whether `text`, written as is as the value of `SET param_<name> = <text>`, is read back as `text`. A limit of 0 is no limit.
bool readsBackAsQueryParameterValue(std::string_view text, uint32_t max_parser_depth, uint32_t max_parser_backtracks);

}
