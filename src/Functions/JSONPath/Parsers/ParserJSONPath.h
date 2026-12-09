#pragma once

#include <Core/Types.h>
#include <Parsers/IParserBase.h>

#include <optional>


namespace DB
{
/**
 * Entry parser for JSONPath
 */
class ParserJSONPath : public IParserBase
{
private:
    [[nodiscard]] const char * getName() const override { return "ParserJSONPath"; }
    bool parseImpl(Pos & pos, ASTPtr & node, Expected & expected) override;

public:
    explicit ParserJSONPath() = default;
};

/// Parses `path` as the SQL/JSON functions do and returns the names of its members when it is the root followed only
/// by member accesses (`$.a."b.c"['d']` gives `a`, `b.c`, `d`), otherwise `std::nullopt`. `parsed` is set to false
/// when `path` is not a JSONPath at all.
std::optional<Strings> tryParseJSONPathMemberNames(std::string_view path, UInt64 max_parser_depth, UInt64 max_parser_backtracks, bool * parsed = nullptr);

}
