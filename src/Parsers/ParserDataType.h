#pragma once
#include <Parsers/IParserBase.h>


namespace DB
{

/// Whether an integer type with this name in upper case accepts the display width of MySQL `(N)` and the suffix
/// `SIGNED` or `UNSIGNED`, as in `INT(11) UNSIGNED`.
bool isIntegerTypeName(const String & type_name_upper);

/// Parses data type as ASTFunction
/// Examples: Int8, Array(Nullable(FixedString(16))), DOUBLE PRECISION, Nested(UInt32 CounterID, FixedString(2) UserAgentMajor)
class ParserDataType : public IParserBase
{
protected:
    [[nodiscard]] const char * getName() const override { return "data type"; }
    bool parseImpl(Pos & pos, ASTPtr & node, Expected & expected) override;
};

}

