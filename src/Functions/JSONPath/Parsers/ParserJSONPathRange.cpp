#include <Functions/JSONPath/ASTs/ASTJSONPathRange.h>
#include <Functions/JSONPath/Parsers/ParserJSONPathQuery.h>
#include <Functions/JSONPath/Parsers/ParserJSONPathRange.h>

#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ExpressionElementParsers.h>
#include <Parsers/CommonParsers.h>

namespace DB
{
namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
}
/**
 *
 * @param pos token iterator
 * @param node node of ASTJSONPathQuery
 * @param expected stuff for logging
 * @return was parse successful
 */
bool ParserJSONPathRange::parseImpl(Pos & pos, ASTPtr & node, Expected & expected)
{

    if (pos->type != TokenType::OpeningSquareBracket)
    {
        return false;
    }
    ++pos;

    auto range = make_intrusive<ASTJSONPathRange>();
    node = range;

    ParserNumber number_p;
    ASTPtr number_ptr;
    while (pos->type != TokenType::ClosingSquareBracket)
    {
        if (pos->type != TokenType::Number)
        {
            return false;
        }

        std::pair<UInt64, UInt64> range_indices;
        if (!number_p.parse(pos, number_ptr, expected))
        {
            return false;
        }
        range_indices.first = number_ptr->as<ASTLiteral>()->value.safeGet<UInt64>();

        if (pos->type == TokenType::Comma || pos->type == TokenType::ClosingSquareBracket)
        {
            /// Single index case
            range_indices.second = range_indices.first;
        }
        else if (pos->type == TokenType::BareWord)
        {
            if (!ParserKeyword(Keyword::TO).ignore(pos, expected))
            {
                return false;
            }
            if (!number_p.parse(pos, number_ptr, expected))
            {
                return false;
            }
            const Field & end_value = number_ptr->as<ASTLiteral>()->value;
            if (end_value.getType() == Field::Types::Int64 && end_value.safeGet<Int64>() < 0)
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "JSONPath array range end {} is negative", end_value.safeGet<Int64>());
            const UInt64 end = end_value.safeGet<UInt64>();
            if (range_indices.first >= end)
            {
                throw Exception(
                    ErrorCodes::BAD_ARGUMENTS,
                    "Start of range must be less than end of range, however {} >= {}",
                    range_indices.first,
                    end);
            }
            /// The end of `a to b` is exclusive
            range_indices.second = end - 1;
        }
        else
        {
            return false;
        }

        range->ranges.push_back(std::move(range_indices));
        if (pos->type != TokenType::ClosingSquareBracket)
        {
            ++pos;
        }
    }
    ++pos;

    /// We can't have both ranges and star present, so parse was successful <=> exactly 1 of these conditions is true
    return !range->ranges.empty() ^ range->is_star;
}

}
