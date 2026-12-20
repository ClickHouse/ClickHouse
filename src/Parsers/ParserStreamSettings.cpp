#include <Core/Field.h>

#include <limits>

#include <Common/IntervalKind.h>

#include <Parsers/ASTIdentifier_fwd.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTStreamSettings.h>
#include <Parsers/CommonParsers.h>
#include <Parsers/ExpressionElementParsers.h>
#include <Parsers/ExpressionListParsers.h>
#include <Parsers/ParserStreamSettings.h>
#include <Parsers/parseIntervalKind.h>

#include <base/arithmeticOverflow.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
}

namespace
{

/// Recursively parses a nested JSON-like object
///   {'key': int | {'key': int | {...}}, ...}
/// and flattens it into `flat` with dotted-path keys.
bool parseCursorObject(IParser::Pos & pos, Expected & expected, Map & flat, const String & path_prefix)
{
    ParserToken l_br(TokenType::OpeningCurlyBrace);
    ParserToken r_br(TokenType::ClosingCurlyBrace);
    ParserToken comma(TokenType::Comma);
    ParserToken colon(TokenType::Colon);
    ParserStringLiteral key_p;
    ParserUnsignedInteger value_p;

    if (!l_br.ignore(pos, expected))
        return false;

    bool first = true;
    while (!r_br.ignore(pos, expected))
    {
        if (!first && !comma.ignore(pos, expected))
            return false;
        first = false;

        ASTPtr key_ast;
        if (!key_p.parse(pos, key_ast, expected))
            return false;

        const String & key = key_ast->as<ASTLiteral>()->value.safeGet<String>();

        if (!colon.ignore(pos, expected))
            return false;

        const String new_path = path_prefix.empty() ? key : (path_prefix + "." + key);

        /// Peek at next token: `{` starts a nested object, integer is a leaf.
        if (pos->type == TokenType::OpeningCurlyBrace)
        {
            /// This helper recurses directly instead of going through IParserBase::parse,
            /// so the depth has to be accounted for here to keep `max_parser_depth` in effect.
            pos.increaseDepth();
            const bool parsed = parseCursorObject(pos, expected, flat, new_path);
            pos.decreaseDepth();
            if (!parsed)
                return false;
        }
        else
        {
            /// A value may be negative: a cursor has e.g. `block_offset` -1 for "no row of the block read yet",
            /// and a formatted cursor (in the query for a shard of a `Distributed` table) must be parsed back.
            ParserToken minus(TokenType::Minus);
            const bool negative = minus.ignore(pos, expected);

            ASTPtr val_ast;
            if (!value_p.parse(pos, val_ast, expected))
                return false;

            Field value = val_ast->as<ASTLiteral>()->value;
            if (negative)
            {
                const UInt64 magnitude = value.safeGet<UInt64>();
                constexpr UInt64 min_magnitude = static_cast<UInt64>(std::numeric_limits<Int64>::max()) + 1;
                if (magnitude > min_magnitude)
                    return false;
                /// The magnitude of `Int64::min` is not representable as a positive `Int64`.
                value = magnitude == min_magnitude ? std::numeric_limits<Int64>::min() : -static_cast<Int64>(magnitude);
            }

            flat.push_back(Tuple{new_path, value});
        }
    }

    return true;
}

std::optional<Map> parseCursorClause(IParser::Pos & pos, Expected & expected)
{
    Map flat;
    if (!parseCursorObject(pos, expected, flat, ""))
        return std::nullopt;
    return flat;
}

std::optional<WatermarkSettings> parseWatermarkClause(IParser::Pos & pos, Expected & expected)
{
    ParserKeyword s_for{Keyword::FOR};
    if (!s_for.ignore(pos, expected))
        return std::nullopt;

    ASTPtr column_ast;
    ParserIdentifier identifier_p;
    if (!identifier_p.parse(pos, column_ast, expected))
        return std::nullopt;

    ParserKeyword s_as{Keyword::AS};
    if (!s_as.ignore(pos, expected))
        return std::nullopt;

    ASTPtr expression_ast;
    ParserExpression expression_p;
    if (!expression_p.parse(pos, expression_ast, expected))
        return std::nullopt;

    WatermarkSettings watermark;
    watermark.time_attribute_column = getIdentifierName(column_ast);
    watermark.expression = std::move(expression_ast);

    ParserKeyword s_idle_timeout{Keyword::IDLE_TIMEOUT};
    if (s_idle_timeout.ignore(pos, expected))
    {
        if (!ParserKeyword{Keyword::INTERVAL}.ignore(pos, expected))
            return std::nullopt;

        ASTPtr num_intervals_ast;
        if (!ParserUnsignedInteger{}.parse(pos, num_intervals_ast, expected))
            return std::nullopt;

        IntervalKind interval_kind;
        if (!parseIntervalKind(pos, expected, interval_kind))
            return std::nullopt;

        const auto num_intervals = num_intervals_ast->as<ASTLiteral &>().value.safeGet<UInt64>();
        Int64 idle_timeout_ms = 0;
        if (num_intervals > static_cast<UInt64>(std::numeric_limits<Int64>::max())
            || common::mulOverflow(static_cast<Int64>(num_intervals), interval_kind.toAvgMilliseconds(), idle_timeout_ms))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Watermark idle timeout {} {} is out of `Int64` milliseconds range", num_intervals, interval_kind.toKeyword());
        watermark.idle_timeout = std::chrono::milliseconds(idle_timeout_ms);
    }

    return watermark;
}

bool parseWindowInterval(IParser::Pos & pos, Expected & expected, UInt64 & count, IntervalKind & kind)
{
    if (!ParserKeyword{Keyword::INTERVAL}.ignore(pos, expected))
        return false;

    ASTPtr count_ast;
    if (!ParserUnsignedInteger{}.parse(pos, count_ast, expected))
        return false;

    if (!parseIntervalKind(pos, expected, kind))
        return false;

    count = count_ast->as<ASTLiteral &>().value.safeGet<UInt64>();

    return true;
}

std::optional<WindowSettings> parseTumbleClause(IParser::Pos & pos, Expected & expected)
{
    WindowSettings window;
    if (!parseWindowInterval(pos, expected, window.size, window.size_kind))
        return std::nullopt;

    window.slide = window.size;
    window.slide_kind = window.size_kind;

    return window;
}

std::optional<WindowSettings> parseHopClause(IParser::Pos & pos, Expected & expected)
{
    WindowSettings window;
    if (!parseWindowInterval(pos, expected, window.size, window.size_kind))
        return std::nullopt;

    if (!ParserKeyword{Keyword::EVERY}.ignore(pos, expected))
        return std::nullopt;

    if (!parseWindowInterval(pos, expected, window.slide, window.slide_kind))
        return std::nullopt;

    return window;
}

}

bool ParserStreamSettings::parseImpl(Pos & pos, ASTPtr & node, Expected & expected)
{
    ParserKeyword s_bounded{Keyword::BOUNDED};
    ParserKeyword s_unordered{Keyword::UNORDERED};
    ParserKeyword s_cursor{Keyword::CURSOR};
    ParserKeyword s_tail{Keyword::TAIL};
    ParserKeyword s_watermark{Keyword::WATERMARK};
    ParserKeyword s_tumble{Keyword::TUMBLE};
    ParserKeyword s_hop{Keyword::HOP};

    auto stream_settings = make_intrusive<ASTStreamSettings>();

    if (s_bounded.ignore(pos, expected))
        stream_settings->setSubscribeForUpdates(false);

    if (s_unordered.ignore(pos, expected))
        stream_settings->setUnordered(true);

    if (s_cursor.ignore(pos, expected))
    {
        auto cursor = parseCursorClause(pos, expected);
        if (!cursor.has_value())
            return false;

        stream_settings->setCursor(buildCursorTree(cursor.value()));
    }
    else if (s_tail.ignore(pos, expected))
    {
        stream_settings->setTail(true);
    }

    if (s_watermark.ignore(pos, expected))
    {
        auto watermark = parseWatermarkClause(pos, expected);
        if (!watermark.has_value())
            return false;

        stream_settings->setWatermark(std::make_shared<WatermarkSettings>(std::move(watermark.value())));
    }

    if (s_tumble.ignore(pos, expected))
    {
        auto window = parseTumbleClause(pos, expected);
        if (!window.has_value())
            return false;

        stream_settings->setWindow(std::make_shared<WindowSettings>(window.value()));
    }
    else if (s_hop.ignore(pos, expected))
    {
        auto window = parseHopClause(pos, expected);
        if (!window.has_value())
            return false;

        stream_settings->setWindow(std::make_shared<WindowSettings>(window.value()));
    }

    node = std::move(stream_settings);

    return true;
}

}
