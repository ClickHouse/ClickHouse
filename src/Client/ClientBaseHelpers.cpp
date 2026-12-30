#include <Client/ClientBaseHelpers.h>

#include <Common/DateLUT.h>
#include <Common/DateLUTImpl.h>
#include <Common/LocalDate.h>
#include <Parsers/Lexer.h>
#include <Parsers/ParserQuery.h>
#include <Parsers/parseQuery.h>
#include <Parsers/ASTInsertQuery.h>
#include <Common/StringUtils.h>
#include <Common/UTF8Helpers.h>
#include <Core/Settings.h>
#include <IO/ReadBufferFromMemory.h>
#include <IO/ReadHelpers.h>
#include <Interpreters/Context.h>
#include <Processors/Formats/Impl/ValuesBlockInputFormat.h>
#include <base/find_symbols.h>
#include <Poco/String.h>
#include <boost/program_options/options_description.hpp>
#include <algorithm>
#include <cctype>
#include <sstream>
#include <string_view>
#include <unordered_set>
#include <vector>


namespace DB
{

namespace Setting
{
    extern const SettingsBool implicit_select;
    extern const SettingsUInt64 max_parser_depth;
    extern const SettingsUInt64 max_parser_backtracks;
}

Settings networkCompressionSettings(const Settings & settings)
{
    static constexpr std::string_view compression_setting_names[]
        = {"network_compression_method", "network_zstd_compression_level", "allow_suspicious_codecs", "allow_experimental_codecs"};

    /// The server re-derives the settings that `compatibility` changed, and a profile may pin them as
    /// read-only, so an explicitly serialized compatibility-derived value would make the helper query fail
    /// where an ordinary query succeeds. Drop them first, exactly as ordinary queries do, to tell an
    /// explicit override apart from a derived value.
    const Settings * source = &settings;
    Settings settings_without_compat;
    if (settings.hasSettingsChangedByCompatibility())
    {
        settings_without_compat = settings;
        settings_without_compat.resetSettingsChangedByCompatibility();
        source = &settings_without_compat;
    }

    Settings result;

    /// `compatibility` itself is an explicit user setting; forward it so the server applies it to the
    /// helper query the same way it does to an ordinary query of this session. Setting it re-derives its
    /// effects inside `result`, so the network settings it changed get their derived values back.
    if (source->isChanged("compatibility"))
        result.set("compatibility", source->get("compatibility"));

    /// An explicit override wins over a derived value; `set` also stops tracking the setting as
    /// compatibility-derived, so it survives the demotion below and is serialized to the server
    /// (the server cannot re-derive an explicit override).
    for (std::string_view name : compression_setting_names)
        if (source->isChanged(name))
            result.set(name, source->get(name));

    /// The derived values must select the client-side network codec in `Connection::sendQuery`, but they
    /// must not be serialized as explicit changes. Keep the values, clear the `changed` flags.
    result.markSettingsChangedByCompatibilityAsUnchanged();

    /// Force ClickHouse SQL unconditionally, and after the demotion above so that the override stays
    /// `changed` and is therefore serialized: dropping the session `dialect` is not enough, because the
    /// server takes the parser from the effective `dialect` of the authenticated user, which a profile
    /// may itself default to Kusto or PromQL. The same override, for the same reason, is applied to
    /// secondary queries by the interserver senders (`MultiplexedConnections`, `HedgedConnections`,
    /// `RemoteInserter`). Sending the value a user already has is a no-op for setting constraints, so
    /// this does not trip a profile that pins `dialect` as read-only to `clickhouse`.
    result.set("dialect", String("clickhouse"));

    return result;
}

/// Should we celebrate a bit?
bool isNewYearMode()
{
    time_t current_time = time(nullptr);

    /// It's bad to be intrusive.
    if (current_time % 3 != 0)
        return false;

    LocalDate now(current_time);
    return (now.month() == 12 && now.day() >= 20) || (now.month() == 1 && now.day() <= 5);
}

bool isChineseNewYearMode(const String & local_tz)
{
    /// Days of Dec. 20 in Chinese calendar starting from year 2019 to year 2105
    static constexpr UInt16 chineseNewYearIndicators[]
        = {18275, 18659, 19014, 19368, 19752, 20107, 20491, 20845, 21199, 21583, 21937, 22292, 22676, 23030, 23414, 23768, 24122, 24506,
            24860, 25215, 25599, 25954, 26308, 26692, 27046, 27430, 27784, 28138, 28522, 28877, 29232, 29616, 29970, 30354, 30708, 31062,
            31446, 31800, 32155, 32539, 32894, 33248, 33632, 33986, 34369, 34724, 35078, 35462, 35817, 36171, 36555, 36909, 37293, 37647,
            38002, 38386, 38740, 39095, 39479, 39833, 40187, 40571, 40925, 41309, 41664, 42018, 42402, 42757, 43111, 43495, 43849, 44233,
            44587, 44942, 45326, 45680, 46035, 46418, 46772, 47126, 47510, 47865, 48249, 48604, 48958, 49342};

    /// All time zone names are acquired from https://www.iana.org/time-zones
    static constexpr const char * chineseNewYearTimeZoneIndicators[] = {
        /// Time zones celebrating Chinese new year.
        "Asia/Shanghai",
        "Asia/Chongqing",
        "Asia/Harbin",
        "Asia/Urumqi",
        "Asia/Hong_Kong",
        "Asia/Chungking",
        "Asia/Macao",
        "Asia/Macau",
        "Asia/Taipei",
        "Asia/Singapore",

        /// Time zones celebrating Chinese new year but with different festival names. Let's not print the message for now.
        // "Asia/Brunei",
        // "Asia/Ho_Chi_Minh",
        // "Asia/Hovd",
        // "Asia/Jakarta",
        // "Asia/Jayapura",
        // "Asia/Kashgar",
        // "Asia/Kuala_Lumpur",
        // "Asia/Kuching",
        // "Asia/Makassar",
        // "Asia/Pontianak",
        // "Asia/Pyongyang",
        // "Asia/Saigon",
        // "Asia/Seoul",
        // "Asia/Ujung_Pandang",
        // "Asia/Ulaanbaatar",
        // "Asia/Ulan_Bator",
    };
    static constexpr size_t M = sizeof(chineseNewYearTimeZoneIndicators) / sizeof(chineseNewYearTimeZoneIndicators[0]);

    time_t current_time = time(nullptr);

    if (chineseNewYearTimeZoneIndicators + M
        == std::find_if(chineseNewYearTimeZoneIndicators, chineseNewYearTimeZoneIndicators + M, [&local_tz](const char * tz)
                        {
                            return tz == local_tz;
                        }))
        return false;

    /// It's bad to be intrusive.
    if (current_time % 3 != 0)
        return false;

    auto days = DateLUT::instance().toDayNum(current_time).toUnderType();
    for (auto d : chineseNewYearIndicators)
    {
        /// Let's celebrate until Lantern Festival
        if (d <= days && d + 25 >= days)
            return true;
        if (d > days)
            return false;
    }
    return false;
}

std::string getChineseZodiac()
{
    time_t current_time = time(nullptr);
    int year = DateLUT::instance().toYear(current_time);

    // Traditional Chinese Zodiac
    static constexpr const char * zodiacs[12] = {
        "鼠", "牛", "虎", "兔", "龙", "蛇",
        "马", "羊", "猴", "鸡", "狗", "猪"
    };

    //2020 is Rat
    int offset = (year - 2020) % 12;
    if (offset < 0)
        offset += 12;

    return zodiacs[offset];
}

bool isCloudEndpoint(const std::string & host)
{
    return endsWith(host, ".clickhouse.cloud") || endsWith(host, ".clickhouse-staging.com") || endsWith(host, ".clickhouse-dev.com");
}

/// Colors a whole interactive client command (e.g. `\jobs`) with one color, so it is not split by
/// the SQL highlighter's error color. Returns false when the input is not exactly one such command
/// (allowing leading whitespace, a trailing `;` and nothing after it), leaving it to the SQL path.
bool highlightClientCommand(
    const String & query, std::vector<LineEditor::Color> & colors, std::span<const std::string_view> command_names)
{
    size_t command_begin = 0;
    while (command_begin < query.size() && isWhitespaceASCII(query[command_begin]))
        ++command_begin;

    for (const auto command : command_names)
    {
        if (command_begin + command.size() > query.size()
            || !equalsCaseInsensitive(std::string_view(query).substr(command_begin, command.size()), command))
            continue;

        const size_t command_end = command_begin + command.size();
        if (command_end < query.size() && !isWhitespaceASCII(query[command_end]) && query[command_end] != ';')
            continue;
        if (command_end < query.size() && query[command_end] == ';'
            && std::ranges::any_of(query.begin() + command_end, query.end(), [](char c) { return c != ';' && !isWhitespaceASCII(c); }))
            continue;

        const auto command_color = LineEditor::bold(LineEditor::Color::Default);
        std::fill(colors.begin() + command_begin, colors.begin() + command_end, command_color);
        return true;
    }

    return false;
}

/// Like `UTF8::seqLength`, but a malformed sequence covers only the continuation bytes that follow it, up to `end`.
static size_t codePointLength(const char * pos, const char * end)
{
    const size_t max_length = std::min<size_t>(UTF8::seqLength(*pos), end - pos);
    size_t length = 1;
    while (length < max_length && UTF8::isContinuationOctet(pos[length]))
        ++length;
    return length;
}

/// The number of code points (as partitioned by `codePointLength`) that start before `pos`.
static size_t countCodePointsBefore(const String & query, const char * pos)
{
    const char * const end = query.data() + query.size();
    size_t code_points = 0;
    const char * current = query.data();
    while (current < pos)
    {
        current += codePointLength(current, end);
        ++code_points;
    }
    return code_points;
}

/// Lexer-based highlighting. Unlike the parser-based path, it never fails: it just tokenizes the input
/// and colors each token by its kind. It is used as a fallback for input that the parser cannot parse,
/// most importantly the query fragments that appear throughout the documentation (e.g. `f(x)` or
/// `ENGINE = MergeTree`). The token kinds and colors mirror the Web UI (`programs/server/play.html`).
static void highlightWithLexer(const String & query, std::vector<LineEditor::Color> & colors)
{

    /// SQL keywords recognized for highlighting. The lexer reports them as `BareWord`, so they are
    /// disambiguated from identifiers here. Ported verbatim from `programs/server/play.html`.
    static const std::unordered_set<std::string_view> keywords = {
#include <Client/SQLKeywordsForHighlighting.inc>
    };

    const char * const begin = query.data();
    const char * const end = begin + query.size();

    /// Tokenize the whole input first so that a `BareWord` can peek at the following token to tell a
    /// function call (`name(`) from a plain identifier — exactly as the line editor and the Web UI do.
    std::vector<Token> tokens;
    Lexer lexer(begin, end);
    while (true)
    {
        Token token = lexer.nextToken();
        tokens.push_back(token);
        if (token.isEnd() || token.isError())
            break;
    }

    size_t code_point_pos = 0;
    const char * char_pos = begin;
    for (size_t i = 0; i < tokens.size(); ++i)
    {
        const Token & token = tokens[i];
        if (token.isEnd())
            break;

        LineEditor::Color color = LineEditor::Color::Default;
        switch (token.type)
        {
            case TokenType::Comment: color = LineEditor::Color::Gray; break;
            case TokenType::Number: color = LineEditor::rgb666(0, 4, 0); break;
            case TokenType::StringLiteral:
            case TokenType::HereDoc: color = LineEditor::Color::Green; break;
            case TokenType::QuotedIdentifier: color = LineEditor::rgb666(0, 4, 4); break;
            case TokenType::BareWord: {
                String upper(token.begin, token.end);
                std::transform(
                    upper.begin(), upper.end(), upper.begin(), [](char c) { return std::toupper(static_cast<unsigned char>(c)); });
                if (keywords.contains(upper))
                    color = LineEditor::bold(LineEditor::Color::Default);
                else
                {
                    /// A bare word immediately followed by `(` is a function; otherwise an identifier.
                    color = LineEditor::Color::Cyan;
                    for (size_t j = i + 1; j < tokens.size(); ++j)
                    {
                        if (tokens[j].type == TokenType::Whitespace || tokens[j].type == TokenType::Comment)
                            continue;
                        if (tokens[j].type == TokenType::OpeningRoundBracket)
                            color = LineEditor::Color::Brown;
                        break;
                    }
                }
                break;
            }
            default:
                if (token.isError())
                    color = LineEditor::Color::Red;
                /// Operators, brackets and punctuation keep the default color.
                break;
        }

        /// Map the token's byte range to code-point positions in `colors`.
        while (char_pos < token.begin && code_point_pos < colors.size())
        {
            ++code_point_pos;
            char_pos += codePointLength(char_pos, end);
        }
        while (char_pos < token.end && code_point_pos < colors.size())
        {
            colors[code_point_pos] = color;
            ++code_point_pos;
            char_pos += codePointLength(char_pos, end);
        }
    }
}

void highlight(const String & query, std::vector<LineEditor::Color> & colors, const Context & context, int cursor_position, bool rainbow_parentheses, bool * last_is_delimiter, bool lexer_fallback)
{

    /// The `colors` array maps to a Unicode code point position in a string into a color.
    /// A color is set for every position individually (not for a range).

    /// Empty input.
    if (colors.empty())
        return;

    /// The colors should be legible (and look gorgeous) in both dark and light themes.
    /// When modifying this, check it in both themes.

    static const std::unordered_map<Highlight, LineEditor::Color> type_to_color =
    {
        {Highlight::keyword, LineEditor::bold(LineEditor::Color::Default)},
        {Highlight::identifier, LineEditor::Color::Cyan},
        {Highlight::function, LineEditor::Color::Brown},
        {Highlight::alias, LineEditor::rgb666(0, 4, 4)},
        {Highlight::substitution, LineEditor::Color::Magenta},
        {Highlight::number, LineEditor::rgb666(0, 4, 0)},
        {Highlight::string, LineEditor::Color::Green},
        {Highlight::string_escape, LineEditor::bold(LineEditor::Color::LightGray)},
        {Highlight::string_metacharacter, LineEditor::bold(LineEditor::Color::BrightMagenta)},
    };

    /// We set reasonably small limits for size/depth, because we don't want the CLI to be slow.
    /// While syntax highlighting is unneeded for long queries, which the user couldn't read anyway.

    const char * begin = query.data();
    const char * end = begin + query.size();
    Tokens tokens(begin, end, 10000, true);
    IParser::Pos token_iterator(
        tokens,
        static_cast<uint32_t>(context.getSettingsRef()[Setting::max_parser_depth]),
        static_cast<uint32_t>(context.getSettingsRef()[Setting::max_parser_backtracks])
    );
    Expected expected;
    expected.enable_highlighting = true;

    /// We don't do highlighting for foreign dialects, such as Kusto.
    /// Only normal ClickHouse SQL queries are highlighted.

    ParserQuery parser(end, false, context.getSettingsRef()[Setting::implicit_select]);
    ASTPtr ast;
    bool parse_res = false;

    try
    {
        while (!token_iterator->isEnd())
        {
            parse_res = parser.parse(token_iterator, ast, expected);
            if (!parse_res)
                break;

            if (!token_iterator->isEnd() && token_iterator->type != TokenType::Semicolon)
            {
                parse_res = false;
                break;
            }

            while (token_iterator->type == TokenType::Semicolon)
                ++token_iterator;
        }
    }
    catch (...)
    {
        /// The parser failed; fall back to lexer-based highlighting if requested, otherwise skip it.
        /// It is ok to ignore unknown exceptions here.
        if (lexer_fallback)
            highlightWithLexer(query, colors);
        return;
    }

    /// The input could not be parsed as one or more complete queries (common for documentation snippets,
    /// which are query fragments). Use lexer-based highlighting instead of the partial parser highlights.
    if (lexer_fallback && !parse_res)
    {
        highlightWithLexer(query, colors);
        return;
    }

    /// Also if the cursor is at an identifier or alias, highlight all identifiers and aliases with the same name
    const char * cursor_char_position = cursor_position >= 0
        ? begin + UTF8::computeBytesBeforeCodePoint(reinterpret_cast<const UInt8 *>(begin), query.size(), cursor_position)
        : end;
    const HighlightedRange * highlight_matching_identifiers = nullptr;

    /// Expand string_like/string_regexp into character-level sub-ranges
    /// (string, string_escape, string_metacharacter).
    const auto expanded = expandHighlights(expected.highlights);

    /// We have to map from byte positions to Unicode positions.
    size_t code_point_pos = 0;
    const char * char_pos = begin;
    for (const auto & range : expanded)
    {
        auto it = type_to_color.find(range.highlight);
        if (it != type_to_color.end())
        {
            while (char_pos < range.begin)
            {
                ++code_point_pos;
                char_pos += codePointLength(char_pos, end);
            }

            if (!highlight_matching_identifiers
                && range.begin <= cursor_char_position && cursor_char_position < range.end
                && (range.highlight == Highlight::identifier || range.highlight == Highlight::alias))
            {
                highlight_matching_identifiers = &range;
            }

            /// Highlight digit groups inside numbers
            bool is_regular_number = (range.highlight == Highlight::number);
            bool is_regular_number_finished = false;
            std::optional<size_t> regular_number_before_decimal_code_point_first;
            std::optional<size_t> regular_number_before_decimal_code_point_last;

            while (char_pos < range.end)
            {
                colors[code_point_pos] = it->second;

                if (is_regular_number)
                {
                    if (*char_pos == '-')
                    {
                        /// Skip
                    }
                    else if (isNumericASCII(*char_pos))
                    {
                        if (!is_regular_number_finished)
                        {
                            if (!regular_number_before_decimal_code_point_first)
                                regular_number_before_decimal_code_point_first = code_point_pos;
                            regular_number_before_decimal_code_point_last = code_point_pos;
                        }
                    }
                    else if (*char_pos == '.')
                    {
                        /// We are highlighting only before the decimal point
                        is_regular_number_finished = true;
                    }
                    else
                    {
                        /// Unexpected, like already pre-formatted numbers, e.g., 1_000, or exponential notation or hex/bin
                        /// Do not highlight.
                        is_regular_number = false;
                    }
                }

                ++code_point_pos;
                char_pos += codePointLength(char_pos, end);
            }

            /// Highlight digit groups inside numbers
            if (is_regular_number
                && regular_number_before_decimal_code_point_first
                && regular_number_before_decimal_code_point_last)
            {
                size_t number_length = 1 + *regular_number_before_decimal_code_point_last - *regular_number_before_decimal_code_point_first;
                if (number_length >= 5)
                {
                    for (int64_t offset = number_length - 4; offset >= 0; offset -= 3)
                    {
                        size_t number_code_point_pos = *regular_number_before_decimal_code_point_first + offset;
                        colors[number_code_point_pos] = LineEditor::underline(colors[number_code_point_pos]);
                    }
                }
            }
        }
    }

    if (highlight_matching_identifiers)
    {
        const char * identifiers_char_pos = begin;
        size_t identifiers_code_point_pos = 0;
        for (const auto & range : expanded)
        {
            if ((range.highlight == Highlight::identifier || range.highlight == Highlight::alias)
                && std::string_view(range.begin, range.end) == std::string_view(highlight_matching_identifiers->begin, highlight_matching_identifiers->end))
            {
                while (identifiers_char_pos < range.begin)
                {
                    ++identifiers_code_point_pos;
                    identifiers_char_pos += codePointLength(identifiers_char_pos, end);
                }

                while (identifiers_char_pos < range.end)
                {
                    colors[identifiers_code_point_pos] = LineEditor::underline(colors[identifiers_code_point_pos]);
                    ++identifiers_code_point_pos;
                    identifiers_char_pos += codePointLength(identifiers_char_pos, end);
                }
            }
        }
    }

    // Pride flag colors.
    static const std::array<LineEditor::Color, 8> default_colormap =
    {
        LineEditor::rgb666(4, 2, 3), // Soft pink
        LineEditor::rgb666(4, 1, 1), // Red
        LineEditor::rgb666(4, 3, 1), // Gold-orange
        LineEditor::rgb666(4, 4, 1), // Yellow
        LineEditor::rgb666(1, 4, 1), // Green
        LineEditor::rgb666(1, 4, 4), // Teal
        LineEditor::rgb666(2, 1, 4), // Indigo
        LineEditor::rgb666(4, 1, 4)  // Violet
    };

    static const std::unordered_map<LineEditor::Color, LineEditor::Color> bright_colormap =
    {
        {LineEditor::rgb666(4, 2, 3), LineEditor::rgb666(5, 3, 4)}, // Soft pink
        {LineEditor::rgb666(4, 1, 1), LineEditor::rgb666(5, 2, 2)}, // Red
        {LineEditor::rgb666(4, 3, 1), LineEditor::rgb666(5, 4, 2)}, // Gold-orange
        {LineEditor::rgb666(4, 4, 1), LineEditor::rgb666(5, 5, 2)}, // Yellow
        {LineEditor::rgb666(1, 4, 1), LineEditor::rgb666(2, 5, 2)}, // Green
        {LineEditor::rgb666(1, 4, 4), LineEditor::rgb666(2, 5, 5)}, // Teal
        {LineEditor::rgb666(2, 1, 4), LineEditor::rgb666(3, 2, 5)}, // Indigo
        {LineEditor::rgb666(4, 1, 4), LineEditor::rgb666(5, 2, 5)}  // Violet
    };

    size_t current_color = 0;
    std::vector<LineEditor::Color> color_stack;
    std::vector<Token> brace_stack;
    std::optional<std::tuple<size_t, size_t>> active_matching_brace;

    IParser::Pos highlight_token_iterator(
        tokens,
        static_cast<uint32_t>(context.getSettingsRef()[Setting::max_parser_depth]),
        static_cast<uint32_t>(context.getSettingsRef()[Setting::max_parser_backtracks]));

    try
    {
        while (!highlight_token_iterator->isEnd())
        {
            if (highlight_token_iterator->isError())
                break;

            if (highlight_token_iterator->type == TokenType::OpeningRoundBracket)
            {
                /// On opening round bracket, remember the color we use for it.
                /// Use color zero if rainbow parentheses disabled.
                brace_stack.push_back(*highlight_token_iterator);
                auto color = default_colormap[current_color % default_colormap.size()];
                if (!rainbow_parentheses)
                    color = default_colormap[0];
                color_stack.push_back(color);
                current_color++;

                ++highlight_token_iterator;
                continue;
            }

            if (highlight_token_iterator->type == TokenType::ClosingRoundBracket)
            {
                /// Closing round bracket should match the last opening round bracket.
                /// If there is no opening round bracket, advance.
                if (color_stack.empty() || brace_stack.empty())
                {
                    ++highlight_token_iterator;
                    continue;
                }

                /// Highlight the closing round bracket.
                auto highlight_pos = countCodePointsBefore(query, highlight_token_iterator->begin);
                if (highlight_pos < colors.size())
                    colors[highlight_pos] = color_stack.back();

                /// Highlight the matching opening round bracket.
                auto matching_brace_pos = countCodePointsBefore(query, brace_stack.back().begin);
                if (matching_brace_pos < colors.size())
                    colors[matching_brace_pos] = color_stack.back();

                /// Check if cursor is on the current or matching round brace.
                auto mapped_cursor_position = static_cast<uint64_t>(cursor_position);

                auto cursor_on_current_brace = mapped_cursor_position == highlight_pos;
                auto cursor_on_matching_brace = mapped_cursor_position == matching_brace_pos;

                if (cursor_position < 0 || (cursor_on_current_brace || cursor_on_matching_brace))
                {
                    ++highlight_token_iterator;
                    color_stack.pop_back();
                    brace_stack.pop_back();
                    continue;
                }

                /// If the cursor is on one of the round braces,
                /// highlight both the opening and closing round braces with a brighter color.
                /// Use color zero if rainbow parentheses disabled.
                auto bright_color = bright_colormap.at(color_stack.back());
                if (!rainbow_parentheses)
                    bright_color = bright_colormap.at(default_colormap[0]);
                colors[highlight_pos] = bright_color;
                colors[matching_brace_pos] = bright_color;
                active_matching_brace = std::make_tuple(highlight_pos, matching_brace_pos);

                /// Remove the last opening round brace from the stack and advance.
                color_stack.pop_back();
                brace_stack.pop_back();
                ++highlight_token_iterator;
                continue;
            }

            ++highlight_token_iterator;

            while (highlight_token_iterator->type == TokenType::Semicolon)
                ++highlight_token_iterator;
        }
    }
    catch (...)
    {
        /// Skip highlighting in the case of exceptions during parsing.
        /// It is ok to ignore unknown exceptions here.
        return;
    }

    Token last_token = token_iterator.max();
    /// Raw data in INSERT queries, which is not necessarily tokenized.
    const char * insert_data = ast ? getInsertData(ast) : nullptr;

    /// Highlight the last error in red. If the parser failed or the lexer found an invalid token,
    /// or if it didn't parse all the data (except, the data for INSERT query, which is legitimately unparsed)
    if ((!parse_res || last_token.isError())
        && !(insert_data && expected.max_parsed_pos >= insert_data)
        && expected.max_parsed_pos >= char_pos)
    {
        code_point_pos += countCodePointsBefore(query, expected.max_parsed_pos) - countCodePointsBefore(query, char_pos);

        if (code_point_pos >= colors.size())
            code_point_pos = colors.size() - 1;

        colors[code_point_pos] = LineEditor::Color::BrightRed;

        if (active_matching_brace)
        {
            const auto & [highlight_pos, matching_brace_pos] = *active_matching_brace;

            // highlight_pos and matching_brace_pos are already code points
            /// If the cursor is on one of the round brackets marked as an error,
            /// highlight both with a brighter color.
            if (code_point_pos == matching_brace_pos || code_point_pos == highlight_pos)
            {
                colors[matching_brace_pos] = LineEditor::rgb666(5, 0, 1);
                colors[highlight_pos] = LineEditor::rgb666(5, 0, 1);
            }
        }
    }

    /// This is a callback for the client/local app to better find query end. Note: this is a kludge, remove it.
    if (!last_is_delimiter)
        return;
    if (last_token.type == TokenType::Semicolon || last_token.type == TokenType::VerticalDelimiter
        || query.ends_with(';') || query.ends_with("\\G"))  /// This is for raw data in INSERT queries, which is not necessarily tokenized.
    {
        *last_is_delimiter = true;
    }
    else if (last_token.type != TokenType::Whitespace)
    {
        *last_is_delimiter = false;
    }
}

String highlighted(const String & query, const Context & context, bool rainbow_parentheses, bool lexer_fallback)
{
    const size_t num_code_points = countCodePointsBefore(query, query.data() + query.size());

    std::vector<LineEditor::Color> colors(num_code_points, LineEditor::Color::Default);
    highlight(query, colors, context, 0, rainbow_parentheses, nullptr, lexer_fallback);

    String res;
    size_t query_size = query.size();
    res.reserve(query_size * 2);

    size_t byte_pos = 0;
    size_t code_point_pos = 0;
    LineEditor::Color prev_color = LineEditor::Color::Default;
    while (byte_pos < query_size)
    {
        auto curr_color = colors[code_point_pos];
        if (curr_color != prev_color)
        {
            res += LineEditor::colorSequence(curr_color);
            prev_color = curr_color;
        }
        size_t code_point_length = codePointLength(query.data() + byte_pos, query.data() + query_size);
        res.append(query.data() + byte_pos, code_point_length);
        byte_pos += code_point_length;
        ++code_point_pos;
    }
    if (LineEditor::Color::Default != prev_color)
        res += LineEditor::colorSequence(LineEditor::Color::Default);

    return res;
}

void skipSpacesAndComments(const char*& pos, const char* end, std::function<void(std::string_view)> comment_callback)
{
    do
    {
        /// skip spaces to avoid throw exception after last query
        while (pos != end && std::isspace(*pos))
            ++pos;

        const char * comment_begin = pos;
        /// for skip comment after the last query and to not throw exception
        if (end - pos > 2 && *pos == '-' && *(pos + 1) == '-')
        {
            pos += 2;
            /// skip until the end of the line
            while (pos != end && *pos != '\n')
                ++pos;
            if (comment_callback)
                comment_callback(std::string_view(comment_begin, pos - comment_begin));
        }
        /// need to parse next sql
        else
            break;
    } while (pos != end);
}

const char * findEndOfInlineInsertData(const ASTInsertQuery & insert_ast, const char * all_queries_end)
{
    if (insert_ast.format == "Values")
    {
        // Invoke the VALUES format parser to skip the inserted data.
        // Skip SQL comments too (as ValuesBlockInputFormat::read does), not just
        // whitespace: a trailing comment after the last row would otherwise be scanned
        // as row data past the terminating ';', swallowing the following queries.
        ReadBufferFromMemory data_in(insert_ast.data, all_queries_end - insert_ast.data);
        skipBOMIfExists(data_in);
        do
        {
            skipWhitespaceAndSQLComments(data_in);
            if (data_in.eof() || *data_in.position() == ';')
                break;
        }
        while (ValuesBlockInputFormat::skipToNextRow(&data_in, 1, 0));
        return insert_ast.data + data_in.count();
    }

    // Handling of generic formats
    auto pos_newline = std::string_view(insert_ast.data, all_queries_end - insert_ast.data).find("\n\n");
    if (pos_newline != std::string_view::npos)
        return insert_ast.data + pos_newline;
    return all_queries_end;
}

String formatQuery(String query)
{
    const unsigned max_parser_depth = DBMS_DEFAULT_MAX_PARSER_DEPTH;
    const unsigned max_parser_backtracks = DBMS_DEFAULT_MAX_PARSER_BACKTRACKS;

    ParserQuery parser(query.data() + query.size(), /*allow_settings_after_format_in_insert_=*/ false, /*implicit_select_=*/ false);

    String res;
    res.reserve(query.size());

    auto comments_callback = [&](std::string_view comment)
    {
        res += comment;
        res += '\n';
    };

    const char * begin = query.data();
    const char * pos = begin;
    const char * end = begin + query.size();

    skipSpacesAndComments(pos, end, comments_callback);

    size_t queries = 0;
    while (pos < end)
    {
        const char * query_start = pos;
        const ASTPtr ast = parseQueryAndMovePosition(parser, pos, end, "query in editor", /*allow_multi_statements=*/ true, /*max_query_size=*/ 0, max_parser_depth, max_parser_backtracks);

        std::string_view insert_query_payload;
        if (auto * insert_ast = ast->as<ASTInsertQuery>(); insert_ast && insert_ast->data)
        {
            if (Poco::toLower(insert_ast->format) == "values")
            {
                /// Reset format to default to have `INSERT INTO table VALUES` instead of `INSERT INTO table VALUES FORMAT Values`
                insert_ast->format.clear();

                /// We assume that data ends with a newline character (same as in other places)
                const char * this_query_end = find_first_symbols<'\n'>(insert_ast->data, end);
                insert_ast->end = this_query_end;
                pos = this_query_end;

                /// Remove semicolon from the INSERT query payload, since it will be added explicitly below
                if (*insert_ast->end == '\n')
                {
                    while (insert_ast->end > insert_ast->data && std::isspace(*insert_ast->end))
                        --insert_ast->end;
                }
            }
            else
                pos = insert_ast->end;

            /// No need to use getReadBufferFromASTInsertQuery() here, since it does extra things that we do not need here (i.e. handle INFILE)
            insert_query_payload = std::string_view(insert_ast->data, insert_ast->end);
        }

        bool multiline_query = std::string_view(query_start, pos).contains('\n');
        if (multiline_query)
            res += ast->formatWithSecretsMultiLine();
        else
            res += ast->formatWithSecretsOneLine();

        if (!insert_query_payload.empty())
        {
            res += ' ';
            res += insert_query_payload;
        }

        bool need_query_delimiter = pos != end || queries > 0;
        if (need_query_delimiter)
        {
            res += ';';
            res += '\n';
        }

        ++queries;
        skipSpacesAndComments(pos, end, comments_callback);
    }

    return res;
}

String printToString(const std::function<void(std::ostream &)> & print)
{
    std::ostringstream stream; // STYLE_CHECK_ALLOW_STD_STRING_STREAM
    print(stream);
    return stream.str();
}

String formatOptionsDescription(const boost::program_options::options_description & description)
{
    return printToString([&](std::ostream & stream) { stream << description; });
}

}
