#include <Columns/IColumn.h>
#include <Formats/FormatSettings.h>
#include <Formats/PrettyFormatHelpers.h>
#include <IO/WriteBuffer.h>
#include <IO/WriteBufferSanitizingTerminalOutput.h>
#include <IO/WriteHelpers.h>
#include <Processors/Chunk.h>
#include <Common/formatReadable.h>
#include <Common/UTF8Helpers.h>

#include <string_view>


static constexpr const char * GRAY_COLOR = "\033[90m";
static constexpr const char * RED_COLOR = "\033[31m";
static constexpr const char * UNDERSCORE = "\033[4m";
static constexpr const char * RESET_COLOR = "\033[0m";
static constexpr const char * JSON_KEY_COLOR = "\033[36m"; /// cyan
static constexpr const char * JSON_STRING_COLOR = "\033[32m"; /// green

namespace DB
{

void writeReadableNumberTip(WriteBuffer & out, const IColumn & column, size_t row, const FormatSettings & settings, bool color, size_t max_width)
{
    if (column.isNullAt(row))
        return;

    auto value = column.getFloat64(row);
    auto abs_value = abs(value);
    auto threshold = settings.pretty.single_large_number_tip_threshold;

    if (threshold && isFinite(value) && abs_value > static_cast<double>(threshold)
        /// Most (~99.5%) of 64-bit hash values are in this range, and it is not necessarily to highlight them:
        && !(abs_value > 1e17 && abs_value < 1.844675e19))
    {
        std::string output = formatReadableQuantity(value, 2);
        size_t tip_width = output.size() + 4;

        if (tip_width <= max_width)
        {
            if (color)
                writeCString(GRAY_COLOR, out);
            writeCString(" -- ", out);
            writeString(output, out);
            if (color)
                writeCString(RESET_COLOR, out);
        }
    }
}


String highlightDigitGroups(String source)
{
    if (source.size() <= 4)
        return source;

    bool is_regular_number = true;
    size_t num_digits_before_decimal = 0;
    for (auto c : source)
    {
        if (c == '-' || c == ' ')
            continue;
        if (c == '.')
            break;
        if (c >= '0' && c <= '9')
        {
            ++num_digits_before_decimal;
        }
        else
        {
            is_regular_number = false;
            break;
        }
    }

    if (!is_regular_number || num_digits_before_decimal <= 4)
        return source;

    String result;
    size_t size = source.size();
    result.reserve(2 * size);

    bool before_decimal = true;
    size_t digit_num = 0;
    for (size_t i = 0; i < size; ++i)
    {
        auto c = source[i];
        if (before_decimal && c >= '0' && c <= '9')
        {
            ++digit_num;
            size_t offset = num_digits_before_decimal - digit_num;
            if (offset && offset % 3 == 0)
            {
                result += UNDERSCORE;
                result += c;
                result += RESET_COLOR;
            }
            else
            {
                result += c;
            }
        }
        else if (c == '.')
        {
            before_decimal = false;
            result += c;
        }
        else
        {
            result += c;
        }
    }

    return result;
}


namespace
{

/// The Unicode "Control Picture" of the line feed, U+240A.
constexpr std::string_view line_feed_picture = "\xE2\x90\x8A";

/// The position where the trailing whitespace of `source` starts, or `source.size()` if there is none.
size_t trailingWhitespaceStart(const String & source)
{
    const char * last_significant = find_last_not_symbols_or_null<' ', '\t', '\n', '\r', '\f', '\v'>(source.data(), source.data() + source.size());
    return last_significant ? last_significant + 1 - source.data() : 0;
}

}


String replaceControlCharactersWithPictures(String source, bool highlight_trailing_whitespace, bool replace_line_feeds)
{
    /// The trailing whitespace is detected on the original bytes: after the replacement, a trailing
    /// carriage return, form feed or vertical tab is a Control Picture that `highlightTrailingSpaces`
    /// would not recognize.
    const size_t highlight_start_pos = highlight_trailing_whitespace ? trailingWhitespaceStart(source) : source.size();

    if (!needsSanitizingForTerminal(source) && !(replace_line_feeds && source.contains('\n')))
        return highlight_start_pos < source.size() ? highlightTrailingSpaces(std::move(source)) : source;

    const auto sanitized = [replace_line_feeds](std::string_view part)
    {
        String result = sanitizeTerminalOutput(part);
        if (replace_line_feeds && result.contains('\n'))
        {
            String without_line_feeds;
            without_line_feeds.reserve(result.size() + 2);
            for (char c : result)
            {
                if (c == '\n')
                    without_line_feeds += line_feed_picture;
                else
                    without_line_feeds += c;
            }
            result = std::move(without_line_feeds);
        }
        return result;
    };

    /// The trailing whitespace is ASCII, so no UTF-8 or SGR sequence is cut where it starts, and the
    /// two parts are sanitized apart.
    const std::string_view text{source};

    String result = sanitized(text.substr(0, highlight_start_pos));
    if (highlight_start_pos < source.size())
    {
        result += RED_COLOR;
        result += UNDERSCORE;
        result += sanitized(text.substr(highlight_start_pos));
        result += RESET_COLOR;
    }
    return result;
}


String highlightTrailingSpaces(String source)
{
    const size_t highlight_start_pos = trailingWhitespaceStart(source);
    if (highlight_start_pos >= source.size())
        return source;

    return source.substr(0, highlight_start_pos) + RED_COLOR + UNDERSCORE + source.substr(highlight_start_pos, std::string::npos) + RESET_COLOR;
}

String highlightJSON(String source)
{
    if (source.empty())
        return source;

    String result;
    result.reserve(source.size() * 2);

    size_t size = source.size();
    size_t i = 0;

    auto skip_whitespace = [&](size_t pos) -> size_t
    {
        while (pos < size && (source[pos] == ' ' || source[pos] == '\t' || source[pos] == '\n' || source[pos] == '\r'))
            ++pos;
        return pos;
    };

    while (i < size)
    {
        char c = source[i];

        if (c == '"')
        {
            size_t start = i;
            size_t j = i + 1;
            while (j < size)
            {
                if (source[j] == '\\' && j + 1 < size)
                    j += 2;
                else if (source[j] == '"')
                {
                    ++j;
                    break;
                }
                else
                    ++j;
            }

            size_t next = skip_whitespace(j);
            bool is_key = next < size && source[next] == ':';

            result += (is_key ? JSON_KEY_COLOR : JSON_STRING_COLOR);
            result.append(source, start, j - start);
            result += RESET_COLOR;

            i = j;
        }
        else if (c == '{' || c == '}' || c == '[' || c == ']' || c == ':' || c == ',')
        {
            result += GRAY_COLOR;
            result += c;
            result += RESET_COLOR;
            ++i;
        }
        else
        {
            result += c;
            ++i;
        }
    }

    return result;
}


std::pair<String, size_t> truncateName(String name, size_t cut_to, size_t hysteresis, bool ascii)
{
    size_t length = UTF8::computeWidth(reinterpret_cast<const UInt8 *>(name.data()), name.size());

    /// `cut_to + hysteresis` could overflow for a huge `cut_to`, turning short names into names "cut" to that width.
    if (!cut_to || length <= cut_to || length - cut_to <= hysteresis || isValidIdentifier(name))
        return {name, length};

    /// We cut characters in the middle and insert filler there.
    const char * filler = ascii ? "~" : "⋯";

    size_t prefix_chars = cut_to / 2;
    size_t suffix_chars = (cut_to - 1) / 2;
    size_t suffix_chars_begin = length - suffix_chars;

    const auto * data = reinterpret_cast<const UInt8 *>(name.data());
    size_t prefix_bytes = UTF8::computeBytesBeforeWidth(data, name.size(), 0, prefix_chars);
    size_t suffix_bytes_begin = UTF8::computeBytesBeforeWidth(data, name.size(), 0, suffix_chars_begin);
    /// A wide character across the start of the suffix would make it wider than `suffix_chars`.
    if (suffix_bytes_begin < name.size() && UTF8::computeWidth(data, suffix_bytes_begin) < suffix_chars_begin)
        suffix_bytes_begin += std::min<size_t>(UTF8::seqLength(data[suffix_bytes_begin]), name.size() - suffix_bytes_begin);

    name = name.substr(0, prefix_bytes) + filler + name.substr(suffix_bytes_begin, std::string::npos);

    return {name, UTF8::computeWidth(reinterpret_cast<const UInt8 *>(name.data()), name.size())};
}

}
