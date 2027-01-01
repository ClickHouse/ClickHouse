#include <Parsers/IParser.h>
#include <cstring>
#include <iostream>
#include <limits>
#include <Common/SetWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int TOO_SLOW_PARSING;
}


void IParser::Pos::addBacktracks(size_t count)
{
    const size_t sum = backtracks + count;
    backtracks = static_cast<uint32_t>(std::min<size_t>(sum, std::numeric_limits<uint32_t>::max()));

    if (max_backtracks && sum > max_backtracks)
        throw Exception(ErrorCodes::TOO_SLOW_PARSING, "Maximum amount of backtracking ({}) exceeded in the parser. "
            "Consider rising max_parser_backtracks parameter.", max_backtracks);
}


/// NOLINTBEGIN(cert-oop54-cpp)
IParser::Pos & IParser::Pos::operator=(const IParser::Pos & rhs)
{
    depth = rhs.depth;
    max_depth = rhs.max_depth;
    backtracks = std::max(backtracks, rhs.backtracks);
    max_backtracks = rhs.max_backtracks;
    in_column_named_from_lookahead = rhs.in_column_named_from_lookahead;

    if (rhs < *this)
        addBacktracks(1);

    TokenIterator::operator=(rhs);

    return *this;
}
/// NOLINTEND(cert-oop54-cpp)


template <typename T>
static bool intersects(T a_begin, T a_end, T b_begin, T b_end)
{
    return (a_begin <= b_begin && b_begin < a_end)
        || (b_begin <= a_begin && a_begin < b_end);
}


VectorWithMemoryTracking<HighlightedRange> expandHighlights(const SetWithMemoryTracking<HighlightedRange> & highlights)
{
    VectorWithMemoryTracking<HighlightedRange> result;
    result.reserve(highlights.size());

    for (const auto & range : highlights)
    {
        if (range.highlight == Highlight::builtin_name)
        {
            result.push_back({range.begin, range.end, Highlight::identifier});
            continue;
        }

        if (range.highlight != Highlight::string
            && range.highlight != Highlight::string_like
            && range.highlight != Highlight::string_similar_to
            && range.highlight != Highlight::string_regexp)
        {
            result.push_back(range);
            continue;
        }

        /// Split string/string_like/string_similar_to/string_regexp into character-level sub-ranges.
        /// Backslash escape characters are highlighted in all string types.
        /// Metacharacters are highlighted in string_like (%_), string_similar_to (%_|()[]?*+{}:-)
        /// and string_regexp (|()^$.[]?*+{:-).
        const char * metacharacters = "";
        if (range.highlight == Highlight::string_like)
            metacharacters = "%_";
        else if (range.highlight == Highlight::string_similar_to)
            metacharacters = "%_|()[]?*+{}:-"; /// excluding regex's ^, $, and .
        else if (range.highlight == Highlight::string_regexp)
            metacharacters = "|()^$.[]?*+{:-";

        Highlight current_type = Highlight::string;
        const char * current_start = range.begin;
        int escaped = 0;

        for (const char * pos = range.begin; pos < range.end; ++pos)
        {
            Highlight char_type = Highlight::string;
            if (*pos == '\\')
            {
                ++escaped;
                char_type = Highlight::string_escape;
            }
            /// The counting of escape characters is quite tricky due to double escaping
            /// of string literals + regexps, and the special logic of interpreting
            /// escape sequences that are not interpreted by the string literals.
            else if ((escaped % 4 == 0 || escaped % 4 == 3) && nullptr != strchr(metacharacters, *pos))
            {
                char_type = Highlight::string_metacharacter;
            }
            else
            {
                char_type = Highlight::string;
                escaped = 0;
            }

            if (char_type != current_type)
            {
                if (pos != current_start)
                    result.push_back({current_start, pos, current_type});
                current_start = pos;
                current_type = char_type;
            }
        }
        if (current_start < range.end)
            result.push_back({current_start, range.end, current_type});
    }

    return result;
}


void Expected::highlight(HighlightedRange range)
{
    if (!enable_highlighting)
        return;

    auto it = highlights.lower_bound(range);

    /// Highlights are sorted by their starting position.
    /// lower_bound(range) will find the first highlight where begin >= range.begin.
    /// However, this does not ensure that the previous highlight's end <= range.begin.
    /// By checking the previous highlight, if it exists, we ensure that
    /// for each highlight x and the next one y: x.end <= y.begin, thus preventing any overlap.

    if (it != highlights.begin())
    {
        auto prev_it = std::prev(it);

        if (range.begin < prev_it->end)
            it = prev_it;
    }

    while (it != highlights.end() && range.begin < it->end)
    {
        if (intersects(range.begin, range.end, it->begin, it->end))
            it = highlights.erase(it);
        else
            ++it;
    }
    highlights.insert(range);
}

}
