#pragma once

#include <Common/Exception.h>
#include <Common/Geometry/WKT.h>
#include <boost/algorithm/string/predicate.hpp>

#include <optional>
#include <string>
#include <string_view>

namespace DB
{

namespace ErrorCodes
{
    extern const int CANNOT_PARSE_TEXT;
}

/// The separators accepted by `Geo::readWKT` do not include form feed or vertical tab.
inline bool isWKTSeparator(char ch)
{
    return ch == ' ' || ch == '\t' || ch == '\n' || ch == '\r';
}

/// Leave untagged WKT unchanged; validate explicitly dimensioned coordinates before dropping extra ordinates.
/// Geometry structure is left intact for the existing 2D parser to validate.
/// With `allow_two_ordinate_measure`, coordinates under the `M` tag may omit the measure: the SQL readers have always
/// ignored the `M` tag, so `LINESTRING M (1 2,3 4)` was accepted for every geometry type and has to stay accepted.
inline std::optional<std::string> normalizeWKTDimensions(std::string_view wkt, bool allow_two_ordinate_measure)
{
    size_t pos = 0;
    auto skip_separators = [&](size_t & cursor)
    {
        while (cursor < wkt.size() && isWKTSeparator(wkt[cursor]))
            ++cursor;
    };
    auto read_word = [&](size_t & cursor)
    {
        const size_t start = cursor;
        while (cursor < wkt.size() && !isWKTSeparator(wkt[cursor]) && wkt[cursor] != '(')
            ++cursor;
        const auto word = wkt.substr(start, cursor - start);
        skip_separators(cursor);
        return word;
    };
    skip_separators(pos);
    const auto keyword = read_word(pos);
    /// The members of a collection have their own keywords and tags, which are not handled here.
    /// A dimensioned collection is left to the 2D parser, which rejects it.
    if (boost::iequals(keyword, "GEOMETRYCOLLECTION"))
        return std::nullopt;
    const size_t tag_start = pos;
    const auto tag = read_word(pos);
    size_t dimensions = 0;
    const bool measure_only = boost::iequals(tag, "M");
    const bool measure_is_optional = measure_only && allow_two_ordinate_measure;
    if (boost::iequals(tag, "ZM"))
        dimensions = 4;
    else if (boost::iequals(tag, "Z") || measure_only)
        dimensions = 3;
    else
        return std::nullopt;

    std::string result(wkt.substr(0, tag_start));
    auto body = wkt.substr(pos);
    while (!body.empty() && isWKTSeparator(body.back()))
        body.remove_suffix(1);
    if (boost::iequals(body, "EMPTY"))
    {
        result.append(wkt.substr(pos));
        return result;
    }

    /// Repeated `M` tags belong to the legacy 2D syntax. A measure is allowed only with a single `M`.
    if (measure_is_optional)
    {
        bool has_empty_tag = false;
        size_t cursor = pos;
        while (cursor < wkt.size() && wkt[cursor] != '(')
        {
            const auto next = read_word(cursor);
            if (boost::iequals(next, "M"))
            {
                dimensions = 2;
                pos = cursor;
            }
            else if (boost::iequals(next, "EMPTY"))
                has_empty_tag = true;
            else
                break;
        }
        /// The 2D reader accepts `M` and `EMPTY` in any order and rejects trailing data.
        if (dimensions == 2 && has_empty_tag)
            return std::nullopt;
    }

    /// The SQL reader fills missing points with zeros. Keep this legacy behavior for a single `M` tag.
    const bool reject_missing_points = allow_two_ordinate_measure && (!measure_only || dimensions == 2);
    const size_t body_start = pos;
    while (pos < wkt.size())
    {
        const char ch = wkt[pos];
        if (isWKTSeparator(ch) || ch == '(' || ch == ')' || ch == ',')
        {
            result.push_back(ch);
            ++pos;
            if (reject_missing_points && (ch == '(' || ch == ','))
            {
                /// An empty `MULTIPOINT` list is valid, but an empty point inside it is not.
                const bool outer = pos == body_start + 1;
                skip_separators(pos);
                const bool empty_point = ch == '(' && pos < wkt.size() && wkt[pos] == ')'
                    && (boost::iequals(keyword, "POINT") || (!outer && boost::iequals(keyword, "MULTIPOINT")));
                if (empty_point || (pos < wkt.size() && wkt[pos] == ','))
                    throw Exception(ErrorCodes::CANNOT_PARSE_TEXT, "Expected a pair of WKT coordinates");
            }
            continue;
        }

        const size_t point_start = pos;
        size_t xy_end = pos;
        for (size_t ordinate = 0; ordinate < dimensions; ++ordinate)
        {
            const size_t number_start = pos;
            while (pos < wkt.size() && !isWKTSeparator(wkt[pos]) && wkt[pos] != '(' && wkt[pos] != ')' && wkt[pos] != ',')
                ++pos;
            /// The same syntax of a number as in `Geo::readWKT`, including hexadecimal numbers, infinities and NaN.
            Float64 value = 0;
            if (!Geo::parseWKTCoordinate(wkt.substr(number_start, pos - number_start), value))
                throw Exception(
                    ErrorCodes::CANNOT_PARSE_TEXT, "Cannot parse WKT coordinate: {}", wkt.substr(number_start, pos - number_start));
            if (ordinate == 1)
                xy_end = pos;
            const size_t number_end = pos;
            skip_separators(pos);
            /// The legacy two-ordinate `M` syntax. The `Z` and `ZM` tags are not relaxed.
            if (ordinate == 1 && measure_is_optional && pos < wkt.size() && (wkt[pos] == ')' || wkt[pos] == ','))
                break;
            if (ordinate + 1 < dimensions && number_end == pos)
                throw Exception(ErrorCodes::CANNOT_PARSE_TEXT, "Expected {} WKT ordinates separated by whitespace", dimensions);
        }
        if (pos < wkt.size() && wkt[pos] != ',' && wkt[pos] != ')')
            throw Exception(ErrorCodes::CANNOT_PARSE_TEXT, "Expected {} WKT ordinates", dimensions);
        result.append(wkt.substr(point_start, xy_end - point_start));
    }
    return result;
}

}
