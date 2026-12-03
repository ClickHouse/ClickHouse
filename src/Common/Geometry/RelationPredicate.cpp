#include <Common/Geometry/RelationPredicate.h>

#include <Common/Exception.h>

#include <algorithm>

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
}

namespace Geo
{

namespace
{

char entrySymbol(Int8 entry)
{
    switch (entry)
    {
        case 0: return '0';
        case 1: return '1';
        case 2: return '2';
        case IntersectionMatrix::True: return 'T';
        case IntersectionMatrix::DontCare: return '*';
        default: return 'F';
    }
}

/// The entry for a character of a matrix or of a pattern; `invalid_entry` if it is not one.
constexpr Int8 invalid_entry = 100;

Int8 symbolEntry(char symbol)
{
    switch (symbol)
    {
        case '0': return 0;
        case '1': return 1;
        case '2': return 2;
        case 'F': return IntersectionMatrix::False;
        case 'T': return IntersectionMatrix::True;
        case '*': return IntersectionMatrix::DontCare;
        default: return invalid_entry;
    }
}

char upperCaseOfTrueFalse(char symbol)
{
    if (symbol == 't')
        return 'T';
    if (symbol == 'f')
        return 'F';
    return symbol;
}

}

BoundaryNodeRule boundaryNodeRuleFromNumber(Int64 number)
{
    if (number < 1 || number > 4)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Invalid boundary node rule {}: expected a number from 1 to 4", number);
    return static_cast<BoundaryNodeRule>(number);
}

void IntersectionMatrix::toString(String & result) const
{
    result.resize(9);
    for (size_t i = 0; i < 9; ++i)
        result[i] = entrySymbol(entries[i]);
}

String IntersectionMatrix::toString() const
{
    String result;
    toString(result);
    return result;
}

bool IntersectionMatrix::matches(std::string_view pattern) const
{
    if (pattern.size() != 9)
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "The pattern of an intersection matrix must have 9 characters, got {}: '{}'",
            pattern.size(), pattern);

    for (size_t i = 0; i < 9; ++i)
    {
        const Int8 required = symbolEntry(pattern[i]);
        if (required == invalid_entry || !Relation::Detail::entryMatches(entries[i], required))
            return false;
    }
    return true;
}

IntersectionMatrix IntersectionMatrix::transposed() const
{
    IntersectionMatrix result;
    for (size_t row = 0; row < 3; ++row)
        for (size_t column = 0; column < 3; ++column)
            result.entries[column * 3 + row] = entries[row * 3 + column];
    return result;
}

IntersectionMatrix IntersectionMatrix::fromString(std::string_view text)
{
    IntersectionMatrix result;
    for (size_t i = 0; i < 9 && i < text.size(); ++i)
    {
        const Int8 entry = symbolEntry(upperCaseOfTrueFalse(text[i]));
        if (entry == invalid_entry)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unknown symbol '{}' in the intersection matrix '{}'", text[i], text);
        result.entries[i] = entry;
    }
    return result;
}

namespace Relation::Detail
{

PredicateKind predicateKind(RelationPredicate predicate)
{
    switch (predicate)
    {
        case RelationPredicate::Intersects: return PredicateKind::Intersects;
        case RelationPredicate::Disjoint: return PredicateKind::Disjoint;
        case RelationPredicate::Contains: return PredicateKind::Contains;
        case RelationPredicate::Within: return PredicateKind::Within;
        case RelationPredicate::Covers: return PredicateKind::Covers;
        case RelationPredicate::CoveredBy: return PredicateKind::CoveredBy;
        case RelationPredicate::Touches: return PredicateKind::Touches;
        case RelationPredicate::Crosses: return PredicateKind::Crosses;
        case RelationPredicate::Overlaps: return PredicateKind::Overlaps;
        case RelationPredicate::Equals: return PredicateKind::Equals;
        case RelationPredicate::ContainsProperly: return PredicateKind::ContainsProperly;
    }
    throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unknown spatial predicate {}", static_cast<int>(predicate));
}

void parsePattern(std::string_view pattern, Int8 * entries)
{
    if (pattern.size() < 9)
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "The pattern of an intersection matrix must have at least 9 characters, got {}: '{}'",
            pattern.size(), pattern);

    for (size_t i = 0; i < 9; ++i)
    {
        entries[i] = symbolEntry(upperCaseOfTrueFalse(pattern[i]));
        if (entries[i] == invalid_entry)
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "Unknown symbol '{}' in the pattern of an intersection matrix '{}': expected 'T', 'F', '*', '0', '1' or '2'",
                pattern[i], pattern);
    }
}

bool Predicate::isDetermined() const
{
    /// The indexes of the entries: II 0, IB 1, IE 2, BI 3, BB 4, BE 5, EI 6, EB 7, EE 8.
    switch (kind)
    {
        case PredicateKind::Contains:
        case PredicateKind::Covers:
            /// A part of `b` is outside `a`.
            return meets(6) || meets(7);

        case PredicateKind::Within:
        case PredicateKind::CoveredBy:
            return meets(2) || meets(5);

        case PredicateKind::Crosses:
            if (dim_a == 1 && dim_b == 1)
                /// Two lines cross only if their interiors meet in points.
                return matrix.entries[0] > 0;
            if (dim_a < dim_b)
                return meets(0) && meets(2);
            if (dim_a > dim_b)
                return meets(0) && meets(6);
            return false;

        case PredicateKind::Equals:
            return meets(2) || meets(5) || meets(6) || meets(7);

        case PredicateKind::Overlaps:
            if (dim_a == 2 || dim_a == 0)
                return meets(0) && meets(2) && meets(6);
            if (dim_a == 1)
                return matrix.entries[0] == 1 && meets(2) && meets(6);
            return false;

        case PredicateKind::Touches:
            /// The interiors must not meet.
            return meets(0);

        case PredicateKind::ContainsProperly:
        case PredicateKind::Pattern:
            /// The entries only grow, so the pattern cannot be matched any more once an entry exceeds it.
            for (size_t i = 0; i < 9; ++i)
            {
                const Int8 required = pattern[i];
                if (required == IntersectionMatrix::DontCare)
                    continue;
                if (required == IntersectionMatrix::True)
                {
                    if (matrix.entries[i] < 0)
                        return false;
                }
                else if (matrix.entries[i] > required)
                    return true;
            }
            return false;

        default:
            return false;
    }
}

bool Predicate::valueOfMatrix() const
{
    const Int8 * im = matrix.entries;
    const bool has_common_point = im[0] >= 0 || im[1] >= 0 || im[3] >= 0 || im[4] >= 0;

    switch (kind)
    {
        case PredicateKind::Contains:
            return im[0] >= 0 && im[6] < 0 && im[7] < 0;

        case PredicateKind::Within:
            return im[0] >= 0 && im[2] < 0 && im[5] < 0;

        case PredicateKind::Covers:
            return has_common_point && im[6] < 0 && im[7] < 0;

        case PredicateKind::CoveredBy:
            return has_common_point && im[2] < 0 && im[5] < 0;

        case PredicateKind::Crosses:
            if ((dim_a == 0 && dim_b == 1) || (dim_a == 0 && dim_b == 2) || (dim_a == 1 && dim_b == 2))
                return im[0] >= 0 && im[2] >= 0;
            if ((dim_a == 1 && dim_b == 0) || (dim_a == 2 && dim_b == 0) || (dim_a == 2 && dim_b == 1))
                return im[0] >= 0 && im[6] >= 0;
            if (dim_a == 1 && dim_b == 1)
                return im[0] == 0;
            return false;

        case PredicateKind::Equals:
            if (dim_a != dim_b)
                return false;
            return im[0] >= 0 && im[2] < 0 && im[5] < 0 && im[6] < 0 && im[7] < 0;

        case PredicateKind::Overlaps:
            if ((dim_a == 0 && dim_b == 0) || (dim_a == 2 && dim_b == 2))
                return im[0] >= 0 && im[2] >= 0 && im[6] >= 0;
            if (dim_a == 1 && dim_b == 1)
                return im[0] == 1 && im[2] >= 0 && im[6] >= 0;
            return false;

        case PredicateKind::Touches:
        {
            const int low = std::min(dim_a, dim_b);
            const int high = std::max(dim_a, dim_b);
            /// Every pair of dimensions but two point-like geometries (and empty ones).
            if (low < 0 || high < 1)
                return false;
            return im[0] < 0 && (im[1] >= 0 || im[3] >= 0 || im[4] >= 0);
        }

        case PredicateKind::ContainsProperly:
        case PredicateKind::Pattern:
            for (size_t i = 0; i < 9; ++i)
                if (!entryMatches(im[i], pattern[i]))
                    return false;
            return true;

        default:
            return false;
    }
}

}

}

}
