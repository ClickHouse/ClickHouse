#include <Interpreters/QueryOracles/OracleCompare.h>

#include <fmt/format.h>

#include <algorithm>
#include <string_view>

namespace DB
{

namespace
{

/// The value text of a TabSeparated field: its escape sequences decoded.
std::string unescapeField(std::string_view field)
{
    std::string value;
    value.reserve(field.size());
    for (size_t pos = 0; pos < field.size(); ++pos)
    {
        if (field[pos] != '\\' || pos + 1 == field.size())
        {
            value.push_back(field[pos]);
            continue;
        }
        switch (const char escaped = field[++pos])
        {
            case 'b': value.push_back('\b'); break;
            case 'f': value.push_back('\f'); break;
            case 'n': value.push_back('\n'); break;
            case 'r': value.push_back('\r'); break;
            case 't': value.push_back('\t'); break;
            case '0': value.push_back('\0'); break;
            default: value.push_back(escaped); break;
        }
    }
    return value;
}

/// `value` (the text of a value) with every `-0` number rewritten to `0`: a `-0` at the start or the end
/// of the value or between the delimiters of the elements of an array, a tuple or a map. Nothing inside a
/// quoted string ('...' or "...", with backslash escapes) is a number. One pass over the value: a row can be
/// megabytes long, and this runs after the query, outside its time limit.
std::string normalizeZeroSign(std::string_view value)
{
    constexpr std::string_view before = "[(,{:";
    constexpr std::string_view after = "])},:";
    std::string normalized;
    normalized.reserve(value.size());
    char quote = 0;
    for (size_t pos = 0; pos < value.size(); ++pos)
    {
        const char c = value[pos];
        if (quote)
        {
            normalized.push_back(c);
            if (c == '\\' && pos + 1 < value.size())
                normalized.push_back(value[++pos]);
            else if (c == quote)
                quote = 0;
            continue;
        }
        if (c == '\'' || c == '"')
            quote = c;
        const bool drop_minus = c == '-' && pos + 1 < value.size() && value[pos + 1] == '0'
            && (pos == 0 || before.contains(value[pos - 1]))
            && (pos + 2 == value.size() || after.contains(value[pos + 2]));
        if (!drop_minus)
            normalized.push_back(c);
    }
    return normalized;
}

/// Whether a column of type `type` can hold a float, so that its text can show a `-0`.
bool mayHoldFloat(std::string_view type)
{
    return type.contains("Float") || type.contains("Dynamic") || type.contains("JSON") || type.contains("Object");
}

/// A canonical form of `row` (a TabSeparated row) for the comparison up to the sign of zero: each field
/// length-prefixed, a field of a column that can hold a float (all of them if `types` does not fit the row)
/// as its normalized value text, any other as it is.
std::string canonicalRow(const std::string & row, const std::vector<std::string> & types)
{
    std::vector<std::string_view> fields;
    for (size_t start = 0;;)
    {
        const size_t end = row.find('\t', start);
        fields.emplace_back(row.data() + start, (end == std::string::npos ? row.size() : end) - start);
        if (end == std::string::npos)
            break;
        start = end + 1;
    }
    const bool types_fit = types.size() == fields.size();
    std::string canonical;
    canonical.reserve(row.size() + fields.size() * 8);
    for (size_t i = 0; i < fields.size(); ++i)
    {
        std::string field;
        if (fields[i] != "\\N" && (!types_fit || mayHoldFloat(types[i])))
            field = "v" + normalizeZeroSign(unescapeField(fields[i]));
        else
            field = "t" + std::string(fields[i]);
        canonical += std::to_string(field.size());
        canonical += ':';
        canonical += field;
    }
    return canonical;
}

}

bool OracleCompare::equalUpToZeroSign(const Rows & a, const Rows & b, const ColumnTypesProvider & column_types, ResultShape shape)
{
    if (a == b)
        return true;
    /// A set can lose rows to the normalization (`-0` and `0` become one), a bag or a sequence cannot.
    if (shape != ResultShape::SortedSet && a.size() != b.size())
        return false;
    const std::vector<std::string> types = column_types ? column_types() : std::vector<std::string>{};
    auto normalize = [shape, &types](const Rows & rows)
    {
        Rows normalized;
        normalized.reserve(rows.size());
        for (const auto & row : rows)
            normalized.push_back(canonicalRow(row, types));
        if (shape != ResultShape::Ordered)
            std::sort(normalized.begin(), normalized.end());
        if (shape == ResultShape::SortedSet)
            normalized.erase(std::unique(normalized.begin(), normalized.end()), normalized.end());
        return normalized;
    };
    return normalize(a) == normalize(b);
}

std::string OracleCompare::diffSummary(const Rows & a, const Rows & b, size_t max_diff)
{
    /// Symmetric-diff walk over two sorted sequences: `< row` is present only in `a`, `> row`
    /// only in `b`. Assumes both inputs are sorted (SortedBag/SortedSet), which every equality
    /// oracle produces via OracleExec.
    std::string out;
    size_t shown = 0;
    size_t ai = 0;
    size_t bi = 0;
    while ((ai < a.size() || bi < b.size()) && shown < max_diff)
    {
        if (ai < a.size() && (bi >= b.size() || a[ai] < b[bi]))
        {
            out += fmt::format("  < {}\n", a[ai]);
            ++ai;
            ++shown;
        }
        else if (bi < b.size() && (ai >= a.size() || b[bi] < a[ai]))
        {
            out += fmt::format("  > {}\n", b[bi]);
            ++bi;
            ++shown;
        }
        else
        {
            ++ai;
            ++bi;
        }
    }
    return out;
}

}
