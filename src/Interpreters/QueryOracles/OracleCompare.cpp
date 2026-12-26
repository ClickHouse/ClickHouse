#include <Interpreters/QueryOracles/OracleCompare.h>

#include <fmt/format.h>

#include <algorithm>
#include <string_view>

namespace DB
{

namespace
{

/// `field` (a field of a TabSeparated row, as the serializer wrote it) with every `-0` number rewritten to `0`:
/// a `-0` at the start or the end of the field or between the delimiters of the elements of an array, a tuple
/// or a map. Nothing inside a quoted string is a number: a container writes its strings quoted ('...', or "..."
/// in JSON), with a backslash before an escaped character and no TabSeparated escaping on top. A backslash
/// outside a string escapes the next character as well. One pass over the field: a row can be megabytes long,
/// and this runs after the query, outside its time limit.
std::string normalizeZeroSign(std::string_view field)
{
    constexpr std::string_view before = "[(,{:";
    constexpr std::string_view after = "])},:";
    std::string normalized;
    normalized.reserve(field.size());
    char quote = 0;
    for (size_t pos = 0; pos < field.size(); ++pos)
    {
        const char c = field[pos];
        if (c == '\\' && pos + 1 < field.size())
        {
            normalized.push_back(c);
            normalized.push_back(field[++pos]);
            continue;
        }
        if (quote)
        {
            normalized.push_back(c);
            if (c == quote)
                quote = 0;
            continue;
        }
        if (c == '\'' || c == '"')
            quote = c;
        const bool drop_minus = c == '-' && pos + 1 < field.size() && field[pos + 1] == '0'
            && (pos == 0 || before.contains(field[pos - 1]))
            && (pos + 2 == field.size() || after.contains(field[pos + 2]));
        if (!drop_minus)
            normalized.push_back(c);
    }
    return normalized;
}

/// Whether the values of a column of type `type` can show a float `-0`: the type is or contains Float32, Float64
/// or BFloat16 (a whole type name, not a part of an identifier), and nothing whose text has unquoted strings or
/// labels. A `Dynamic`, `Variant`, `JSON` or `Object` writes a String alternative without quotes and an `Enum` its
/// labels: there a `-0` may be a String, so such a column is compared as it is (a `-0` against a `0` in a float
/// inside it is reported, which can only be a false mismatch, never a hidden one).
bool mayHoldFloat(std::string_view type)
{
    for (const std::string_view opaque : {"Dynamic", "Variant", "JSON", "Object", "Enum"})
        if (type.contains(opaque))
            return false;
    auto is_identifier_char = [](char c) { return c == '_' || (c >= '0' && c <= '9') || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z'); };
    for (const std::string_view name : {"Float32", "Float64", "BFloat16"})
    {
        for (size_t pos = type.find(name); pos != std::string_view::npos; pos = type.find(name, pos + 1))
        {
            const size_t end = pos + name.size();
            if ((pos == 0 || !is_identifier_char(type[pos - 1])) && (end == type.size() || !is_identifier_char(type[end])))
                return true;
        }
    }
    return false;
}

/// A canonical form of `row` (a TabSeparated row) for the comparison up to the sign of zero: each field
/// length-prefixed, a field of a column that can hold a float (all of them if `types` does not fit the row)
/// normalized, any other as it is.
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
            field = "v" + normalizeZeroSign(fields[i]);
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
