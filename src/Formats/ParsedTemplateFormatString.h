#pragma once

#include <base/types.h>
#include <functional>
#include <optional>
#include <Core/Types_fwd.h>
#include <Formats/FormatSettings.h>
#include <Common/VectorWithMemoryTracking.h>

namespace DB
{

class FormatSchemaInfo;

}


namespace DB
{

class Block;

struct ParsedTemplateFormatString
{
    using EscapingRule = FormatSettings::EscapingRule;

    /// Format string has syntax: "Delimiter0 ${ColumnName0:Format0} Delimiter1 ${ColumnName1:Format1} Delimiter2"
    /// The following vectors is filled with corresponding values, delimiters.size() - 1 = formats.size() = format_idx_to_column_idx.size()
    /// If format_idx_to_column_idx[i] has no value, then TemplateRowInputFormat will skip i-th column.

    VectorWithMemoryTracking<String> delimiters;
    VectorWithMemoryTracking<EscapingRule> escaping_rules;
    VectorWithMemoryTracking<std::optional<size_t>> format_idx_to_column_idx;

    /// For diagnostic info
    Strings column_names;

    using ColumnIdxGetter = std::function<std::optional<size_t>(const String &)>;

    ParsedTemplateFormatString() = default;
    ParsedTemplateFormatString(const FormatSchemaInfo & schema, const ColumnIdxGetter & idx_by_name, bool allow_indexes = true);

    void parse(const String & format_string, const ColumnIdxGetter & idx_by_name, bool allow_indexes = true);

    static const char * readMayBeQuotedColumnNameInto(const char * pos, size_t size, String & s);
    [[nodiscard]] size_t columnsCount() const;

    [[nodiscard]] String dump() const;
    [[noreturn]] void throwInvalidFormat(const String & message, size_t column) const;
};

}

