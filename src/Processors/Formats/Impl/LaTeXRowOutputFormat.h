#pragma once

#include <Processors/Formats/IRowOutputFormat.h>
#include <Formats/FormatSettings.h>

namespace DB
{

/// Writes the result as a LaTeX `tabular` environment:
///
/// \begin{tabular}{rl}
/// \hline
/// columnName1 & columnName2 \\
/// \hline
/// value1 & value2 \\
/// \hline
/// \end{tabular}
///
/// The output uses only the commands of the LaTeX kernel, so it does not require any package.
class LaTeXRowOutputFormat final : public IRowOutputFormat
{
public:
    LaTeXRowOutputFormat(WriteBuffer & out_, SharedHeader header_, const FormatSettings & format_settings_);

    String getName() const override { return "LaTeXRowOutputFormat"; }

    bool supportsSpecialSerializationKinds() const override { return format_settings.allow_special_serialization_kinds; }

private:
    void writePrefix() override;
    void writeSuffix() override;

    void writeRowStartDelimiter() override;
    void writeFieldDelimiter() override;
    void writeRowEndDelimiter() override;

    void writeField(const IColumn & column, const ISerialization & serialization, size_t row_num) override;

    FormatSettings format_settings;
    bool is_first_field_in_row = true;
};

}
