#include <Processors/Formats/Impl/TabSeparatedRowOutputFormat.h>

#include <DataTypes/Serializations/ISerialization.h>
#include <Formats/FormatFactory.h>
#include <Formats/EscapingRuleUtils.h>
#include <Formats/registerWithNamesAndTypes.h>
#include <IO/WriteHelpers.h>
#include <Processors/Port.h>


namespace DB
{
TabSeparatedRowOutputFormat::TabSeparatedRowOutputFormat(
    WriteBuffer & out_,
    SharedHeader header_,
    bool with_names_,
    bool with_types_,
    bool is_raw_,
    const FormatSettings & format_settings_)
    : IRowOutputFormat(header_, out_), with_names(with_names_), with_types(with_types_), is_raw(is_raw_), format_settings(format_settings_)
{
}

void TabSeparatedRowOutputFormat::writeLine(std::span<const String> values)
{
    for (size_t i = 0; i < values.size(); ++i)
    {
        if (is_raw)
            writeString(values[i], out);
        else
            writeEscapedString(values[i], out);
        if (i + 1 != values.size())
            writeFieldDelimiter();
    }
    writeRowEndDelimiter();
}

void TabSeparatedRowOutputFormat::writePrefix()
{
    if (format_settings.tsv.write_bom)
        out.write("\xEF\xBB\xBF", 3);

    if (!with_names && !with_types)
        return;

    const auto & header = getPort(PortKind::Main).getHeader();

    if (with_names)
        writeLine(header.getNames());

    if (with_types)
        writeLine(header.getDataTypeNames());
}

void TabSeparatedRowOutputFormat::consume(Chunk chunk)
{
    const size_t num_rows = chunk.getNumRows();
    const auto & columns = chunk.getColumns();
    updateSerializationsIfNeeded(columns);

    chunk_columns.resize(num_columns);
    bool has_number_columns = false;
    for (size_t i = 0; i < num_columns; ++i)
    {
        chunk_columns[i] = getTextOutputColumn(*columns[i], *serializations[i], *types[i]);
        has_number_columns |= chunk_columns[i].number_type != TypeIndex::Nothing;
    }

    if (has_number_columns)
        writeRows<true>(num_rows);
    else
        writeRows<false>(num_rows);
}

template <bool with_number_columns>
void TabSeparatedRowOutputFormat::writeRows(size_t num_rows)
{
    const TextOutputColumn * const begin = chunk_columns.data();
    const TextOutputColumn * const end = begin + chunk_columns.size();
    for (size_t row = 0; row < num_rows; ++row)
    {
        for (const TextOutputColumn * it = begin; it != end; ++it)
        {
            if (it != begin)
                writeFieldDelimiter();

            if (!with_number_columns || !writeNumberText(*it, row, out, format_settings))
                writeField(*it->column, *it->serialization, row);
        }

        writeRowEndDelimiter();
        first_row = false;
    }
}

/// The body of `IRowOutputFormat::write`: in a final class the calls below are direct, without a virtual call per value.
void TabSeparatedRowOutputFormat::write(const Columns & columns, size_t row_num)
{
    for (size_t i = 0; i < num_columns; ++i)
    {
        if (i != 0)
            writeFieldDelimiter();

        writeField(*columns[i], *serializations[i], row_num);
    }

    writeRowEndDelimiter();
}

void TabSeparatedRowOutputFormat::writeField(const IColumn & column, const ISerialization & serialization, size_t row_num)
{
    if (is_raw)
        serialization.serializeTextRaw(column, row_num, out, format_settings);
    else
        serialization.serializeTextEscaped(column, row_num, out, format_settings);
}


void TabSeparatedRowOutputFormat::writeFieldDelimiter()
{
    writeChar('\t', out);
}


void TabSeparatedRowOutputFormat::writeRowEndDelimiter()
{
    if (format_settings.tsv.crlf_end_of_line)
        writeChar('\r', out);
    writeChar('\n', out);
}

void TabSeparatedRowOutputFormat::writeBeforeTotals()
{
    writeChar('\n', out);
}

void TabSeparatedRowOutputFormat::writeBeforeExtremes()
{
    writeChar('\n', out);
}

void registerOutputFormatTabSeparated(FormatFactory & factory);
void registerOutputFormatTabSeparated(FormatFactory & factory)
{
    for (bool is_raw : {false, true})
    {
        auto register_func = [&](const String & format_name, bool with_names, bool with_types)
        {
            factory.registerOutputFormat(format_name, [is_raw, with_names, with_types](
                WriteBuffer & buf,
                const Block & sample,
                const FormatSettings & settings,
                FormatFilterInfoPtr /*format_filter_info*/)
            {
                return std::make_shared<TabSeparatedRowOutputFormat>(buf, std::make_shared<const Block>(sample), with_names, with_types, is_raw, settings);
            });

            factory.markOutputFormatSupportsParallelFormatting(format_name);
            /// https://www.iana.org/assignments/media-types/text/tab-separated-values
            factory.setContentType(format_name, "text/tab-separated-values; charset=UTF-8");

            /// The raw variants write the column values verbatim (`serializeTextRaw`, no escaping),
            /// so the output is not guaranteed to be valid UTF-8 text despite the textual content type.
            if (is_raw)
                factory.markOutputFormatMayProduceRawBytes(format_name);
            /// The `*WithNames*` variants write the column names (and data type names) into the header
            /// through `writeEscapedString`, which escapes control characters but does not validate
            /// UTF-8, so a name that is not valid UTF-8 (a quoted identifier or an `Enum` element with
            /// arbitrary bytes) makes the output non-textual. The row values are written through the
            /// `Escaped` serializations, which write the `TSV` `NULL` representation and the `Bool`
            /// representations verbatim (see `settingsLiteralsMayProduceRawBytes`). All of this is
            /// knowable from the header and the settings, so the text framings reject or base64-encode
            /// the output accordingly. The `*Raw` variants are already covered by the unconditional
            /// mark above.
            else
                factory.registerOutputFormatMayProduceRawBytesChecker(
                    format_name,
                    [with_names, with_types](const FormatSettings & settings, const Block & header)
                    {
                        return ((with_names || with_types) && headerNamesMayProduceRawBytes(header, with_names, with_types))
                            || settingsLiteralsMayProduceRawBytes(settings, FormatSettings::EscapingRule::Escaped);
                    });
        };

        registerWithNamesAndTypes(is_raw ? "TSVRaw" : "TSV", register_func);
        registerWithNamesAndTypes(is_raw ? "TabSeparatedRaw" : "TabSeparated", register_func);
        if (is_raw)
        {
            registerWithNamesAndTypes("LineAsString", register_func);
            registerWithNamesAndTypes("Raw", register_func);
        }
    }
}

}
