#include <Processors/Formats/Impl/LaTeXRowOutputFormat.h>
#include <Common/StringUtils.h>
#include <Common/Hex.h>
#include <DataTypes/IDataType.h>
#include <Formats/EscapingRuleUtils.h>
#include <Formats/FormatFactory.h>
#include <Formats/registerWithNamesAndTypes.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>
#include <Processors/Port.h>

namespace DB
{

namespace
{

/// Writes the text so that LaTeX typesets it literally.
/// The bytes that are not ASCII are written as is.
void writeLaTeXEscapedString(std::string_view s, WriteBuffer & buf)
{
    for (size_t i = 0; i < s.size(); ++i)
    {
        char c = s[i];
        switch (c)
        {
            case '&':
            case '%':
            case '$':
            case '#':
            case '_':
            case '{':
            case '}':
                writeChar('\\', buf);
                writeChar(c, buf);
                break;
            case '\\':
                writeCString("\\textbackslash{}", buf);
                break;
            case '~':
                writeCString("\\textasciitilde{}", buf);
                break;
            case '^':
                writeCString("\\textasciicircum{}", buf);
                break;
            /// These three characters are typeset as other glyphs in the default (OT1) font encoding.
            case '<':
                writeCString("\\textless{}", buf);
                break;
            case '>':
                writeCString("\\textgreater{}", buf);
                break;
            case '|':
                writeCString("\\textbar{}", buf);
                break;
            /// The quotes are typeset as curly quotes, and they form ligatures: two quotes become a double quote,
            /// and a backtick after `!` or `?` becomes an inverted mark.
            case '\'':
                writeCString("\\textquotesingle{}", buf);
                break;
            case '`':
                writeCString("\\textasciigrave{}", buf);
                break;
            /// The default (OT1) font encoding does not have the straight double quote, so it is taken from T1.
            case '"':
                writeCString("{\\fontencoding{T1}\\selectfont\\textquotedbl}", buf);
                break;
            case '-':
                writeChar('-', buf);
                /// Prevent the `--` and `---` ligatures (the en dash and the em dash).
                if (i + 1 < s.size() && s[i + 1] == '-')
                    writeCString("{}", buf);
                break;
            /// The control characters are either invalid in a LaTeX source or change the layout
            /// (an empty line ends the paragraph), so they are shown as C-style escape sequences.
            case '\n':
                writeCString("\\textbackslash{}n", buf);
                break;
            case '\r':
                writeCString("\\textbackslash{}r", buf);
                break;
            case '\t':
                writeCString("\\textbackslash{}t", buf);
                break;
            case '\0':
                writeCString("\\textbackslash{}0", buf);
                break;
            default:
                if (isControlASCII(c) || c == 0x7F)
                {
                    writeCString("\\textbackslash{}x", buf);
                    writeChar(hexDigitUppercase(static_cast<UInt8>(c) / 16), buf);
                    writeChar(hexDigitUppercase(static_cast<UInt8>(c) % 16), buf);
                }
                else
                    writeChar(c, buf);
        }
    }
}

}

LaTeXRowOutputFormat::LaTeXRowOutputFormat(WriteBuffer & out_, SharedHeader header_, const FormatSettings & format_settings_)
    : IRowOutputFormat(header_, out_), format_settings(format_settings_)
{
    /// Write `NULL` instead of `ᴺᵁᴸᴸ`, because pdfLaTeX does not have glyphs for the latter.
    format_settings.pretty.charset = FormatSettings::Pretty::Charset::ASCII;
}

void LaTeXRowOutputFormat::writePrefix()
{
    const auto & header = getPort(PortKind::Main).getHeader();
    size_t columns = header.columns();

    writeCString("\\begin{tabular}{", out);
    for (size_t i = 0; i < columns; ++i)
        writeChar(types[i]->shouldAlignRightInPrettyFormats() ? 'r' : 'l', out);
    writeCString("}\n\\hline\n", out);

    for (size_t i = 0; i < columns; ++i)
    {
        if (i != 0)
            writeCString(" & ", out);
        writeLaTeXEscapedString(header.safeGetByPosition(i).name, out);
    }
    writeCString(" \\\\\n\\hline\n", out);
}

void LaTeXRowOutputFormat::writeSuffix()
{
    writeCString("\\hline\n\\end{tabular}\n", out);
}

void LaTeXRowOutputFormat::writeRowStartDelimiter()
{
    is_first_field_in_row = true;
}

void LaTeXRowOutputFormat::writeFieldDelimiter()
{
    writeCString(" & ", out);
}

void LaTeXRowOutputFormat::writeRowEndDelimiter()
{
    writeCString(" \\\\\n", out);
}

void LaTeXRowOutputFormat::writeField(const IColumn & column, const ISerialization & serialization, size_t row_num)
{
    /// The whole text of the value is escaped, including the values nested in `Array`, `Tuple`, `Map`, etc.
    WriteBufferFromOwnString buf;
    serialization.serializeText(column, row_num, buf, format_settings);
    std::string_view value = buf.stringView();

    if (is_first_field_in_row)
    {
        /// The row starts right after the `\\` command of the previous row. This command skips spaces and
        /// takes `*` or `[` that follows as its own argument. An empty group at the start of the row prevents it.
        size_t pos = value.find_first_not_of(' ');
        if (pos != std::string_view::npos && (value[pos] == '[' || value[pos] == '*'))
            writeCString("{}", out);
        is_first_field_in_row = false;
    }

    writeLaTeXEscapedString(value, out);
}

void registerOutputFormatLaTeX(FormatFactory & factory);
void registerOutputFormatLaTeX(FormatFactory & factory)
{
    factory.registerOutputFormat("LaTeX", [](
        WriteBuffer & buf,
        const Block & sample,
        const FormatSettings & settings,
        FormatFilterInfoPtr /*format_filter_info*/)
    {
        return std::make_shared<LaTeXRowOutputFormat>(buf, std::make_shared<const Block>(sample), settings);
    });

    factory.markOutputFormatSupportsParallelFormatting("LaTeX");
    factory.registerFileExtension("tex", "LaTeX");
    /// Appended rows would be written after the `\end{tabular}` of the existing file.
    factory.markFormatHasNoAppendSupport("LaTeX");

    /// The bytes that are not ASCII are written verbatim, both in the column names and in the values
    /// (the values are written through `serializeText`), so the same cases as in the `Pretty` formats
    /// can make the output not valid UTF-8 (see `checkIfOutputFormatMayProduceRawBytes`).
    /// `LaTeX` does not write the data type names.
    factory.registerOutputFormatMayProduceRawBytesChecker(
        "LaTeX",
        [](const FormatSettings & settings, const Block & header)
        {
            return headerNamesMayProduceRawBytes(header, /*with_names=*/ true, /*with_types=*/ false)
                || settingsLiteralsMayProduceRawBytes(settings, FormatSettings::EscapingRule::None);
        });

    factory.setDocumentation("LaTeX", Documentation{
        .description = R"DOCS_MD(
| Input | Output | Alias |
|-------|--------|-------|
| ✗     | ✔      |       |

## Description {#description}

Writes the result as a [LaTeX](https://en.wikipedia.org/wiki/LaTeX) `tabular` environment, ready to be pasted into a `.tex` document. This format is used only for output.

The table uses only the commands of the LaTeX kernel, so the document does not need any additional package.
Numeric columns are aligned to the right, and all other columns are aligned to the left.

The column names and the values are escaped so that LaTeX typesets them literally:

- `&`, `%`, `$`, `#`, `_`, `{` and `}` are prefixed with a backslash.
- `\`, `~`, `^`, `<`, `>` and `|` are written as `\textbackslash{}`, `\textasciitilde{}`, `\textasciicircum{}`, `\textless{}`, `\textgreater{}` and `\textbar{}`.
- `'`, `` ` `` and `"` are written as commands that print straight quotes.
- Consecutive hyphens are separated with `{}`, so that they are not merged into a dash.
- Control characters are shown as C-style escape sequences. For example, a line feed is shown as `\n`.

Characters outside of ASCII are written as is, in UTF-8. `NULL` values are written as `NULL`.
The `WITH TOTALS` row and the `extremes` rows are not written.

## Example usage {#example-usage}

```sql
SELECT
    number AS id,
    concat('50% of R&D_', toString(number)) AS note
FROM numbers(3)
FORMAT LaTeX
```
```results
\begin{tabular}{rl}
\hline
id & note \\
\hline
0 & 50\% of R\&D\_0 \\
1 & 50\% of R\&D\_1 \\
2 & 50\% of R\&D\_2 \\
\hline
\end{tabular}
```
)DOCS_MD"});
}

}
