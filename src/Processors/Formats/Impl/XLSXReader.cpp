#include <Processors/Formats/Impl/XLSXReader.h>

#include <IO/Archives/ZipArchiveReader.h>
#include <IO/ConcatReadBuffer.h>
#include <IO/ReadBufferFromString.h>
#include <IO/ReadHelpers.h>
#include <IO/ReadBufferFromFileBase.h>
#include <IO/ReadBufferFromMemory.h>
#include <IO/readFloatText.h>
#include <Processors/Formats/Impl/ExcelSheetSelection.h>
#include <Processors/Formats/Impl/XMLPullParser.h>
#include <Common/Exception.h>

#include <charconv>
#include <Common/UnorderedMapWithMemoryTracking.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int INCORRECT_DATA;
}

namespace Excel
{

namespace
{

using Event = XMLPullParser::Event;

struct Relationship
{
    String type;
    String target; /// The resolved path of the target part in the archive.
};

/// The relationship types differ between the transitional and the strict variants of Office Open XML,
/// but they always end with the same suffix.
bool hasRelationshipType(const Relationship & relationship, std::string_view suffix)
{
    return relationship.type.ends_with(suffix);
}

/// Resolves the target of a relationship relative to the source part, like a relative URI.
String resolvePartPath(const String & source_part, const String & target)
{
    String path;
    if (target.starts_with('/'))
        path = target.substr(1);
    else
    {
        auto slash = source_part.rfind('/');
        path = slash == String::npos ? target : source_part.substr(0, slash + 1) + target;
    }

    VectorWithMemoryTracking<std::string_view> segments;
    std::string_view rest = path;
    while (true)
    {
        auto slash = rest.find('/');
        std::string_view segment = rest.substr(0, slash);
        if (segment == "..")
        {
            if (!segments.empty())
                segments.pop_back();
        }
        else if (!segment.empty() && segment != ".")
            segments.push_back(segment);
        if (slash == std::string_view::npos)
            break;
        rest = rest.substr(slash + 1);
    }

    String result;
    for (const auto & segment : segments)
    {
        if (!result.empty())
            result += '/';
        result += segment;
    }
    return result;
}

/// The relationships of `part` are stored in `<directory of part>/_rels/<file name of part>.rels`.
String relationshipsPath(const String & part)
{
    auto slash = part.rfind('/');
    if (slash == String::npos)
        return "_rels/" + part + ".rels";
    return part.substr(0, slash + 1) + "_rels/" + part.substr(slash + 1) + ".rels";
}

bool parseUInt(std::string_view str, UInt64 & value)
{
    auto [ptr, ec] = std::from_chars(str.data(), str.data() + str.size(), value);
    return ec == std::errc() && ptr == str.data() + str.size();
}

bool parseDouble(std::string_view str, double & value)
{
    ReadBufferFromMemory buf(str.data(), str.size());
    return tryReadFloatTextPrecise(value, buf) && buf.eof();
}

bool parseBoolAttribute(const String * value)
{
    return value && (*value == "1" || *value == "true");
}

/// Appends a code point to a UTF-8 string.
void appendUTF8(UInt32 code, String & out)
{
    if (code < 0x80)
    {
        out += static_cast<char>(code);
    }
    else if (code < 0x800)
    {
        out += static_cast<char>(0xC0 | (code >> 6));
        out += static_cast<char>(0x80 | (code & 0x3F));
    }
    else if (code < 0x10000)
    {
        out += static_cast<char>(0xE0 | (code >> 12));
        out += static_cast<char>(0x80 | ((code >> 6) & 0x3F));
        out += static_cast<char>(0x80 | (code & 0x3F));
    }
    else
    {
        out += static_cast<char>(0xF0 | (code >> 18));
        out += static_cast<char>(0x80 | ((code >> 12) & 0x3F));
        out += static_cast<char>(0x80 | ((code >> 6) & 0x3F));
        out += static_cast<char>(0x80 | (code & 0x3F));
    }
}

/// Converts UTF-16 to UTF-8 incrementally, so that a large UTF-16 part is not materialized in memory.
/// Unpaired surrogates and a trailing odd byte are replaced with U+FFFD.
class UTF16ToUTF8ReadBuffer : public ReadBuffer
{
public:
    UTF16ToUTF8ReadBuffer(std::unique_ptr<ReadBuffer> in_, bool big_endian_)
        : ReadBuffer(nullptr, 0)
        , in(std::move(in_))
        , big_endian(big_endian_)
    {
    }

private:
    static constexpr UInt32 replacement = 0xFFFD;
    /// The number of UTF-16 code units converted at once.
    static constexpr size_t units_per_chunk = 32768;

    std::unique_ptr<ReadBuffer> in;
    bool big_endian;
    String converted;
    /// A code unit that was read after a high surrogate but turned out not to be a low surrogate.
    std::optional<UInt32> lookahead;
    bool finished = false;

    /// Reads the next code unit. At the end of data, returns nothing and appends the replacement for a trailing odd byte.
    std::optional<UInt32> readUnit()
    {
        if (lookahead)
        {
            auto unit = *lookahead;
            lookahead.reset();
            return unit;
        }
        if (finished)
            return {};
        char bytes[2];
        size_t size = in->read(bytes, 2);
        if (size < 2)
        {
            finished = true;
            if (size == 1)
                appendUTF8(replacement, converted);
            return {};
        }
        auto first = static_cast<UInt8>(bytes[0]);
        auto second = static_cast<UInt8>(bytes[1]);
        return big_endian ? (first << 8 | second) : (second << 8 | first);
    }

    bool nextImpl() override
    {
        converted.clear();
        for (size_t i = 0; i < units_per_chunk; ++i)
        {
            auto unit = readUnit();
            if (!unit)
                break;
            if (*unit >= 0xD800 && *unit < 0xDC00)
            {
                auto low = readUnit();
                if (low && *low >= 0xDC00 && *low < 0xE000)
                {
                    appendUTF8(0x10000 + ((*unit - 0xD800) << 10) + (*low - 0xDC00), converted);
                    continue;
                }
                appendUTF8(replacement, converted);
                lookahead = low;
            }
            else if (*unit >= 0xDC00 && *unit < 0xE000)
                appendUTF8(replacement, converted);
            else
                appendUTF8(*unit, converted);
        }
        if (converted.empty())
            return false;
        BufferBase::set(converted.data(), converted.size(), 0);
        return true;
    }
};

/// The parts of an Office Open XML package are encoded in UTF-8 or UTF-16 (ECMA-376 Part 2, section 6.2.5). `XMLPullParser` works
/// with UTF-8, so a UTF-16 part is detected by its byte order mark or by its first character `<` (a NUL byte cannot appear in
/// a UTF-8 XML document), and converted.
/// The byte order mark of UTF-8 is removed.
std::unique_ptr<ReadBuffer> decodeXMLPart(std::unique_ptr<ReadBuffer> in)
{
    String prefix(4, '\0');
    prefix.resize(in->read(prefix.data(), prefix.size()));

    bool utf16 = false;
    bool big_endian = false;
    size_t skip = 0;
    if (prefix.starts_with("\xFF\xFE"))
    {
        utf16 = true;
        skip = 2;
    }
    else if (prefix.starts_with("\xFE\xFF"))
    {
        utf16 = true;
        big_endian = true;
        skip = 2;
    }
    else if (prefix.starts_with(std::string_view("<\0", 2)))
    {
        utf16 = true;
    }
    else if (prefix.starts_with(std::string_view("\0<", 2)))
    {
        utf16 = true;
        big_endian = true;
    }
    else if (prefix.starts_with("\xEF\xBB\xBF"))
    {
        skip = 3;
    }

    auto result = std::make_unique<ConcatReadBuffer>(std::make_unique<ReadBufferFromOwnString>(prefix.substr(skip)), std::move(in));
    if (utf16)
        return std::make_unique<UTF16ToUTF8ReadBuffer>(std::move(result), big_endian);
    return result;
}

/// Reads the text of a rich text element (`<si>` of the shared strings or `<is>` of an inline string):
/// the text of the `<t>` elements, including the ones in the rich text runs `<r>`, but not in the phonetic runs `<rPh>`.
/// The runs are traversed iteratively (the loop simply descends into them), so that deep nesting cannot exhaust the stack.
/// The escape sequences `_xHHHH_` are decoded in each `<t>` separately, so that a literal text split between runs
/// cannot form an escape sequence.
void readRichText(XMLPullParser & parser, String & out)
{
    String run;
    size_t target_depth = parser.depth() - 1;
    while (parser.depth() > target_depth)
    {
        auto event = parser.next();
        if (event == Event::End)
            throw Exception(ErrorCodes::INCORRECT_DATA, "Unexpected end of an XLSX part");
        if (event != Event::StartElement)
            continue;
        if (parser.name() == "t")
        {
            run.clear();
            parser.readElementText(run);
            decodeOOXMLEscapes(run);
            out += run;
        }
        else if (parser.name() == "r")
            continue; /// The children of the run are read by this loop.
        else
            parser.skipElement();
    }
}

/// Iterates over the children of the element that has just been started, calling `callback` on each child element after it is started.
/// The callback must consume the child element completely (for example, by calling `skipElement`).
template <typename Callback>
void forEachChildElement(XMLPullParser & parser, Callback && callback)
{
    size_t depth = parser.depth();
    while (parser.depth() >= depth)
    {
        auto event = parser.next();
        if (event == Event::End)
            throw Exception(ErrorCodes::INCORRECT_DATA, "Unexpected end of an XLSX part");
        if (event == Event::StartElement)
        {
            callback();
            chassert(parser.depth() == depth);
        }
    }
}

/// Calls `callback` on each child element of the root element of the part.
template <typename Callback>
void forEachTopLevelElement(XMLPullParser & parser, Callback && callback)
{
    while (true)
    {
        auto event = parser.next();
        if (event == Event::End)
            return;
        if (event == Event::StartElement && parser.depth() == 1)
        {
            forEachChildElement(parser, callback);
            return;
        }
    }
}


class XLSXWorkbook
{
public:
    explicit XLSXWorkbook(std::string_view data)
        : archive(std::make_shared<ZipArchiveReader>(
              "XLSX",
              [data]() -> std::unique_ptr<SeekableReadBuffer> { return std::make_unique<ReadBufferFromMemory>(data); },
              data.size()))
    {
    }

    std::unique_ptr<ISheetReader> openSheet(const String & sheet);

private:
    std::unique_ptr<ReadBuffer> readPart(const String & path)
    {
        return decodeXMLPart(archive->readFile(path, /* throw_on_not_found= */ true));
    }

    UnorderedMapWithMemoryTracking<String, Relationship> readRelationships(const String & part);
    std::shared_ptr<const VectorWithMemoryTracking<String>> readSharedStrings(const String & path);
    VectorWithMemoryTracking<NumberFormatKind> readStyles(const String & path);

    std::shared_ptr<ZipArchiveReader> archive;
};


class XLSXSheetReader final : public ISheetReader
{
public:
    XLSXSheetReader(
        std::unique_ptr<ReadBuffer> in_,
        std::shared_ptr<const VectorWithMemoryTracking<String>> shared_strings_,
        VectorWithMemoryTracking<NumberFormatKind> style_kinds_,
        bool date1904_)
        : in(std::move(in_))
        , parser(*in)
        , shared_strings(std::move(shared_strings_))
        , style_kinds(std::move(style_kinds_))
        , date1904(date1904_)
    {
        findSheetData();
    }

    bool readRow(Row & row) override;
    [[nodiscard]] std::optional<CellRange> getDimension() const override { return dimension; }
    [[nodiscard]] bool isDate1904() const override { return date1904; }

    void setDimension(const CellRange & dimension_) { dimension = dimension_; }

private:
    void findSheetData();
    void readCell(Cell & cell, UInt32 & column);

    std::unique_ptr<ReadBuffer> in;
    XMLPullParser parser;
    std::shared_ptr<const VectorWithMemoryTracking<String>> shared_strings;
    VectorWithMemoryTracking<NumberFormatKind> style_kinds;
    bool date1904;

    std::optional<CellRange> dimension;
    bool finished = false;
    std::optional<UInt64> last_row_index;

    String value;
    String cell_type;
};


UnorderedMapWithMemoryTracking<String, Relationship> XLSXWorkbook::readRelationships(const String & part)
{
    UnorderedMapWithMemoryTracking<String, Relationship> result;
    auto path = relationshipsPath(part);
    if (!archive->fileExists(path))
        return result;

    auto in = readPart(path);
    XMLPullParser parser(*in);
    forEachTopLevelElement(parser, [&]
    {
        if (parser.name() == "Relationship")
        {
            const auto * id = parser.getAttribute("Id");
            const auto * type = parser.getAttribute("Type");
            const auto * target = parser.getAttribute("Target");
            const auto * target_mode = parser.getAttribute("TargetMode");
            if (id && type && target && !(target_mode && *target_mode == "External"))
                result[*id] = Relationship{*type, resolvePartPath(part, *target)};
        }
        parser.skipElement();
    });
    return result;
}

std::shared_ptr<const VectorWithMemoryTracking<String>> XLSXWorkbook::readSharedStrings(const String & path)
{
    auto result = std::make_shared<VectorWithMemoryTracking<String>>();
    auto in = readPart(path);
    XMLPullParser parser(*in);
    forEachTopLevelElement(parser, [&]
    {
        if (parser.name() == "si")
        {
            String & str = result->emplace_back();
            readRichText(parser, str);
        }
        else
            parser.skipElement();
    });
    return result;
}

VectorWithMemoryTracking<NumberFormatKind> XLSXWorkbook::readStyles(const String & path)
{
    UnorderedMapWithMemoryTracking<UInt64, String> custom_formats;
    VectorWithMemoryTracking<UInt64> cell_format_ids;

    auto in = readPart(path);
    XMLPullParser parser(*in);
    forEachTopLevelElement(parser, [&]
    {
        if (parser.name() == "numFmts")
        {
            forEachChildElement(parser, [&]
            {
                const auto * id = parser.getAttribute("numFmtId");
                const auto * code = parser.getAttribute("formatCode");
                UInt64 id_value = 0;
                if (id && code && parseUInt(*id, id_value))
                    custom_formats[id_value] = *code;
                parser.skipElement();
            });
        }
        else if (parser.name() == "cellXfs")
        {
            forEachChildElement(parser, [&]
            {
                UInt64 id_value = 0;
                if (parser.name() == "xf")
                {
                    const auto * id = parser.getAttribute("numFmtId");
                    if (id && !parseUInt(*id, id_value))
                        id_value = 0;
                    cell_format_ids.push_back(id_value);
                }
                parser.skipElement();
            });
        }
        else
            parser.skipElement();
    });

    VectorWithMemoryTracking<NumberFormatKind> result;
    result.reserve(cell_format_ids.size());
    for (UInt64 id : cell_format_ids)
    {
        auto it = custom_formats.find(id);
        result.push_back(classifyNumberFormat(static_cast<UInt32>(id), it == custom_formats.end() ? std::string_view{} : it->second));
    }
    return result;
}

std::unique_ptr<ISheetReader> XLSXWorkbook::openSheet(const String & sheet)
{
    auto package_relationships = readRelationships("");
    String workbook_path;
    for (const auto & [_, relationship] : package_relationships)
        if (hasRelationshipType(relationship, "/officeDocument"))
            workbook_path = relationship.target;
    if (workbook_path.empty())
        throw Exception(ErrorCodes::INCORRECT_DATA, "The file is not an XLSX workbook: the package does not have the main document");

    auto workbook_relationships = readRelationships(workbook_path);

    bool date1904 = false;
    VectorWithMemoryTracking<SheetInfo> sheets;
    VectorWithMemoryTracking<String> sheet_paths;
    {
        auto in = readPart(workbook_path);
        XMLPullParser parser(*in);
        forEachTopLevelElement(parser, [&]
        {
            if (parser.name() == "workbookPr")
            {
                date1904 = parseBoolAttribute(parser.getAttribute("date1904"));
                parser.skipElement();
            }
            else if (parser.name() == "sheets")
            {
                forEachChildElement(parser, [&]
                {
                    if (parser.name() == "sheet")
                    {
                        const auto * name = parser.getAttribute("name");
                        const auto * state = parser.getAttribute("state");
                        const auto * id = parser.getAttribute("id");
                        SheetInfo info;
                        info.name = name ? *name : "";
                        /// The sheet name is an `ST_Xstring`, so it can contain `_xHHHH_` escapes.
                        decodeOOXMLEscapes(info.name);
                        info.is_visible = !state || *state == "visible";
                        String path;
                        if (id)
                        {
                            auto it = workbook_relationships.find(*id);
                            if (it != workbook_relationships.end())
                            {
                                info.is_worksheet = hasRelationshipType(it->second, "/worksheet");
                                path = it->second.target;
                            }
                        }
                        if (path.empty())
                            info.is_worksheet = false;
                        sheets.push_back(std::move(info));
                        sheet_paths.push_back(std::move(path));
                    }
                    parser.skipElement();
                });
            }
            else
                parser.skipElement();
        });
    }

    size_t sheet_index = selectSheet(sheets, sheet);

    std::shared_ptr<const VectorWithMemoryTracking<String>> shared_strings = std::make_shared<VectorWithMemoryTracking<String>>();
    VectorWithMemoryTracking<NumberFormatKind> style_kinds;
    for (const auto & [_, relationship] : workbook_relationships)
    {
        if (hasRelationshipType(relationship, "/sharedStrings"))
            shared_strings = readSharedStrings(relationship.target);
        else if (hasRelationshipType(relationship, "/styles"))
            style_kinds = readStyles(relationship.target);
    }

    const String & sheet_path = sheet_paths[sheet_index];
    auto reader = std::make_unique<XLSXSheetReader>(readPart(sheet_path), shared_strings, style_kinds, date1904);
    if (!reader->getDimension())
    {
        /// The `dimension` element is optional. Without it, find the leftmost used column with a separate pass over the sheet,
        /// so that the default range starts at the same column as when the element is present.
        XLSXSheetReader scanner(readPart(sheet_path), std::move(shared_strings), std::move(style_kinds), date1904);
        if (auto first_column = findFirstUsedColumn(scanner))
            reader->setDimension(CellRange{.first_row = 0, .first_column = *first_column, .last_row = {}, .last_column = {}});
    }
    return reader;
}


void XLSXSheetReader::findSheetData()
{
    while (true)
    {
        auto event = parser.next();
        if (event == Event::End)
        {
            finished = true;
            return;
        }
        if (event != Event::StartElement || parser.depth() != 2)
            continue;

        if (parser.name() == "sheetData")
            return;

        if (parser.name() == "dimension")
        {
            if (const auto * ref = parser.getAttribute("ref"))
            {
                /// The dimension is only a hint, so ignore it if it is malformed.
                std::optional<UInt64> row;
                std::optional<UInt32> column;
                std::string_view first = std::string_view(*ref).substr(0, ref->find(':'));
                if (parseCellReference(first, row, column) && row && column)
                    dimension = CellRange{.first_row = *row, .first_column = *column, .last_row = {}, .last_column = {}};
            }
        }
        parser.skipElement();
    }
}

void XLSXSheetReader::readCell(Cell & cell, UInt32 & column)
{
    cell.reset();

    if (const auto * ref = parser.getAttribute("r"))
    {
        std::optional<UInt64> ref_row;
        std::optional<UInt32> ref_column;
        if (!parseCellReference(*ref, ref_row, ref_column) || !ref_column)
            throw Exception(ErrorCodes::INCORRECT_DATA, "Invalid cell reference '{}' in an XLSX sheet", *ref);
        column = *ref_column;
    }

    const auto * type_attribute = parser.getAttribute("t");
    cell_type = type_attribute ? *type_attribute : "n";

    UInt64 style = 0;
    if (const auto * style_attribute = parser.getAttribute("s"))
        if (!parseUInt(*style_attribute, style))
            style = 0;

    bool has_value = false;
    /// The text of `<is>` is decoded by `readRichText`, the text of `<v>` is not.
    bool value_is_rich_text = false;
    value.clear();
    forEachChildElement(parser, [&]
    {
        if (parser.name() == "v")
        {
            parser.readElementText(value);
            has_value = true;
        }
        else if (parser.name() == "is")
        {
            readRichText(parser, value);
            has_value = true;
            value_is_rich_text = true;
        }
        else
            parser.skipElement();
    });

    if (!has_value)
        return;

    if (cell_type == "s")
    {
        UInt64 index = 0;
        if (!parseUInt(value, index) || index >= shared_strings->size())
            throw Exception(ErrorCodes::INCORRECT_DATA, "Invalid shared string index '{}' in an XLSX sheet", value);
        cell.type = CellType::String;
        cell.text = (*shared_strings)[index];
    }
    else if (cell_type == "inlineStr" || cell_type == "str")
    {
        cell.type = CellType::String;
        cell.text = std::move(value);
        if (!value_is_rich_text)
            decodeOOXMLEscapes(cell.text);
    }
    else if (cell_type == "b")
    {
        /// A cell without a cached value is empty, like a number without a value.
        if (value.empty())
            return;
        /// The lexical representations of `xsd:boolean`. Anything else is a corrupted file: do not read it as `false`.
        if (value == "1" || value == "true")
            cell.number = 1;
        else if (value == "0" || value == "false")
            cell.number = 0;
        else
            throw Exception(ErrorCodes::INCORRECT_DATA, "Invalid boolean value '{}' in an XLSX sheet", value);
        cell.type = CellType::Bool;
    }
    else if (cell_type == "e")
    {
        cell.type = CellType::Error;
        cell.text = std::move(value);
    }
    else if (cell_type == "d")
    {
        /// A date in the ISO 8601 format (used by the strict variant of Office Open XML).
        /// Convert it to a serial date, like the dates stored as numbers, so it is inferred and read as a date.
        if (parseISO8601Cell(value, date1904, cell))
        {
            /// The number format tells whether a date with the time `00:00:00` is meant to be a date or a date and time.
            if (cell.format != NumberFormatKind::Time && style < style_kinds.size()
                && (style_kinds[style] == NumberFormatKind::Date || style_kinds[style] == NumberFormatKind::DateTime))
                cell.format = style_kinds[style];
        }
        else
        {
            /// The date cannot be represented as a serial date. Keep it as a string:
            /// ClickHouse parses such strings into the date and time types.
            cell.type = CellType::String;
            cell.text = std::move(value);
        }
    }
    else
    {
        if (value.empty())
            return;
        if (!parseDouble(value, cell.number))
            throw Exception(ErrorCodes::INCORRECT_DATA, "Cannot parse the number '{}' in an XLSX sheet", value);
        cell.type = CellType::Number;
        cell.format = style < style_kinds.size() ? style_kinds[style] : NumberFormatKind::Number;
        cell.text = std::move(value);
    }
}

bool XLSXSheetReader::readRow(Row & row)
{
    while (!finished)
    {
        auto event = parser.next();
        if (event == Event::End)
        {
            finished = true;
            break;
        }
        if (event == Event::EndElement && parser.depth() == 1)
        {
            /// The end of `sheetData`.
            finished = true;
            break;
        }
        if (event != Event::StartElement)
            continue;
        if (parser.name() != "row")
        {
            parser.skipElement();
            continue;
        }

        UInt64 index = last_row_index ? *last_row_index + 1 : 0;
        if (const auto * ref = parser.getAttribute("r"))
        {
            if (!parseUInt(*ref, index) || index == 0)
                throw Exception(ErrorCodes::INCORRECT_DATA, "Invalid row number '{}' in an XLSX sheet", *ref);
            --index;
        }
        last_row_index = index;
        row.index = index;

        size_t num_cells = 0;
        UInt32 column = 0;
        forEachChildElement(parser, [&]
        {
            if (parser.name() != "c")
            {
                parser.skipElement();
                return;
            }
            if (num_cells == row.cells.size())
                row.cells.emplace_back();
            auto & [cell_column, cell] = row.cells[num_cells];
            readCell(cell, column);
            cell_column = column;
            ++column;
            ++num_cells;
        });
        row.cells.resize(num_cells);

        if (num_cells)
            return true;
    }
    return false;
}

}

std::unique_ptr<ISheetReader> openXLSXSheet(std::string_view data, const String & sheet)
{
    XLSXWorkbook workbook(data);
    return workbook.openSheet(sheet);
}

}

}
