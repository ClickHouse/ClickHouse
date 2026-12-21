#include <Storages/KDB/KDBFormat.h>

#include <Common/Exception.h>
#include <Common/FailPoint.h>

#include <base/unaligned.h>

#include <optional>


namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int INCORRECT_DATA;
    extern const int LOGICAL_ERROR;
    extern const int NOT_IMPLEMENTED;
}

namespace FailPoints
{
    extern const char kdb_pause_before_header_of_column_is_read[];
}

namespace KDB
{

namespace
{

constexpr size_t max_object_depth = 64;
/// In the files of enumerations of kdb+ before 3.6, the name of the list of symbols is in the header,
/// and the place of the attribute is known only for a name that is not longer than this.
constexpr size_t max_old_enum_domain_length = 9;
/// Where the header of such an enumeration has the attribute.
constexpr size_t old_enum_attribute_offset = 11;

/// The number of the rows of a column as the index of its attribute tells it, if it does: the index is after the rows,
/// so a number of rows in the header that is not the one of the index makes a part of the index be read as rows.
/// Nothing for `u#`: its index is a hash table, without a number.
/// The number of the rows in the header is not more than the file has room for, so the sizes do not overflow.
std::optional<UInt64> countRowsOfIndex(FileReader & file, const ColumnFileInfo & info)
{
    UInt64 file_size = file.size();
    UInt64 size_after_rows = file_size - info.data_offset - info.header_count * info.item_size;
    char count[8];

    if (info.attribute == Attribute::Parted)
    {
        /// The file ends with the first rows of the groups and, after them, the number of the rows.
        if (size_after_rows < sizeof(count))
            return {};
        file.read(file_size - sizeof(count), count, sizeof(count));
        return unalignedLoadLittleEndian<UInt64>(count);
    }

    if (info.attribute == Attribute::Grouped)
    {
        /// The file ends with the rows of every group: a list of as many items of 8 bytes as the column has rows,
        /// with the number of the items in the last 8 bytes of its header of 16 bytes.
        UInt64 rows_of_groups_size = 16 + 8 * info.header_count;
        if (size_after_rows < rows_of_groups_size)
            return {};
        file.read(file_size - rows_of_groups_size + 8, count, sizeof(count));
        return unalignedLoadLittleEndian<UInt64>(count);
    }

    return {};
}

UInt64 countRows(FileReader & file, const ColumnFileInfo & info)
{
    /// The header is read by now, and the size of the file is asked for after that: it is not the size that the file had
    /// when it was opened. An `INSERT` that appends to a column with an index cuts the index off, then removes the attribute
    /// from the header, and then writes the rows. So a header without the attribute tells that the file ends with rows
    /// from then on, while the size from before the header could be the one with the index: its bytes would be counted as rows.
    /// A header with the attribute tells the number of the rows itself, and it is changed only after the attribute is removed.
    file.refreshSize();
    if (file.size() < info.data_offset)
        throw Exception(ErrorCodes::INCORRECT_DATA,
            "The file {} is too short: it has {} bytes, and its rows start after {} bytes", file.getPath(), file.size(), info.data_offset);

    UInt64 size = file.size() - info.data_offset;
    UInt64 capacity = size / info.item_size;
    if (info.attribute == Attribute::Unique || info.attribute == Attribute::Parted || info.attribute == Attribute::Grouped)
    {
        /// An index follows the items, so the end of the file does not tell where they end. The header does.
        if (info.header_count > capacity)
            throw Exception(ErrorCodes::INCORRECT_DATA,
                "The file {} is too short: its header tells about {} rows, and it has room for {}",
                file.getPath(), info.header_count, capacity);

        /// The header is not the only one that tells it for `p#` and `g#`. A file where the two numbers differ is not read:
        /// a part of its index would be taken for rows, or a part of its rows would be left out.
        if (info.attribute != Attribute::Unique && countRowsOfIndex(file, info) != info.header_count)
            throw Exception(ErrorCodes::INCORRECT_DATA,
                "The file {} tells about {} rows in its header, and it does not end as the index of the attribute `{}#` of that many rows does",
                file.getPath(), info.header_count, info.attribute == Attribute::Parted ? 'p' : 'g');
        return info.header_count;
    }

    /// The rows go up to the end of the file. A file that ends in the middle of a row was cut, or something was added to it:
    /// the rows before it are not taken for the table, because a part of the table is lost.
    if (size % info.item_size)
        throw Exception(ErrorCodes::INCORRECT_DATA,
            "The file {} ends in the middle of a row: it has {} bytes after its header, and a row takes {} bytes",
            file.getPath(), size, static_cast<UInt32>(info.item_size));
    return capacity;
}

[[noreturn]] void throwTruncated(const String & path)
{
    throw Exception(ErrorCodes::INCORRECT_DATA, "The file {} is cut in the middle of an object", path);
}

std::string_view take(std::string_view & in, size_t size, const String & path)
{
    if (in.size() < size)
        throwTruncated(path);
    std::string_view res = in.substr(0, size);
    in.remove_prefix(size);
    return res;
}

std::string_view takeName(std::string_view & in, const String & path)
{
    size_t end = in.find('\0');
    if (end == std::string_view::npos)
        throwTruncated(path);
    std::string_view res = in.substr(0, end);
    in.remove_prefix(end + 1);
    return res;
}

Object parseObject(std::string_view & in, size_t depth, const String & path)
{
    if (depth > max_object_depth)
        throw Exception(ErrorCodes::INCORRECT_DATA, "The file {} has objects that are nested too deep", path);

    Object res;
    Int8 type = static_cast<Int8>(take(in, 1, path)[0]);

    if (type < 0)
    {
        res.type = static_cast<UInt8>(-static_cast<Int32>(type));
        res.is_atom = true;
        res.count = 1;
        if (res.type == TypeCode::Symbol)
        {
            res.symbols.push_back(takeName(in, path));
            return res;
        }
        size_t size = valueSize(res.type);
        if (!size)
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "The file {} has a value of an unsupported type: {}", path, typeName(res.type));
        res.data = take(in, size, path);
        return res;
    }

    res.type = static_cast<UInt8>(type);

    if (res.type == TypeCode::Dict || res.type == TypeCode::SortedDict)
    {
        res.type = TypeCode::Dict;
        res.count = 2;
        res.items.push_back(parseObject(in, depth + 1, path));
        res.items.push_back(parseObject(in, depth + 1, path));
        return res;
    }

    if (res.type >= TypeCode::EnumFirst && res.type <= TypeCode::EnumLast)
    {
        /// The number of the type tells which list of symbols it is in the process of kdb+ that wrote the file,
        /// so the name of the list is written as well.
        res.type = TypeCode::EnumFirst;
        res.enum_domain = takeName(in, path);
        res.attribute = static_cast<UInt8>(take(in, 1, path)[0]);
        Int32 count = unalignedLoadLittleEndian<Int32>(take(in, 4, path).data());
        if (count < 0 || static_cast<size_t>(count) > in.size() / 4)
            throwTruncated(path);
        res.count = count;
        res.data = take(in, res.count * 4, path);
        return res;
    }

    res.attribute = static_cast<UInt8>(take(in, 1, path)[0]);

    if (res.type == TypeCode::Table)
    {
        res.count = 1;
        res.items.push_back(parseObject(in, depth + 1, path));
        if (res.items[0].type != TypeCode::Dict)
            throw Exception(ErrorCodes::INCORRECT_DATA, "The file {} has a table that is not made of a dictionary", path);
        return res;
    }

    size_t value_size = valueSize(res.type);
    if (res.type != TypeCode::List && res.type != TypeCode::Symbol && !value_size)
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "The file {} has an object of an unsupported type: {}", path, typeName(res.type));

    Int32 count = unalignedLoadLittleEndian<Int32>(take(in, 4, path).data());
    /// Every item takes at least one byte.
    if (count < 0 || static_cast<size_t>(count) > in.size())
        throwTruncated(path);
    res.count = count;

    if (res.type == TypeCode::List)
    {
        /// No memory is reserved by the number of items that the file tells: an item in memory is much larger than
        /// the byte that it takes in a file at least, and the number is not trusted until the items are there.
        for (size_t i = 0; i < res.count; ++i)
            res.items.push_back(parseObject(in, depth + 1, path));
    }
    else if (res.type == TypeCode::Symbol)
    {
        /// No memory is reserved by the number of names that the file tells either: a name in memory is larger
        /// than the byte that it takes in a file at least.
        for (size_t i = 0; i < res.count; ++i)
            res.symbols.push_back(takeName(in, path));
    }
    else
    {
        res.data = take(in, res.count * value_size, path);
    }
    return res;
}

/// A page of 4096 bytes, which describes the file in its last 16 bytes.
String makeFilePage(UInt8 flag, UInt8 type, UInt64 rows, const String & name, UInt8 attribute = Attribute::None)
{
    String page(file_page_size, '\0');
    page[0] = static_cast<char>(0xFD);
    page[1] = 0x20;
    memcpy(page.data() + file_header_size, name.data(), name.size());
    char * description = page.data() + file_page_description_offset;
    description[0] = static_cast<char>(0xFD);
    description[1] = static_cast<char>(flag);
    description[2] = static_cast<char>(type);
    description[3] = static_cast<char>(attribute);
    unalignedStoreLittleEndian<UInt64>(description + 8, rows);
    return page;
}

}


ColumnFileInfo readColumnFileInfo(FileReader & file)
{
    /// For a test: the file is opened, and nothing of it is read yet.
    FailPointInjection::pauseFailPoint(FailPoints::kdb_pause_before_header_of_column_is_read);

    const String & path = file.getPath();
    UInt64 size = file.size();
    if (size < 2)
        throw Exception(ErrorCodes::INCORRECT_DATA, "The file {} is too short for a kdb+ file", path);

    ColumnFileInfo info;

    /// The header is read by itself, and not as a part of a page of the file (`view`): every thread of a query opens
    /// the files of the columns that it reads, and the values of most columns are then read right to their place.
    char head_buffer[file_header_size];
    size_t head_size = std::min<UInt64>(size, file_header_size);
    file.read(0, head_buffer, head_size);
    std::string_view head(head_buffer, head_size);
    UInt8 first = static_cast<UInt8>(head[0]);
    UInt8 second = static_cast<UInt8>(head[1]);

    if (first == 0xFF && second == 0x01)
    {
        info.layout = ColumnLayout::Serialized;
        return info;
    }

    if (first == 0xFE && second == 0x20)
    {
        if (size < file_header_size)
            throw Exception(ErrorCodes::INCORRECT_DATA, "The file {} is too short for a kdb+ file", path);

        UInt8 type = static_cast<UInt8>(head[2]);
        if (valueSize(type))
        {
            info.layout = ColumnLayout::Values;
            info.type = type;
            info.item_size = static_cast<UInt8>(valueSize(type));
        }
        else if (type >= TypeCode::NestedFirst && type <= TypeCode::NestedLast && valueSize(type - TypeCode::AnyMap))
        {
            info.layout = ColumnLayout::Nested;
            info.type = type - TypeCode::AnyMap;
            info.item_size = 8;
        }
        else
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "The file {} has values of an unsupported type: {}", path, typeName(type));

        info.attribute = static_cast<UInt8>(head[3]);
        info.attribute_offset = 3;
        info.count_offset = 8;
        info.header_count = unalignedLoadLittleEndian<UInt64>(head.data() + 8);
        info.data_offset = file_header_size;
        info.rows = countRows(file, info);
        return info;
    }

    if (first == 0xFD && second == 0x20)
    {
        if (size < file_page_size)
            throw Exception(ErrorCodes::INCORRECT_DATA, "The file {} is too short for a kdb+ file", path);

        char page[file_page_size];
        file.read(0, page, file_page_size);

        std::string_view name_area(page + file_header_size, 256);
        String name(name_area.substr(0, name_area.find('\0')));

        const char * description = page + file_page_description_offset;
        UInt8 flag = static_cast<UInt8>(description[1]);
        UInt8 type = static_cast<UInt8>(description[2]);

        if (static_cast<UInt8>(description[0]) != 0xFD)
            throw Exception(ErrorCodes::INCORRECT_DATA, "The file {} has an incorrect header", path);

        if (flag == 1 && type == TypeCode::AnyMap)
        {
            info.layout = ColumnLayout::AnyMap;
        }
        else if (flag == 0 && type >= TypeCode::EnumFirst && type <= TypeCode::EnumLast)
        {
            info.layout = ColumnLayout::Enum;
            info.enum_domain = name;
        }
        else
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "The file {} has values of an unsupported type: {}", path, typeName(type));

        info.type = type;
        info.item_size = 8;
        info.attribute = static_cast<UInt8>(description[3]);
        info.attribute_offset = file_page_description_offset + 3;
        info.count_offset = file_page_description_offset + 8;
        info.header_count = unalignedLoadLittleEndian<UInt64>(description + 8);
        info.data_offset = file_page_size;
        info.rows = countRows(file, info);
        return info;
    }

    if (first == 0xFE)
    {
        /// An enumeration of kdb+ before 3.6: the name of the list of symbols, the attribute, the number of rows, indices of 4 bytes.
        std::string_view name_area = head.substr(1);
        size_t name_length = name_area.find('\0');
        if (size < file_header_size + 8 || name_length == std::string_view::npos || name_length == 0)
            throw Exception(ErrorCodes::INCORRECT_DATA, "The file {} has an incorrect header", path);
        if (name_length > max_old_enum_domain_length)
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "The file {} is an enumeration in the format of kdb+ before 3.6 with a long name of the list of symbols, which is not supported", path);

        info.layout = ColumnLayout::Enum;
        info.type = TypeCode::EnumFirst;
        info.item_size = 4;
        info.enum_domain = String(name_area.substr(0, name_length));
        info.attribute = static_cast<UInt8>(head[old_enum_attribute_offset]);
        info.attribute_offset = old_enum_attribute_offset;
        info.count_offset = file_header_size;
        char count_buffer[8];
        file.read(file_header_size, count_buffer, sizeof(count_buffer));
        info.header_count = unalignedLoadLittleEndian<UInt64>(count_buffer);
        info.data_offset = file_header_size + 8;
        info.rows = countRows(file, info);
        return info;
    }

    if (first == 0xFF && second == 0x20)
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "The file {} is in the format of kdb+ 2, which is not supported", path);

    throw Exception(ErrorCodes::INCORRECT_DATA, "The file {} is not a file of a kdb+ table, or it is in a format that is not supported", path);
}

String makeValuesFileHeader(UInt8 type, UInt64 rows, UInt8 attribute)
{
    String header(file_header_size, '\0');
    header[0] = static_cast<char>(0xFE);
    header[1] = 0x20;
    header[2] = static_cast<char>(type);
    header[3] = static_cast<char>(attribute);
    unalignedStoreLittleEndian<UInt64>(header.data() + 8, rows);
    return header;
}

String makeEnumFileHeader(const String & domain, UInt64 rows, UInt8 attribute)
{
    return makeFilePage(0, TypeCode::EnumFirst, rows, domain, attribute);
}

String makeAnyMapFileHeader(UInt64 rows)
{
    return makeFilePage(1, TypeCode::AnyMap, rows, {});
}

String makeAnyMapArenaHeader()
{
    return makeFilePage(0, TypeCode::Byte, 0, {});
}

String makeOldEnumFileHeader(const String & domain, UInt64 rows, UInt8 attribute)
{
    /// The name comes from the header of a file in this format, so it fits.
    if (domain.empty() || domain.size() > max_old_enum_domain_length)
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "The name of the list of symbols '{}' does not fit into the header of an enumeration in the format of kdb+ before 3.6", domain);

    String header(file_header_size + 8, '\0');
    header[0] = static_cast<char>(0xFE);
    memcpy(header.data() + 1, domain.data(), domain.size());
    header[old_enum_attribute_offset] = static_cast<char>(attribute);
    unalignedStoreLittleEndian<UInt64>(header.data() + file_header_size, rows);
    return header;
}

String makeNestedFileHeader(UInt8 type, UInt64 rows)
{
    return makeValuesFileHeader(static_cast<UInt8>(TypeCode::AnyMap + type), rows);
}


Object parseObjectFile(std::string_view content, const String & path)
{
    if (content.size() < 2 || static_cast<UInt8>(content[0]) != 0xFF || content[1] != 0x01)
        throw Exception(ErrorCodes::INCORRECT_DATA, "The file {} is not a serialized kdb+ object", path);
    content.remove_prefix(2);
    Object res = parseObject(content, 0, path);
    if (content.empty())
        return res;

    /// kdb+ appends to a list in a file without changing the number of the items in its header: the logs of a tickerplant
    /// are lists of no items by their headers, and so are many lists of symbols (`sym`, `.d`) that kdb+ wrote.
    /// So what follows the items of a list is more items of it.
    if (!res.is_atom && res.type == TypeCode::List)
    {
        while (!content.empty())
            res.items.push_back(parseObject(content, 1, path));
        res.count = res.items.size();
        return res;
    }

    if (!res.is_atom && res.type == TypeCode::Symbol)
    {
        while (!content.empty())
            res.symbols.push_back(takeName(content, path));
        res.count = res.symbols.size();
        return res;
    }

    /// Nothing is appended to the other objects this way, so the file is not what kdb+ wrote: it could be written over in part.
    throw Exception(ErrorCodes::INCORRECT_DATA,
        "The file {} has {} bytes after the end of the object that it has. Only a list can have more after its items: "
        "the items that were appended to it",
        path, content.size());
}

String serializeSymbolsFile(const Strings & names)
{
    String res;
    res.resize(symbols_file_header_size);
    res[0] = static_cast<char>(0xFF);
    res[1] = 0x01;
    res[2] = static_cast<char>(TypeCode::Symbol);
    unalignedStoreLittleEndian<UInt32>(res.data() + 4, static_cast<UInt32>(names.size()));
    for (const auto & name : names)
    {
        if (name.contains('\0'))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "A name with a zero byte cannot be a kdb+ symbol");
        res += name;
        res += '\0';
    }
    return res;
}

Strings readSymbolsFile(const IFiles & files, const String & path)
{
    FileReader file(files, path);
    SymbolDomain domain(path, SymbolDomain::Empty{});
    domain.update(file);
    /// The number of names in the header does not tell if the file is complete: kdb+ writes zero there for many tables.
    if (domain.loadedSize() < symbols_file_header_size || domain.loadedSize() != file.size())
        throw Exception(ErrorCodes::INCORRECT_DATA,
            "The file {} is not a complete list of kdb+ symbols: it has {} bytes, and {} of them are a header with names", path, file.size(), domain.loadedSize());

    const auto & names = domain.getNames();
    Strings res;
    res.reserve(names.size());
    for (size_t i = 0; i < names.size(); ++i)
        res.emplace_back(names.getDataAt(i));
    return res;
}

bool isSafeFileName(std::string_view name)
{
    if (name.empty() || name.size() > 255 || name[0] == '.')
        return false;
    for (char c : name)
    {
        /// `#` is in the names of the files that go together with the file of a column.
        if (c == '/' || c == '\\' || c == '#' || static_cast<UInt8>(c) < 0x20 || c == 0x7F)
            return false;
    }
    return true;
}


SymbolDomain::SymbolDomain(const FilesPtr & files_, const String & path_) : files(files_), path(path_), names(ColumnString::create())
{
    FileReader file(*files, path);
    update(file);
}

SymbolDomain::SymbolDomain(const String & path_, Empty) : path(path_), names(ColumnString::create())
{
}

void SymbolDomain::update(FileReader & file)
{
    UInt64 size = file.size();
    if (size <= loaded_size)
        return;

    PODArray<char> buf;
    file.readTo(buf, loaded_size, size - loaded_size);
    parse(buf.data(), buf.size());
}

void SymbolDomain::parse(const char * data, size_t size)
{
    const char * pos = data;
    const char * end = pos + size;

    if (!loaded_size)
    {
        /// The number of symbols in the header is not looked at: kdb+ does not keep it up to date when it appends symbols.
        if (size < symbols_file_header_size || static_cast<UInt8>(pos[0]) != 0xFF || pos[1] != 0x01
            || static_cast<UInt8>(pos[2]) != TypeCode::Symbol)
            throw Exception(ErrorCodes::INCORRECT_DATA, "The file {} is not a list of kdb+ symbols", path);
        pos += symbols_file_header_size;
    }

    while (pos < end)
    {
        const char * name_end = static_cast<const char *>(memchr(pos, 0, end - pos));
        /// A name that is not finished is being written right now.
        if (!name_end)
            break;
        names->insertData(pos, name_end - pos);
        pos = name_end + 1;
    }
    loaded_size += pos - data;
}

}

}
