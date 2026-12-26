#include <Storages/KDB/KDBColumnReader.h>

#include <Columns/ColumnFixedString.h>
#include <Columns/ColumnLowCardinality.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnsNumber.h>
#include <Common/Exception.h>
#include <Common/HashTable/HashMap.h>
#include <Common/NaNUtils.h>
#include <Common/assert_cast.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>
#include <Interpreters/castColumn.h>

#include <base/pathToString.h>
#include <base/unaligned.h>

#include <algorithm>
#include <filesystem>
#include <limits>


namespace DB
{

namespace ErrorCodes
{
    extern const int FILE_DOESNT_EXIST;
    extern const int INCORRECT_DATA;
    extern const int LOGICAL_ERROR;
    extern const int NOT_IMPLEMENTED;
    extern const int TOO_LARGE_ARRAY_SIZE;
    extern const int TYPE_MISMATCH;
}

namespace KDB
{

namespace
{

/// A list at this depth has lists inside, so the rows are deeper than `max_kind_depth`.
constexpr size_t max_depth_to_infer_kind = max_kind_depth - 1;

constexpr UInt64 slot_offset_mask = (1ULL << 56) - 1;

/// The first byte of an object in the file of objects.
constexpr UInt8 arena_long_header = 0xFB;
constexpr UInt8 arena_short_header_flag = 0x80;
constexpr UInt8 arena_atom_base = 0x7F;

/// The position of the null symbol in a serialized enumeration.
constexpr Int32 null_index_32 = std::numeric_limits<Int32>::min();

/// An array of the positions of all symbols of a list takes 4 bytes for a symbol. It is made if the list has
/// not more than this number of symbols for a row that is read at once. See `ColumnReader::makeEnumColumn`.
constexpr UInt64 max_symbols_per_row_for_array_of_positions = 16;

[[noreturn]] void throwKindMismatch(const String & path, UInt8 type, bool is_atom, const ColumnKind & kind, size_t level)
{
    throw Exception(ErrorCodes::TYPE_MISMATCH,
        "A row of the column {} has {} {} at the nesting level {}, while the rows of the column are read as: {}. "
        "A column whose rows have different types cannot be read. "
        "To read the other columns of the table, create a table with the `KDB` engine and list them",
        path, is_atom ? "a value of the type" : "a list of the type", typeName(type), level, kindName(kind));
}

/// An enumeration is read as symbols.
UInt8 getTypeOfValues(const Object & object)
{
    return object.type == TypeCode::EnumFirst ? TypeCode::Symbol : object.type;
}

bool isEmptyVector(const Object & object)
{
    return !object.is_atom && object.type != TypeCode::List && object.count == 0;
}

/// Where the lists of symbols of the enumerations of a serialized object are.
struct SymbolSource
{
    const String & root;
    SymbolDomainCache & domains;
};

void appendSymbols(ColumnBuilder & builder, const Object & object, const SymbolSource & source, const String & path)
{
    if (object.type != TypeCode::EnumFirst)
    {
        for (const auto & symbol : object.symbols)
            builder.appendString(symbol);
        return;
    }

    /// The name of the file with symbols is taken from a file, so it cannot be trusted.
    if (!isSafeFileName(object.enum_domain))
        throw Exception(ErrorCodes::INCORRECT_DATA, "The file {} refers to a list of symbols with an incorrect name", path);

    SymbolDomainPtr domain = source.domains.get(getLocalFiles(), pathToString(pathFromString(source.root) / object.enum_domain));
    for (size_t i = 0; i < object.count; ++i)
    {
        Int32 index = unalignedLoadLittleEndian<Int32>(object.data.data() + i * 4);
        if (index == null_index_32)
        {
            builder.appendString({});
            continue;
        }

        /// The symbol could be appended to the file after the list was loaded.
        if (index >= 0 && static_cast<size_t>(index) >= domain->size())
            domain = source.domains.getWithAppendedSymbols(domain);

        if (index < 0 || static_cast<size_t>(index) >= domain->size())
            throw Exception(ErrorCodes::INCORRECT_DATA,
                "The file {} refers to the symbol {}, which the file {} does not have", path, index, domain->getPath());
        builder.appendString(domain->getNames().getDataAt(index));
    }
}

/// A vector tells the kind by its type, an empty one as well: an empty vector of kdb+ has the type of its values.
/// Only the empty lists without a type, `()`, tell nothing, so the rows are looked through up to the first one that is not such a list.
std::optional<ColumnKind> inferRowKind(const Object & object, size_t depth, const String & path)
{
    if (object.type == TypeCode::Table || object.type == TypeCode::Dict)
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "The rows of the column {} are tables or dictionaries, which is not supported", path);

    if (object.type != TypeCode::List)
        return ColumnKind{getTypeOfValues(object), 1};

    if (depth >= max_depth_to_infer_kind)
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "The rows of the column {} are nested too deep", path);

    /// Any item can be the one that tells: the items before it can be empty lists without a type.
    for (const auto & item : object.items)
    {
        if (auto kind = inferRowKind(item, depth + 1, path))
        {
            ++kind->depth;
            return kind;
        }
    }
    return {};
}

void appendObject(ColumnBuilder & builder, const Object & object, size_t level, const SymbolSource & source, const String & path)
{
    const ColumnKind & kind = builder.getKind();
    size_t remaining_depth = kind.depth - level;

    if (remaining_depth == 0)
    {
        if (!object.is_atom || object.type != kind.type)
            throwKindMismatch(path, object.type, object.is_atom, kind, level);
        if (kind.type == TypeCode::Symbol)
            builder.appendString(object.symbols[0]);
        else
            builder.appendValues(object.data);
        return;
    }

    if (remaining_depth == 1 && getTypeOfValues(object) == kind.type)
    {
        /// A vector of values. A single value is read as a vector of one: kdb+ makes it of a list with one item easily.
        if (kind.type == TypeCode::Char)
        {
            builder.appendString(object.data);
        }
        else if (kind.type == TypeCode::Symbol)
        {
            appendSymbols(builder, object, source, path);
            builder.finishArray(level);
        }
        else
        {
            builder.appendValues(object.data);
            builder.finishArray(level);
        }
        return;
    }

    /// An empty vector of any type is an empty list.
    if (object.type == TypeCode::List || isEmptyVector(object))
    {
        if (remaining_depth == 1)
        {
            /// Only an empty list can be in place of a vector.
            if (!object.items.empty())
                throwKindMismatch(path, object.type, false, kind, level);
            if (kind.type == TypeCode::Char)
                builder.appendString({});
            else
                builder.finishArray(level);
            return;
        }

        for (const auto & item : object.items)
            appendObject(builder, item, level + 1, source, path);
        builder.finishArray(level);
        return;
    }

    throwKindMismatch(path, object.type, object.is_atom, kind, level);
}

}


SymbolDomainPtr SymbolDomainCache::get(const FilesPtr & files, const String & path)
{
    std::lock_guard lock(mutex);
    auto it = domains.find(path);
    if (it != domains.end())
        return it->second;
    if (!files->exists(path))
        throw Exception(ErrorCodes::FILE_DOESNT_EXIST,
            "A column of the kdb+ table has symbols of the list {}, and there is no such file. The lists of symbols are files "
            "in the directory of the database. For a table in a partition of a partitioned database, "
            "specify the directory of the database and the name of the table", path);
    auto domain = std::make_shared<SymbolDomain>(files, path);
    domains.emplace(path, domain);
    return domain;
}

SymbolDomainPtr SymbolDomainCache::getWithAppendedSymbols(const SymbolDomainPtr & domain)
{
    std::lock_guard lock(mutex);
    auto it = domains.find(domain->getPath());
    /// Another column or thread could have loaded them already.
    if (it != domains.end() && it->second->size() > domain->size())
        return it->second;

    /// The list is shared by the columns and the threads that read it now, so it is not changed: it is loaded once more.
    auto updated = std::make_shared<SymbolDomain>(domain->getFiles(), domain->getPath());
    if (updated->size() <= domain->size())
        return domain;
    domains[domain->getPath()] = updated;
    return updated;
}


ColumnBuilder::ColumnBuilder(const ColumnKind & kind_) : kind(kind_)
{
    array_levels = (kind.type == TypeCode::Char && kind.depth > 0) ? kind.depth - 1 : kind.depth;
    reset();
}

void ColumnBuilder::reset()
{
    null_map = nullptr;
    if (kind.type == TypeCode::Symbol && kind.depth == 0)
        values = getDataType(kind, true)->createColumn();
    else if (kind.type == TypeCode::Symbol || (kind.type == TypeCode::Char && kind.depth > 0))
        values = ColumnString::create();
    else
    {
        values = getValueDataType(kind.type)->createColumn();
        if (hasDistinctNull(kind.type))
            null_map = ColumnUInt8::create();
    }

    offsets.clear();
    for (size_t i = 0; i < array_levels; ++i)
        offsets.push_back(ColumnArray::ColumnOffsets::create());
}

void ColumnBuilder::appendValues(std::string_view data)
{
    appendValues(data.data(), data.size() / valueSize(kind.type));
}

void ColumnBuilder::appendValues(const char * data, size_t count)
{
    if (null_map)
    {
        KDB::appendValues(kind.type, data, count, *values, null_map->getData());
    }
    else
    {
        KDB::appendValues(kind.type, data, count, *values, unused_null_map);
        unused_null_map.clear();
    }
}

void ColumnBuilder::appendString(std::string_view value)
{
    values->insertData(value.data(), value.size());
}

void ColumnBuilder::finishArray(size_t level)
{
    finishArray(level, level + 1 == array_levels ? values->size() : offsets[level + 1]->size());
}

void ColumnBuilder::finishArray(size_t level, UInt64 size_below)
{
    if (level >= array_levels)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "There is no level {} of arrays in a column of the kind: {}", level, kindName(kind));
    offsets[level]->getData().push_back(size_below);
}

void ColumnBuilder::reserveStringBytes(size_t bytes)
{
    if (auto * strings = typeid_cast<ColumnString *>(values.get()))
        strings->getChars().reserve(bytes);
}

size_t ColumnBuilder::getStringBytes() const
{
    const auto * strings = typeid_cast<const ColumnString *>(values.get());
    return strings ? strings->getChars().size() : 0;
}

ColumnPtr ColumnBuilder::finish()
{
    ColumnPtr res = std::move(values);
    if (null_map)
        res = ColumnNullable::create(res, std::move(null_map));
    for (size_t level = array_levels; level > 0; --level)
        res = ColumnArray::create(res, std::move(offsets[level - 1]));
    reset();
    return res;
}


std::optional<ColumnKind> inferKind(const Object & object, const String & path)
{
    if (object.is_atom || object.type == TypeCode::Table || object.type == TypeCode::Dict)
        throw Exception(ErrorCodes::NOT_IMPLEMENTED,
            "The column {} is not a list, so it cannot be a column of a table: it has {}", path, typeName(object.type));

    if (object.type != TypeCode::List)
        return ColumnKind{getTypeOfValues(object), 0};

    /// The first row that has a type tells the kind, wherever it is: the rows before it can be empty lists without a type,
    /// and they are read as the empty lists of that kind.
    for (const auto & item : object.items)
        if (auto kind = inferRowKind(item, 0, path))
            return kind;
    return {};
}

UInt64 countColumnRows(const IFiles & files, const String & path)
{
    FileReader file(files, path);
    ColumnFileInfo info = readColumnFileInfo(file);
    if (info.layout != ColumnLayout::Serialized)
        return info.rows;

    PODArray<char> content;
    file.readTo(content, 0, file.size());
    Object object = parseObjectFile(std::string_view(content.data(), content.size()), path);
    if (object.is_atom || object.type == TypeCode::Table || object.type == TypeCode::Dict)
        throw Exception(ErrorCodes::NOT_IMPLEMENTED,
            "The file {} is not a list, so it cannot be a column of a table: it has {}", path, typeName(object.type));
    return object.type == TypeCode::List ? object.items.size() : object.count;
}

ColumnPtr makeColumn(const Object & object, const ColumnKind & kind, const String & path, const String & root, SymbolDomainCache & domains)
{
    ColumnBuilder builder(kind);
    SymbolSource source{root, domains};

    if (object.type == TypeCode::List && !object.is_atom)
    {
        if (kind.depth == 0)
            throwKindMismatch(path, object.type, false, kind, 0);
        for (const auto & item : object.items)
            appendObject(builder, item, 0, source, path);
    }
    else
    {
        if (object.is_atom || kind.depth != 0 || getTypeOfValues(object) != kind.type)
            throwKindMismatch(path, object.type, object.is_atom, kind, 0);
        if (kind.type == TypeCode::Symbol)
            appendSymbols(builder, object, source, path);
        else
            builder.appendValues(object.data);
    }

    return builder.finish();
}


ColumnReader::ColumnReader(
    const FilesPtr & files_, const String & path_, const String & root_, SymbolDomainCache & domains_, std::optional<ColumnKind> hint)
    : files(files_), path(path_), root(root_), domains(domains_), file(*files, path)
{
    info = readColumnFileInfo(file);
    num_rows = info.rows;

    switch (info.layout)
    {
        case ColumnLayout::Values:
        {
            kind = {info.type, 0};
            break;
        }
        case ColumnLayout::Enum:
        {
            /// The name of the file with symbols is taken from a file, so it cannot be trusted.
            if (!isSafeFileName(info.enum_domain))
                throw Exception(ErrorCodes::INCORRECT_DATA, "The file {} refers to a list of symbols with an incorrect name", path);
            kind = {TypeCode::Symbol, 0};
            break;
        }
        case ColumnLayout::Nested:
        {
            kind = {info.type, 1};
            companion.emplace(*files, path + "#");
            /// The file of the values has nothing but the values.
            if (size_t value_size = valueSize(kind.type); companion->size() % value_size)
                throw Exception(ErrorCodes::INCORRECT_DATA,
                    "The file {} ends in the middle of a value: it has {} bytes, and a value takes {} bytes",
                    companion->getPath(), companion->size(), value_size);
            break;
        }
        case ColumnLayout::AnyMap:
        {
            companion.emplace(*files, path + "#");
            char head[2] = {};
            if (companion->size() >= file_page_size)
                companion->read(0, head, sizeof(head));
            if (static_cast<UInt8>(head[0]) != 0xFD || head[1] != 0x20)
                throw Exception(ErrorCodes::INCORRECT_DATA, "The file {} has an incorrect header", companion->getPath());

            /// The first row that has a type tells the kind, wherever it is: the rows before it can be empty lists without a type,
            /// and they are read as the empty lists of that kind. An empty vector has a type, so a column of strings
            /// or of arrays of numbers is told by its first row, whatever it is, and only a column of empty lists without a type
            /// is looked through to its end. It matters: the kind is asked for by every query, and by every block of an insert.
            /// The references of the rows are read by pieces that grow, and not by the pages of the file: the first row
            /// tells the kind in almost every column, and every thread of a query opens the column.
            std::optional<ColumnKind> inferred;
            HashSet<UInt64> lists_without_kind;
            PODArray<UInt64> slots;
            UInt64 piece = 8;
            for (UInt64 row = 0; row < num_rows && !inferred;)
            {
                UInt64 count = std::min(piece, num_rows - row);
                slots.resize(count);
                file.read(info.data_offset + row * 8, reinterpret_cast<char *>(slots.data()), count * 8);
                for (UInt64 i = 0; i < count && !inferred; ++i)
                    inferred = inferArenaKind(unalignedLoadLittleEndian<UInt64>(&slots[i]), 0, lists_without_kind);
                row += count;
                piece = std::min<UInt64>(piece * 2, 1ULL << 15);
            }
            /// If all rows are empty lists without a type, they can be anything.
            kind = inferred ? *inferred : getKindOfEmptyLists(hint);
            kind_is_told = inferred.has_value();
            break;
        }
        case ColumnLayout::Serialized:
        {
            /// The column is made when it is read, so that a column that cannot be read does not prevent from reading the other ones.
            file.readTo(serialized_content, 0, file.size());
            Object object = parseObjectFile(std::string_view(serialized_content.data(), serialized_content.size()), path);
            auto inferred = inferKind(object, path);
            kind = inferred ? *inferred : getKindOfEmptyLists(hint);
            kind_is_told = inferred.has_value();
            num_rows = object.type == TypeCode::List ? object.items.size() : object.count;
            break;
        }
    }
}

ColumnPtr ColumnReader::read(UInt64 offset, UInt64 count, UInt64 max_repeated_objects_size)
{
    if (offset > num_rows || count > num_rows - offset)
        throw Exception(ErrorCodes::INCORRECT_DATA,
            "The column {} has {} rows, and the rows from {} to {} are needed. The columns of the table have different numbers of rows",
            path, num_rows, offset, offset + count);

    switch (info.layout)
    {
        case ColumnLayout::Values:
            return readValues(offset, count);
        case ColumnLayout::Enum:
            return readEnum(offset, count);
        case ColumnLayout::Nested:
            return readNested(offset, count);
        case ColumnLayout::AnyMap:
            return readAnyMap(offset, count, max_repeated_objects_size);
        case ColumnLayout::Serialized:
        {
            if (!serialized_column)
            {
                Object object = parseObjectFile(std::string_view(serialized_content.data(), serialized_content.size()), path);
                serialized_column = makeColumn(object, kind, path, root, domains);
                serialized_content = {};
            }
            return serialized_column->cut(offset, count);
        }
    }
}

ColumnPtr ColumnReader::readValues(UInt64 offset, UInt64 count)
{
    file.readTo(buffer, info.data_offset + offset * info.item_size, count * info.item_size);

    ColumnBuilder builder(kind);
    builder.appendValues(buffer.data(), count);
    return builder.finish();
}

String ColumnReader::readRaw(UInt64 offset, UInt64 count)
{
    if (!hasPlainRows())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "The rows of the column {} are not values of one size", path);
    file.readTo(buffer, info.data_offset + offset * info.item_size, count * info.item_size);
    return String(buffer.data(), count * info.item_size);
}

ColumnPtr ColumnReader::readEnum(UInt64 offset, UInt64 count)
{
    file.readTo(buffer, info.data_offset + offset * info.item_size, count * info.item_size);
    return makeEnumColumn(count, "row", offset);
}

std::optional<String> ColumnReader::getPathOfSymbolsList() const
{
    if (info.layout != ColumnLayout::Enum)
        return {};
    return pathToString(pathFromString(root) / info.enum_domain);
}

void ColumnReader::loadSymbols()
{
    if (info.layout == ColumnLayout::AnyMap)
    {
        /// The names of the symbols of the lists are a file of the column. It is loaded as a whole, once for all readers
        /// of the column. It has the symbols of the rows that are read: the number of them is known by now,
        /// and the file only grows.
        if (!arena_symbols && files->exists(path + "##"))
            arena_symbols = domains.get(files, path + "##");
        return;
    }

    if (info.layout != ColumnLayout::Enum || domain)
        return;

    /// The lists of symbols of a database are in its directory, which is local also when its partitions are not.
    domain = domains.get(getLocalFiles(), *getPathOfSymbolsList());
}

ColumnPtr ColumnReader::makeEnumColumn(UInt64 count, std::string_view what, UInt64 first)
{
    loadSymbols();

    /// The dictionary of the result has only the symbols that the rows have.
    const ColumnString * names = &domain->getNames();
    UInt64 domain_size = domain->size();
    auto keys = ColumnString::create();
    auto positions = ColumnUInt32::create(count);
    auto & positions_data = positions->getData();
    std::optional<UInt32> null_position;

    /// The position of a symbol in the dictionary is found by the number of the symbol: in an array for all symbols
    /// of the list, or in a hash table of the symbols of these rows. The array is faster, and it takes memory by the size
    /// of the list, in every reader. So it is made if the list is not much longer than the rows, and then it is kept
    /// for the next rows: a reader takes memory by what it reads, and not by the size of the list of the database.
    /// If the list becomes longer while the rows are read, it is decided once more: see below.
    bool use_array = !domain_positions.empty() || domain_size <= count * max_symbols_per_row_for_array_of_positions;
    if (use_array && domain_positions.size() < domain_size)
        domain_positions.resize_fill(domain_size);
    PODArray<UInt64> used_indices;
    HashMap<UInt64, UInt32> positions_of_symbols;

    try
    {
        for (size_t i = 0; i < count; ++i)
        {
            Int64 index = 0;
            bool is_null = false;
            if (info.item_size == 8)
            {
                index = unalignedLoadLittleEndian<Int64>(buffer.data() + i * 8);
                is_null = index == std::numeric_limits<Int64>::min();
            }
            else
            {
                index = unalignedLoadLittleEndian<Int32>(buffer.data() + i * 4);
                is_null = index == std::numeric_limits<Int32>::min();
            }

            if (is_null)
            {
                /// The null of a symbol is an empty name.
                if (!null_position)
                {
                    null_position = static_cast<UInt32>(keys->size());
                    keys->insertDefault();
                }
                positions_data[i] = *null_position;
                continue;
            }

            if (index >= 0 && static_cast<UInt64>(index) >= domain_size)
            {
                /// The list of symbols is loaded once for a query, and the file only grows: the symbol could be appended to it
                /// after that, by an `INSERT` or by kdb+, and the rows that were written later refer to it.
                domain = domains.getWithAppendedSymbols(domain);
                names = &domain->getNames();
                domain_size = domain->size();

                if (use_array && domain_size > count * max_symbols_per_row_for_array_of_positions)
                {
                    /// The list can be much longer than the rows now, and the array is not made for such a list:
                    /// the symbols that these rows have got positions for go to the hash table, and the array is released.
                    for (UInt64 used_index : used_indices)
                        positions_of_symbols[used_index] = domain_positions[used_index];
                    used_indices.clear();
                    PaddedPODArray<UInt32>().swap(domain_positions);
                    use_array = false;
                }
                else if (use_array)
                    domain_positions.resize_fill(domain_size);
            }

            if (index < 0 || static_cast<UInt64>(index) >= domain_size)
                throw Exception(ErrorCodes::INCORRECT_DATA,
                    "The {} {} of the column {} refers to the symbol {}, and the file {} has {} symbols",
                    what, first + i, path, index, domain->getPath(), domain_size);

            UInt32 & position = use_array ? domain_positions[index] : positions_of_symbols[index];
            if (!position)
            {
                keys->insertFrom(*names, index);
                position = static_cast<UInt32>(keys->size());
                if (use_array)
                    used_indices.push_back(index);
            }
            positions_data[i] = position - 1;
        }
    }
    catch (...)
    {
        for (UInt64 index : used_indices)
            domain_positions[index] = 0;
        throw;
    }

    for (UInt64 index : used_indices)
        domain_positions[index] = 0;

    auto res = getDataType(kind, true)->createColumn();
    assert_cast<ColumnLowCardinality &>(*res).insertRangeFromDictionaryEncodedColumn(*keys, *positions);
    return res;
}

std::optional<ColumnReader::PartedIndex> ColumnReader::readPartedIndex()
{
    if (getAttribute() != Attribute::Parted)
        return {};

    PartedIndex index;
    std::optional<String> error = readPartedIndexImpl(index);

    /// An `INSERT` removes the attribute before it writes its rows in place of the index, so what was read is the index
    /// if the attribute is still there. Rows are not appended to a compressed file with an index.
    char attribute = 0;
    file.read(info.attribute_offset, &attribute, 1);
    if (static_cast<UInt8>(attribute) != Attribute::Parted)
        return {};

    if (error)
        throw Exception(ErrorCodes::INCORRECT_DATA,
            "The column {} has the attribute `p#`, and its index is not what kdb+ writes: {}. "
            "To read the table without the index, set `use_kdb_sort_order` to 0", path, *error);
    return index;
}

std::optional<String> ColumnReader::readPartedIndexImpl(PartedIndex & index)
{
    /// After the rows, at a multiple of 8 bytes (in the format of kdb+ 3.6 and newer, 8 more bytes later),
    /// there is a vector of the values of the groups with the attribute `u#`: a header of 8 bytes (the type is the third byte,
    /// the attribute is the fourth), the number of the values, and the values, of the same size as the rows are.
    /// What follows is the hash table of that vector, which is not needed here. The file ends with a vector
    /// of `long` with a header of the same form: the first row of every group, and the number of the rows.
    constexpr UInt64 vector_header_size = 16;
    UInt64 file_size = file.size();
    UInt64 end_of_rows = info.data_offset + num_rows * info.item_size;
    UInt64 values_header_offset = (end_of_rows + 7) / 8 * 8 + (info.data_offset == file_page_size ? 8 : 0);
    if (values_header_offset > file_size || file_size - values_header_offset < 2 * vector_header_size + 8)
        return "the file ends before the index";

    char header[vector_header_size];
    file.read(values_header_offset, header, sizeof(header));
    UInt8 type = static_cast<UInt8>(header[2]);
    bool type_is_expected = info.layout == ColumnLayout::Enum
        ? (type >= TypeCode::EnumFirst && type <= TypeCode::EnumLast)
        : type == info.type;
    if (!type_is_expected || static_cast<UInt8>(header[3]) != Attribute::Unique)
        return "there is no vector of the values of the groups after the rows";

    UInt64 groups = unalignedLoadLittleEndian<UInt64>(header + 8);
    if (groups > num_rows || (groups == 0) != (num_rows == 0))
        return fmt::format("it has {} groups for {} rows", groups, num_rows);

    /// Not more than the rows take, so the sizes do not overflow.
    UInt64 values_offset = values_header_offset + vector_header_size;
    UInt64 values_size = groups * info.item_size;
    UInt64 starts_size = (groups + 1) * 8;
    if (file_size - values_offset < values_size || file_size - values_offset - values_size < vector_header_size + starts_size)
        return "the file ends before the end of the index";

    UInt64 starts_header_offset = file_size - starts_size - vector_header_size;
    file.read(starts_header_offset, header, sizeof(header));
    if (static_cast<UInt8>(header[2]) != TypeCode::Long || unalignedLoadLittleEndian<UInt64>(header + 8) != groups + 1)
        return "the file does not end with the first rows of the groups";

    file.readTo(buffer, starts_header_offset + vector_header_size, starts_size);
    index.starts.resize(groups + 1);
    for (UInt64 i = 0; i <= groups; ++i)
        index.starts[i] = unalignedLoadLittleEndian<UInt64>(buffer.data() + i * 8);
    if (index.starts[0] != 0 || index.starts[groups] != num_rows)
        return "the groups are not all rows of the column";
    for (UInt64 i = 0; i < groups; ++i)
        if (index.starts[i] >= index.starts[i + 1])
            return "the groups are not one after another";

    file.readTo(buffer, values_offset, values_size);
    if (info.layout == ColumnLayout::Enum)
    {
        index.values = makeEnumColumn(groups, "group of the index", 0);
    }
    else
    {
        ColumnBuilder builder(kind);
        builder.appendValues(buffer.data(), groups);
        index.values = builder.finish();
    }
    return {};
}

ColumnPtr ColumnReader::readNested(UInt64 offset, UInt64 count)
{
    /// The file has the end of the list of every row, counted in values from the start of the file of values.
    size_t has_previous = offset ? 1 : 0;
    file.readTo(buffer, info.data_offset + (offset - has_previous) * 8, (count + has_previous) * 8);

    size_t value_size = valueSize(kind.type);
    UInt64 max_end = companion->size() / value_size;

    PODArray<UInt64> ends(count + 1);
    ends[0] = has_previous ? unalignedLoadLittleEndian<UInt64>(buffer.data()) : 0;
    for (size_t i = 0; i < count; ++i)
    {
        ends[i + 1] = unalignedLoadLittleEndian<UInt64>(buffer.data() + (i + has_previous) * 8);
        if (ends[i + 1] < ends[i] || ends[i + 1] > max_end)
            throw Exception(ErrorCodes::INCORRECT_DATA,
                "The row {} of the column {} has a list that ends at the value {}, after the list that ends at {}, and the file {} has {} values",
                offset + i, path, ends[i + 1], ends[i], companion->getPath(), max_end);
    }

    UInt64 start = ends[0];
    PODArray<char> values;
    companion->readTo(values, start * value_size, (ends[count] - start) * value_size);

    ColumnBuilder builder(kind);
    if (kind.type == TypeCode::Char)
    {
        builder.reserveStringBytes(values.size());
        for (size_t i = 0; i < count; ++i)
            builder.appendString({values.data() + (ends[i] - start), ends[i + 1] - ends[i]});
    }
    else
    {
        builder.appendValues(values.data(), ends[count] - start);
        for (size_t i = 0; i < count; ++i)
            builder.finishArray(0, ends[i + 1] - start);
    }
    return builder.finish();
}

ColumnReader::ArenaObject ColumnReader::readArenaObject(UInt64 slot)
{
    /// The reference is the offset of the object after the page that the file starts with.
    /// The highest byte tells a list (0) from the other objects (1).
    if ((slot >> 56) > 1)
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "The column {} has a reference of an unsupported form: {}", path, slot);

    UInt64 pos = file_page_size + (slot & slot_offset_mask);
    std::string_view head = companion->viewUpTo(pos, 16);
    if (head.empty())
        throw Exception(ErrorCodes::INCORRECT_DATA, "The column {} refers to an object outside of the file {}", path, companion->getPath());

    ArenaObject res;
    UInt8 lead = static_cast<UInt8>(head[0]);
    if (lead == arena_long_header)
    {
        /// The type, the attribute, and the number of values in 8 bytes.
        if (head.size() < 16)
            throw Exception(ErrorCodes::INCORRECT_DATA, "The file {} is cut in the middle of an object", companion->getPath());
        res.type = static_cast<UInt8>(head[2]);
        res.count = unalignedLoadLittleEndian<UInt64>(head.data() + 8);
        res.data_offset = pos + 16;
        res.is_list = res.type == TypeCode::List || res.type == TypeCode::AnyMap;
        if (head[1] != 0 || res.type == TypeCode::Table || res.type == TypeCode::Dict)
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "The rows of the column {} have objects that are not supported: tables, dictionaries or something else that is not a list", path);
    }
    else if (lead & arena_short_header_flag)
    {
        /// A vector of less than 256 values: the type and the number of values in a byte each.
        if (head.size() < 2)
            throw Exception(ErrorCodes::INCORRECT_DATA, "The file {} is cut in the middle of an object", companion->getPath());
        res.type = (lead & 0x7F) + 1;
        res.count = static_cast<UInt8>(head[1]);
        res.data_offset = pos + 2;
    }
    else if (lead <= arena_atom_base)
    {
        res.type = arena_atom_base - lead;
        res.is_atom = true;
        res.count = 1;
        res.data_offset = pos + 1;
    }

    size_t item_size = res.is_list ? 8 : res.type == TypeCode::Symbol ? 4 : valueSize(res.type);
    if (!item_size)
        throw Exception(ErrorCodes::NOT_IMPLEMENTED,
            "The rows of the column {} have values of an unsupported type: {}", path, typeName(res.type));

    if (res.data_offset > companion->size() || res.count > (companion->size() - res.data_offset) / item_size)
        throw Exception(ErrorCodes::INCORRECT_DATA, "The file {} is cut in the middle of an object", companion->getPath());

    res.data_size = res.count * item_size;
    return res;
}

std::optional<ColumnKind> ColumnReader::inferArenaKind(UInt64 slot, size_t depth, HashSet<UInt64> & lists_without_kind)
{
    ArenaObject object = readArenaObject(slot);
    if (!object.is_list)
        return ColumnKind{object.type, 1};

    if (depth >= max_depth_to_infer_kind)
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "The rows of the column {} are nested too deep", path);

    if (!object.count)
        return {};

    /// Rows and lists can refer to the same objects, so a list that tells nothing is looked through once: the work is
    /// what the files have, however many times a list is referred to. Otherwise a list of a hundred references to a list
    /// of a hundred references and so on, which is a few kilobytes, would be looked through forever.
    UInt64 offset = slot & slot_offset_mask;
    if (lists_without_kind.has(offset))
        return {};

    /// Any item can be the one that tells: the items before it can be empty lists without a type.
    /// The items are read by portions: the number of them is what the file tells, a list can refer to a list
    /// that takes the same bytes of the file, and every level of the lists keeps what it has read.
    constexpr UInt64 items_in_portion = 8192;
    PODArray<char> slots;
    for (UInt64 first = 0; first < object.count; first += items_in_portion)
    {
        size_t items = std::min(items_in_portion, object.count - first);
        companion->readTo(slots, object.data_offset + first * 8, items * 8);
        for (size_t i = 0; i < items; ++i)
        {
            if (auto res = inferArenaKind(unalignedLoadLittleEndian<UInt64>(slots.data() + i * 8), depth + 1, lists_without_kind))
            {
                ++res->depth;
                return res;
            }
        }
    }
    lists_without_kind.insert(offset);
    return {};
}

std::string_view ColumnReader::getArenaSymbol(const char * index_data)
{
    /// A symbol of an object is the number of a name in the file with `##` appended to the name of the column.
    Int32 index = unalignedLoadLittleEndian<Int32>(index_data);

    if (!arena_symbols)
        loadSymbols();

    if (!arena_symbols || index < 0 || static_cast<size_t>(index) >= arena_symbols->size())
        throw Exception(ErrorCodes::INCORRECT_DATA,
            "A row of the column {} refers to the symbol {}, which the file {}## does not have", path, index, path);
    return arena_symbols->getNames().getDataAt(index);
}

void ColumnReader::appendArenaObject(ColumnBuilder & builder, UInt64 slot, size_t level)
{
    ArenaObject object = readArenaObject(slot);

    /// Rows and lists can refer to the same objects, and a column of ClickHouse has every row by itself, so the rows
    /// can be larger than the file. How much larger is limited: a list of a hundred references to a list of a hundred
    /// references and so on is a few kilobytes that make a row of any size, and reading it cannot be stopped in the middle.
    /// An object takes the size of its values every time it is referred to. Without the repeated references,
    /// the objects fit into the file together.
    if (arena_budget)
    {
        if (object.data_size > *arena_budget)
            throw Exception(ErrorCodes::TOO_LARGE_ARRAY_SIZE,
                "The rows of the column {} refer to the same objects of the file {} many times, and the rows that are read "
                "at once are larger than the file by more than `max_repeated_objects_size` bytes. "
                "Read fewer rows at once (the setting `max_block_size`) or increase the setting `max_repeated_objects_size` of the table",
                path, companion->getPath());
        *arena_budget -= object.data_size;
    }

    size_t remaining_depth = kind.depth - level;

    if (remaining_depth == 0)
    {
        if (!object.is_atom || object.type != kind.type)
            throwKindMismatch(path, object.type, object.is_atom, kind, level);
        if (kind.type == TypeCode::Symbol)
            builder.appendString(getArenaSymbol(companion->view(object.data_offset, 4)));
        else
            builder.appendValues(companion->view(object.data_offset, valueSize(kind.type)), 1);
        return;
    }

    if (remaining_depth == 1 && object.type == kind.type && !object.is_list)
    {
        /// A vector of values, or a single value, which is read as a vector of one.
        if (kind.type == TypeCode::Char)
        {
            builder.appendString({companion->view(object.data_offset, object.count), object.count});
        }
        else if (kind.type == TypeCode::Symbol)
        {
            companion->readTo(buffer, object.data_offset, object.count * 4);
            for (size_t i = 0; i < object.count; ++i)
                builder.appendString(getArenaSymbol(buffer.data() + i * 4));
            builder.finishArray(level);
        }
        else
        {
            builder.appendValues(companion->view(object.data_offset, object.count * valueSize(kind.type)), object.count);
            builder.finishArray(level);
        }
        return;
    }

    /// An empty vector of any type is an empty list.
    if (object.is_list || (!object.is_atom && object.count == 0))
    {
        if (remaining_depth == 1)
        {
            /// Only an empty list can be in place of a vector.
            if (object.count)
                throwKindMismatch(path, object.type, false, kind, level);
            if (kind.type == TypeCode::Char)
                builder.appendString({});
            else
                builder.finishArray(level);
            return;
        }

        PODArray<char> slots;
        companion->readTo(slots, object.data_offset, object.count * 8);
        for (size_t i = 0; i < object.count; ++i)
            appendArenaObject(builder, unalignedLoadLittleEndian<UInt64>(slots.data() + i * 8), level + 1);
        builder.finishArray(level);
        return;
    }

    throwKindMismatch(path, object.type, object.is_atom, kind, level);
}

ColumnPtr ColumnReader::readAnyMap(UInt64 offset, UInt64 count, UInt64 max_repeated_objects_size)
{
    PODArray<UInt64> slots(count);
    file.read(info.data_offset + offset * 8, reinterpret_cast<char *>(slots.data()), count * 8);

    arena_budget.reset();
    if (max_repeated_objects_size && max_repeated_objects_size <= std::numeric_limits<UInt64>::max() - companion->size())
        arena_budget = companion->size() + max_repeated_objects_size;

    ColumnBuilder builder(kind);
    /// The place for the bytes of the strings is reserved by what the rows that were read last took.
    /// It is never more than they took, so a few long rows do not make the reader ask for more than the rows need.
    if (rows_read_last)
        builder.reserveStringBytes(count >= rows_read_last
            ? string_bytes_read_last
            : static_cast<size_t>(
                static_cast<double>(string_bytes_read_last) * static_cast<double>(count) / static_cast<double>(rows_read_last)));
    for (size_t i = 0; i < count; ++i)
        appendArenaObject(builder, unalignedLoadLittleEndian<UInt64>(&slots[i]), 0);
    rows_read_last = count;
    string_bytes_read_last = builder.getStringBytes();
    return builder.finish();
}


namespace
{

/// The null of a symbol, of a char, of a float and of a guid is an ordinary value in ClickHouse: an empty string, a space,
/// a NaN and a zero UUID. Returns where these values are in a column of such type that is read from a file, if it is one.
ColumnPtr tryGetMapOfOrdinaryNulls(const IColumn & column)
{
    size_t rows = column.size();
    auto res = ColumnUInt8::create(rows);
    auto & map = res->getData();

    if (const auto * strings = typeid_cast<const ColumnString *>(&column))
    {
        for (size_t i = 0; i < rows; ++i)
            map[i] = strings->isDefaultAt(i);
    }
    else if (const auto * chars = typeid_cast<const ColumnFixedString *>(&column); chars && chars->getN() == 1)
    {
        const auto & data = chars->getChars();
        for (size_t i = 0; i < rows; ++i)
            map[i] = data[i] == ' ';
    }
    else if (const auto * reals = typeid_cast<const ColumnFloat32 *>(&column))
    {
        const auto & data = reals->getData();
        for (size_t i = 0; i < rows; ++i)
            map[i] = isNaN(data[i]);
    }
    else if (const auto * floats = typeid_cast<const ColumnFloat64 *>(&column))
    {
        const auto & data = floats->getData();
        for (size_t i = 0; i < rows; ++i)
            map[i] = isNaN(data[i]);
    }
    else if (const auto * guids = typeid_cast<const ColumnUUID *>(&column))
    {
        const auto & data = guids->getData();
        for (size_t i = 0; i < rows; ++i)
            map[i] = data[i] == UUID{};
    }
    else
        return nullptr;

    return res;
}

/// Puts `default_value` into the rows of the column where `null_map` is set.
ColumnPtr replaceNullsWithDefault(const ColumnPtr & column, NullMapView null_map, const Field & default_value)
{
    size_t rows = column->size();
    if (std::find_if(null_map.begin(), null_map.end(), [](UInt8 is_null) { return is_null != 0; }) == null_map.end())
        return column;

    MutableColumnPtr res = column->cloneEmpty();
    res->reserve(rows);
    for (size_t begin = 0; begin < rows;)
    {
        size_t end = begin + 1;
        while (end < rows && null_map[end] == null_map[begin])
            ++end;
        if (null_map[begin])
            res->insertMany(default_value, end - begin);
        else
            res->insertRangeFrom(*column, begin, end - begin);
        begin = end;
    }
    return res;
}

/// `strings_are_symbols` tells what the strings are, if `from` has strings. A string that is not a symbol is never a null.
/// True if a column of the type `from` is a column of the type `to` as it is. `Bool` is the same type as `UInt8`
/// for `equals`, but its values are only true and false: a number is converted to it, and a column of numbers
/// under the name of `Bool` would have values that are neither.
bool isSameAsItIs(const DataTypePtr & from, const DataTypePtr & to)
{
    if (!from->equals(*to))
        return false;

    DataTypePtr from_nested = removeLowCardinalityAndNullable(from);
    DataTypePtr to_nested = removeLowCardinalityAndNullable(to);
    const auto * from_array = typeid_cast<const DataTypeArray *>(from_nested.get());
    const auto * to_array = typeid_cast<const DataTypeArray *>(to_nested.get());
    if (from_array && to_array)
        return isSameAsItIs(from_array->getNestedType(), to_array->getNestedType());
    return isBool(from_nested) == isBool(to_nested);
}

ColumnPtr convertColumnImpl(const ColumnPtr & column, const DataTypePtr & from, const DataTypePtr & to, bool strings_are_symbols)
{
    if (isSameAsItIs(from, to))
        return column;

    /// Bytes that become `Bool`: `castColumn` returns a column as it is if the types are equal for `equals`,
    /// and these two are. Inside of `Nullable` and of `Array` the bytes get here as well.
    if (from->equals(*to) && isBool(to))
    {
        const auto & bytes = assert_cast<const ColumnUInt8 &>(*column).getData();
        auto res = ColumnUInt8::create(bytes.size());
        auto & values = res->getData();
        for (size_t i = 0; i < bytes.size(); ++i)
            values[i] = bytes[i] != 0;
        return res;
    }

    bool can_have_ordinary_nulls = strings_are_symbols || !isString(removeLowCardinality(from));
    if (can_have_ordinary_nulls && (to->isNullable() || to->isLowCardinalityNullable()))
    {
        /// In a column that is declared as `Nullable` every null of kdb+ is NULL.
        ColumnPtr full_column = column->convertToFullColumnIfLowCardinality();
        DataTypePtr full_type = removeLowCardinality(from);
        if (ColumnPtr null_map = tryGetMapOfOrdinaryNulls(*full_column))
            return castColumn(
                ColumnWithTypeAndName(ColumnNullable::create(full_column, null_map), make_intrusive<DataTypeNullable>(full_type), String()), to);
    }

    if (const auto * from_nullable = typeid_cast<const DataTypeNullable *>(from.get()))
    {
        /// A `Variant` holds NULL without being `Nullable`: it gets NULL from the conversion below.
        bool to_can_be_null = to->isNullable() || to->isLowCardinalityNullable() || isVariant(to);
        if (!to_can_be_null)
        {
            const auto & nullable = assert_cast<const ColumnNullable &>(*column);
            const DataTypePtr & nested_type = from_nullable->getNestedType();
            ColumnPtr converted = convertColumnImpl(nullable.getNestedColumnPtr(), nested_type, to, strings_are_symbols);
            /// The values in place of nulls are the default ones of the type that is read.
            if (nested_type->equals(*to))
                return converted;
            /// A null is the default value of the type of the column, not what the default value of another type is converted to:
            /// an empty string and not a zero that is written as a string.
            auto null_map = nullable.tryGetNullMapData();
            if (!null_map)
                return converted;
            return replaceNullsWithDefault(converted, *null_map, to->getDefault());
        }
    }

    const auto * from_array = typeid_cast<const DataTypeArray *>(from.get());
    const auto * to_array = typeid_cast<const DataTypeArray *>(to.get());
    if (from_array && to_array)
    {
        const auto & array = assert_cast<const ColumnArray &>(*column);
        return ColumnArray::create(
            convertColumnImpl(array.getDataPtr(), from_array->getNestedType(), to_array->getNestedType(), strings_are_symbols),
            array.getOffsetsPtr());
    }

    return castColumn(ColumnWithTypeAndName(column, from, String()), to);
}

}

ColumnPtr convertColumn(const ColumnPtr & column, const ColumnKind & kind, const DataTypePtr & to)
{
    return convertColumnImpl(column, getDataType(kind, true), to, kind.type == TypeCode::Symbol);
}

ColumnPtr convertColumn(const ColumnPtr & column, const DataTypePtr & from, const DataTypePtr & to)
{
    return convertColumnImpl(column, from, to, false);
}

}

}
