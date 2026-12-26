#include <Storages/KDB/KDBWriter.h>

#include <Columns/ColumnArray.h>
#include <Columns/ColumnLowCardinality.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnsDateTime.h>
#include <Columns/ColumnsNumber.h>
#include <Common/DateLUT.h>
#include <Common/DateLUTImpl.h>
#include <Common/ErrnoException.h>
#include <Common/Exception.h>
#include <Common/FailPoint.h>
#include <Common/HashTable/HashTableKeyHolder.h>
#include <Common/Hex.h>
#include <Common/SetWithMemoryTracking.h>
#include <Common/assert_cast.h>
#include <Common/filesystemHelpers.h>
#include <Common/logger_useful.h>
#include <Common/thread_local_rng.h>
#include <Core/SortDescription.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesNumber.h>
#include <IO/PlatformFileIO.h>
#include <Interpreters/castColumn.h>
#include <Interpreters/sortBlock.h>

#include <base/pathToString.h>
#include <base/scope_guard.h>
#include <base/unaligned.h>

#include <fcntl.h>
#include <fmt/ranges.h>
#include <filesystem>
#include <mutex>
#include <unistd.h>


namespace fs = std::filesystem;

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int CANNOT_CLOSE_FILE;
    extern const int CANNOT_CREATE_DIRECTORY;
    extern const int CANNOT_OPEN_FILE;
    extern const int CANNOT_TRUNCATE_FILE;
    extern const int FAULT_INJECTED;
    extern const int FILE_DOESNT_EXIST;
    extern const int INCORRECT_DATA;
    extern const int LOGICAL_ERROR;
    extern const int NOT_IMPLEMENTED;
    extern const int TOO_LARGE_ARRAY_SIZE;
}

namespace FailPoints
{
    extern const char kdb_fail_after_first_table_of_block[];
    extern const char kdb_pause_before_first_column_is_appended[];
}

namespace KDB
{

namespace
{

constexpr auto columns_file_name = ".d";
/// A new table is written in a directory next to its place, with the name of the table, a random number and this suffix,
/// and the directory gets the name of the table when the table is complete. Such a name is not the name of a partition.
constexpr auto temporary_directory_suffix = ".tmp";
constexpr auto default_enum_domain = "sym";

/// The files of a table do not have a lock that kdb+ would respect, so at least the queries of this server do not write at the same time.
std::mutex write_mutex;

/// A vector in the file of objects has a short header if its values take at most this many bytes.
constexpr size_t max_short_vector_bytes = 0x5F;

/// The type that a column is cast to before it is written: the same as it is read into,
/// but every value can be NULL, so that a NULL of any type is written as the null of kdb+.
DataTypePtr getWriteDataType(const ColumnKind & kind)
{
    DataTypePtr res;
    size_t depth = kind.depth;

    if (kind.type == TypeCode::Symbol)
    {
        if (depth == 0)
            return make_intrusive<DataTypeLowCardinality>(makeNullable(make_intrusive<DataTypeString>()));
        res = makeNullable(make_intrusive<DataTypeString>());
    }
    else if (kind.type == TypeCode::Char && depth > 0)
    {
        res = makeNullable(make_intrusive<DataTypeString>());
        --depth;
    }
    else
        res = makeNullable(getValueDataType(kind.type));

    for (size_t i = 0; i < depth; ++i)
        res = make_intrusive<DataTypeArray>(res);
    return res;
}

ColumnPtr castForWrite(const ColumnWithTypeAndName & column, const ColumnKind & kind)
{
    DataTypePtr to = getWriteDataType(kind);

    DataTypePtr from_values = column.type;
    while (const auto * array = typeid_cast<const DataTypeArray *>(from_values.get()))
        from_values = array->getNestedType();
    from_values = removeLowCardinalityAndNullable(from_values);

    /// An integer that does not fit into the type of kdb+ is an error: it must not become another number.
    bool both_integers = isInteger(from_values) && kind.type != TypeCode::Symbol && isInteger(getValueDataType(kind.type));
    /// A string that is not a value of the type of kdb+ is an error as well. The usual conversion of a string
    /// to a type that can be NULL gives NULL for such a string, and it would be written as a null of kdb+.
    bool from_strings = isStringOrFixedString(from_values);

    ColumnPtr res = (both_integers || from_strings) ? castColumnAccurate(column, to) : castColumn(column, to);
    return res->convertToFullColumnIfConst();
}

/// The bytes of the null map of a column, or nothing for a column without a null map: it has no nulls.
const UInt8 * getNullMapOrNothing(const ColumnNullable & column)
{
    auto null_map = column.tryGetNullMapData();
    return null_map ? null_map->data() : nullptr;
}

/// A column of a key with the values that the file of the column gets, in a type whose order is the order of kdb+.
/// The rows of a table are in the order of its key if these values are, and two values of a column can be written
/// as one: a number that is the null of its type in kdb+ is written as the number next to it, a NaN is the null
/// of a float, and a symbol without a name is the null of a symbol. So the rows are sorted by what is written:
/// the rows of such values are then in the order of the next column of the key.
ColumnWithTypeAndName getKeyColumnAsWritten(const ColumnWithTypeAndName & column, const ColumnKind & kind)
{
    ColumnPtr values = castForWrite(column, kind);
    size_t rows = values->size();

    if (kind.type == TypeCode::Symbol)
    {
        ColumnPtr full = values->convertToFullColumnIfLowCardinality();
        const auto & nullable = assert_cast<const ColumnNullable &>(*full);
        const IColumn & names = nullable.getNestedColumn();
        auto res = ColumnString::create();
        res->reserve(rows);
        for (size_t i = 0; i < rows; ++i)
        {
            if (nullable.isNullAt(i))
                res->insertDefault();
            else
                res->insertFrom(names, i);
        }
        return {std::move(res), make_intrusive<DataTypeString>(), column.name};
    }

    const auto & nullable = assert_cast<const ColumnNullable &>(*values);
    PODArray<char> data;
    serializeValues(kind.type, nullable.getNestedColumn(), getNullMapOrNothing(nullable), 0, rows, data);
    ColumnWithTypeAndName res = getValuesAsNumbers(kind.type, data.data(), rows);
    res.name = column.name;
    return res;
}

String serializeUInt64(UInt64 value)
{
    String res(8, '\0');
    unalignedStoreLittleEndian<UInt64>(res.data(), value);
    return res;
}

/// Before rows are appended to a file: removes the attribute, which the new rows can break,
/// and sets the number of rows in the header, if the header has it.
/// `keeps_order` tells that the attribute `s#` stays with the new rows: see `keepsAttributeOnlyWithIncreasingValues`.
void prepareHeaderForAppend(FileWriter & writer, const ColumnFileInfo & info, UInt64 new_rows, bool keeps_order = false)
{
    UInt64 end_of_rows = info.data_offset + info.rows * info.item_size;
    if (info.attribute == Attribute::Unique || info.attribute == Attribute::Parted || info.attribute == Attribute::Grouped)
    {
        writer.removeIndex(end_of_rows, info.attribute_offset);
    }
    else
    {
        /// The rows go to the end of the file, so the file has to end where its last row ends:
        /// after a part of a row, the new rows would be read from a wrong place.
        if (writer.size() != end_of_rows)
            throw Exception(ErrorCodes::INCORRECT_DATA,
                "Cannot append to the file {}: it has {} bytes after its last row, and a row takes {} bytes",
                writer.getPath(), writer.size() - end_of_rows, static_cast<UInt32>(info.item_size));

        if (info.attribute != Attribute::None && !(keeps_order && info.attribute == Attribute::Sorted))
        {
            char no_attribute = 0;
            writer.overwrite(info.attribute_offset, &no_attribute, 1);
        }
    }

    /// The formats of kdb+ before 3.6 rely on the number of rows in the header.
    bool count_is_required = info.layout == ColumnLayout::Nested || (info.layout == ColumnLayout::Enum && info.item_size == 4);
    if (writer.isCompressed())
    {
        if (count_is_required)
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "Cannot append to the compressed file {}: it is in a format of kdb+ before 3.6, which has the number of rows in the header, "
                "and the header of a compressed file cannot be modified", writer.getPath());
        return;
    }

    /// The other formats have it only if kdb+ before 4.1 wrote the file. Keep it up to date if it is.
    if (count_is_required || info.header_count == info.rows)
    {
        String count = serializeUInt64(new_rows);
        writer.overwrite(info.count_offset, count.data(), count.size());
    }
}

/// The objects that are appended to the file of objects of a column (the file with `#` appended to the name).
class ArenaWriter
{
public:
    ArenaWriter(const ColumnKind & kind_, UInt64 file_size_, SymbolsFileWriter * symbols_)
        : kind(kind_), base(file_size_), symbols(symbols_)
    {
        if (kind.depth == 0)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "A column of {} is not a column of lists, so its rows are not objects", kindName(kind));
    }

    /// Writes the object of a row of the column, which has the type of `getWriteDataType`. Returns the reference to it.
    UInt64 writeRow(const IColumn & column, size_t row)
    {
        return writeObject(column, row, 0);
    }

    [[nodiscard]] const PODArray<char> & getData() const { return data; }

private:
    UInt64 writeObject(const IColumn & column, size_t row, size_t level)
    {
        size_t remaining_depth = kind.depth - level;

        if (remaining_depth == 1)
        {
            values.clear();
            size_t count = 0;

            if (kind.type == TypeCode::Char)
            {
                const auto & nullable = assert_cast<const ColumnNullable &>(column);
                if (!nullable.isNullAt(row))
                {
                    std::string_view value = nullable.getNestedColumn().getDataAt(row);
                    values.insert(value.data(), value.data() + value.size());
                }
                count = values.size();
            }
            else
            {
                const auto & array = assert_cast<const ColumnArray &>(column);
                const auto & offsets = array.getOffsets();
                size_t begin = offsets[static_cast<ssize_t>(row) - 1];
                count = offsets[row] - begin;
                const auto & nullable = assert_cast<const ColumnNullable &>(array.getData());

                if (kind.type == TypeCode::Symbol)
                {
                    names.clear();
                    for (size_t i = 0; i < count; ++i)
                        names.push_back(nullable.isNullAt(begin + i) ? std::string_view() : nullable.getNestedColumn().getDataAt(begin + i));
                    symbols->enumerate(names, positions);
                    values.resize(count * 4);
                    for (size_t i = 0; i < count; ++i)
                    {
                        if (positions[i] > static_cast<UInt64>(std::numeric_limits<Int32>::max()))
                            throw Exception(ErrorCodes::TOO_LARGE_ARRAY_SIZE, "Too many different symbols in the lists of a column of a kdb+ table");
                        unalignedStoreLittleEndian<Int32>(values.data() + i * 4, static_cast<Int32>(positions[i]));
                    }
                }
                else
                    serializeValues(kind.type, nullable.getNestedColumn(), getNullMapOrNothing(nullable), begin, count, values);
            }

            return writeVector(count);
        }

        /// A list of lists: the references to the items go first, the items follow.
        const auto & array = assert_cast<const ColumnArray &>(column);
        const auto & offsets = array.getOffsets();
        size_t begin = offsets[static_cast<ssize_t>(row) - 1];
        size_t count = offsets[row] - begin;

        size_t header_pos = writeLongHeader(TypeCode::AnyMap, count);
        size_t slots_pos = data.size();
        data.resize_fill(data.size() + count * 8);
        for (size_t i = 0; i < count; ++i)
        {
            UInt64 slot = writeObject(array.getData(), begin + i, level + 1);
            unalignedStoreLittleEndian<UInt64>(data.data() + slots_pos + i * 8, slot);
        }
        return base + header_pos - file_page_size;
    }

    /// Writes `values` as a vector of `count` values. Returns the reference.
    UInt64 writeVector(size_t count)
    {
        if (values.size() <= max_short_vector_bytes)
        {
            /// The type and the number of values in a byte each. The objects with such a header are referred to with 1 in the highest byte.
            size_t pos = data.size();
            data.push_back(static_cast<char>(0x80 | (kind.type - 1)));
            data.push_back(static_cast<char>(count));
            data.insert(values.begin(), values.end());
            return (1ULL << 56) | (base + pos - file_page_size);
        }

        size_t pos = writeLongHeader(kind.type, count);
        data.insert(values.begin(), values.end());
        /// The next object starts at a multiple of 8 bytes.
        data.resize_fill(data.size() + (8 - (base + data.size()) % 8) % 8);
        return base + pos - file_page_size;
    }

    /// A header of 16 bytes at a multiple of 16 bytes: the type and the number of values.
    size_t writeLongHeader(UInt8 type, UInt64 count)
    {
        data.resize_fill(data.size() + (16 - (base + data.size()) % 16) % 16);
        size_t pos = data.size();
        data.resize_fill(pos + 16);
        data[pos] = static_cast<char>(0xFB);
        data[pos + 2] = static_cast<char>(type);
        data[pos + 4] = 1;
        unalignedStoreLittleEndian<UInt64>(data.data() + pos + 8, count);
        return pos;
    }

    ColumnKind kind;
    /// The size of the file before: the place of the first byte of `data` in the file.
    UInt64 base;
    SymbolsFileWriter * symbols;

    PODArray<char> data;
    PODArray<char> values;
    VectorWithMemoryTracking<std::string_view> names;
    PODArray<UInt64> positions;
};

/// The lists of the rows of a column in the format of kdb+ before 3.6: the values of all lists, and for every row,
/// the number of the values up to the end of its list. `last_end` is where the lists that the column already has end.
/// `lists` has the type of `getWriteDataType` for `kind`.
void serializeNestedLists(const ColumnKind & kind, const IColumn & lists, UInt64 last_end, PODArray<char> & values, PODArray<char> & ends)
{
    size_t rows = lists.size();
    ends.resize(rows * 8);

    if (kind.type == TypeCode::Char)
    {
        const auto & nullable = assert_cast<const ColumnNullable &>(lists);
        UInt64 end = last_end;
        for (size_t i = 0; i < rows; ++i)
        {
            if (!nullable.isNullAt(i))
            {
                std::string_view value = nullable.getNestedColumn().getDataAt(i);
                values.insert(value.data(), value.data() + value.size());
                end += value.size();
            }
            unalignedStoreLittleEndian<UInt64>(ends.data() + i * 8, end);
        }
        return;
    }

    const auto & array = assert_cast<const ColumnArray &>(lists);
    const auto & nullable = assert_cast<const ColumnNullable &>(array.getData());
    serializeValues(kind.type, nullable.getNestedColumn(), getNullMapOrNothing(nullable), 0, nullable.size(), values);
    const auto & offsets = array.getOffsets();
    for (size_t i = 0; i < rows; ++i)
        unalignedStoreLittleEndian<UInt64>(ends.data() + i * 8, last_end + offsets[i]);
}

void lockFile(int fd, const String & path)
{
#if defined(OS_WINDOWS)
    /// There are no locks of POSIX there. This one keeps the other writers of ClickHouse away;
    /// it is not known to be the lock that kdb+ takes on Windows.
    while (-1 == platformLockFileExclusive(fd, /* blocking = */ true))
    {
        if (errno != EINTR)
            ErrnoException::throwFromPath(ErrorCodes::CANNOT_OPEN_FILE, path, "Cannot lock file {}", path);
    }
#else
    struct flock lock{};
    lock.l_type = F_WRLCK;
    lock.l_whence = SEEK_SET;

    /// kdb+ locks the file of symbols with `lockf`, which is a lock of this kind on the whole file.
    /// The usual lock of a process goes away when any descriptor of the file is closed in the process,
    /// and the queries that read the table do that, so the lock of an open file is used where it exists.
#if defined(F_OFD_SETLKW)
    int command = F_OFD_SETLKW;
#else
    int command = F_SETLKW;
#endif

    while (-1 == ::fcntl(fd, command, &lock))
    {
        if (errno != EINTR)
            ErrnoException::throwFromPath(ErrorCodes::CANNOT_OPEN_FILE, path, "Cannot lock file {}", path);
    }
#endif
}

/// The name of the symbol that an index of an enumeration refers to: an empty one for the null.
/// Nothing, if the list does not have such a symbol.
std::optional<std::string_view> getSymbolOfIndex(const char * index, size_t index_size, const SymbolsFileWriter & symbols)
{
    Int64 position = 0;
    bool is_null = false;
    if (index_size == 8)
    {
        position = unalignedLoadLittleEndian<Int64>(index);
        is_null = position == std::numeric_limits<Int64>::min();
    }
    else
    {
        position = unalignedLoadLittleEndian<Int32>(index);
        is_null = position == std::numeric_limits<Int32>::min();
    }

    if (is_null)
        return std::string_view();
    if (position < 0)
        return {};
    return symbols.tryGetName(position);
}

/// True if the symbols that the indices refer to do not decrease: kdb+ orders the symbols by their names, and the null is the first.
/// With `strictly`, every symbol is greater than the one before it.
bool areSymbolsSorted(const PODArray<char> & data, size_t index_size, const SymbolsFileWriter & symbols, bool strictly = false)
{
    size_t rows = data.size() / index_size;
    if (!rows)
        return true;

    auto previous = getSymbolOfIndex(data.data(), index_size, symbols);
    if (!previous)
        return false;
    for (size_t i = 1; i < rows; ++i)
    {
        const char * index = data.data() + i * index_size;
        if (0 == memcmp(index, index - index_size, index_size))
        {
            if (strictly)
                return false;
            continue;
        }
        auto name = getSymbolOfIndex(index, index_size, symbols);
        if (!name || *name < *previous || (strictly && *name == *previous))
            return false;
        previous = name;
    }
    return true;
}

/// The attribute `s#` of a column tells that its values do not decrease, and to a table that declares a key of several
/// columns which begins with this column it tells more: that the rows are in the order of that key (see `RowSelector`).
/// A writer whose key begins with the column put the new rows in the order of its whole key. Any other writer, such as
/// the table function or a table without a key, knows only about this column: rows with equal values of it, among
/// the new rows or with the last row of the file, can be out of the order of the next columns of a key. So with such
/// a writer the attribute stays only if every new row has a value that is greater than the value of the row before it.
bool keepsAttributeOnlyWithIncreasingValues(std::optional<size_t> key_position)
{
    return key_position != 0uz;
}

/// The directory of a table without what follows its name in the path: a slash at the end is not a part of the name.
fs::path getPlaceOfTable(const String & table_path)
{
    fs::path place = pathFromString(table_path);
    if (!place.has_filename())
        place = place.parent_path();
    return place;
}

/// Creates the directory where a new table is written before it gets its place: next to the place, so that it gets
/// the name of the table at once, and with a name that nothing else has.
fs::path createTemporaryDirectoryOfTable(const fs::path & place)
{
    while (true)
    {
        fs::path directory = place;
        directory += fmt::format(".{}{}", getHexUIntLowercase(static_cast<UInt64>(thread_local_rng())), temporary_directory_suffix);
        if (fs::create_directory(directory))
            return directory;
    }
}

}


/// The directories that do not exist are created below the ones that exist, so the nearest thing that exists
/// on the way to a new directory has to be a directory.
void checkPlaceForNewDirectories(const String & path)
{
    for (fs::path existing = pathFromString(path); !existing.empty(); existing = existing.parent_path())
    {
        std::error_code ec;
        auto status = fs::status(existing, ec);
        if (fs::exists(status))
        {
            if (!fs::is_directory(status))
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "Cannot create a kdb+ table in {}: {} is not a directory", path, pathToString(existing));
            return;
        }

        /// A symbolic link that leads to nothing is there, but a directory cannot be created in its place or below it.
        if (fs::exists(fs::symlink_status(existing, ec)))
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Cannot create a kdb+ table in {}: {} is a symbolic link that does not lead to a directory",
                path, pathToString(existing));

        if (existing == existing.parent_path())
            return;
    }
}

/// A table is created in a place that has nothing: the files of something else do not become a part of a table.
/// The table is written next to its place and is put there as a whole directory (see `TableWriter::finishAppend`),
/// in place of nothing or of an empty directory. So the place is not a symbolic link: the table would be put
/// in place of the link, and not where the link leads to.
void checkDirectoryForNewTable(const String & table_path)
{
    fs::path directory = getPlaceOfTable(table_path);
    std::error_code ec;
    if (FS::isSymlinkNoThrow(directory))
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Cannot create a kdb+ table in {}: it is a symbolic link. A new table is put into its place as a whole directory, "
            "so its place cannot be a link. A link on the way to the place of a table is followed",
            table_path);
    if (fs::exists(directory, ec) && (!fs::is_directory(directory, ec) || !fs::is_empty(directory, ec)))
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Cannot create a kdb+ table in {}: it is not an empty directory, and it is not a table, because it does not have the file .d",
            table_path);
    checkPlaceForNewDirectories(table_path);
}


SymbolsFileWriter::SymbolsFileWriter(const String & path_, bool shared_)
    : path(path_), shared(shared_), domain(path_, SymbolDomain::Empty{})
{
}

void SymbolsFileWriter::indexLoadedNames()
{
    const auto & names = domain.getNames();
    for (; indexed_names < names.size(); ++indexed_names)
    {
        std::string_view name = names.getDataAt(indexed_names);
        decltype(positions_by_name)::LookupResult it = nullptr;
        bool inserted = false;
        positions_by_name.emplace(ArenaKeyHolder{name, arena}, it, inserted);
        /// The first of the equal names is the one that kdb+ finds.
        if (inserted)
            it->getMapped() = indexed_names;
    }
}

void SymbolsFileWriter::enumerate(const VectorWithMemoryTracking<std::string_view> & names, PODArray<UInt64> & positions)
{
    positions.resize(names.size());

    bool all_known = true;
    for (size_t i = 0; i < names.size(); ++i)
    {
        if (names[i].contains('\0'))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "A string with a zero byte cannot be a kdb+ symbol");
        if (auto * it = positions_by_name.find(names[i]))
            positions[i] = it->getMapped();
        else
            all_known = false;
    }
    if (all_known && file_exists)
        return;

    int fd = platformOpenFile(path, O_RDWR | O_CREAT | O_CLOEXEC, 0666);
    if (fd < 0)
        ErrnoException::throwFromPath(ErrorCodes::CANNOT_OPEN_FILE, path, "Cannot open file {}", path);
    file_exists = true;
    /// Closing the file also unlocks it.
    SCOPE_EXIT({ [[maybe_unused]] int res = ::close(fd); });

    lockFile(fd, path);

    /// If only a part of the bytes gets to the file (the disk is full), the file is cut back to what it was:
    /// half of a name at its end would make it unusable for every writer. The file is locked,
    /// so what is after the offset is what this call wrote.
    auto write_at_end = [&](UInt64 offset, const String & bytes)
    {
        try
        {
            writeFileExact(fd, path, offset, bytes.data(), bytes.size());
        }
        catch (...)
        {
            [[maybe_unused]] int res = ::ftruncate(fd, static_cast<off_t>(offset));
            throw;
        }
    };

    UInt64 size = getSizeOfRegularFile(fd, path);
    if (!size)
    {
        created_file = true;
        size_after_changes = 0;
        write_at_end(0, serializeSymbolsFile({}));
        size = getSizeOfRegularFile(fd, path);
        size_after_changes = size;
    }

    /// Other queries and kdb+ itself could append symbols to the file.
    if (size > domain.loadedSize())
    {
        PODArray<char> buf(size - domain.loadedSize());
        readFileExact(fd, path, domain.loadedSize(), buf.data(), buf.size());
        if (!domain.loadedSize() && hasCompressedFileMagic(std::string_view(buf.data(), buf.size())))
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "The file of symbols {} is compressed. Symbols cannot be appended to it, kdb+ does not do that either", path);
        domain.parse(buf.data(), buf.size());
    }
    if (domain.loadedSize() != size)
        throw Exception(ErrorCodes::INCORRECT_DATA, "The file of symbols {} ends in the middle of a name", path);
    indexLoadedNames();

    String new_names;
    UInt64 next_position = domain.size();
    for (size_t i = 0; i < names.size(); ++i)
    {
        decltype(positions_by_name)::LookupResult it = nullptr;
        bool inserted = false;
        positions_by_name.emplace(ArenaKeyHolder{names[i], arena}, it, inserted);
        if (inserted)
        {
            it->getMapped() = next_position++;
            new_names += names[i];
            new_names += '\0';
        }
        positions[i] = it->getMapped();
    }

    if (!new_names.empty())
    {
        if (!size_before_changes)
            size_before_changes = size;
        /// In one piece, so that a reader does not see half of a name.
        write_at_end(size, new_names);
        size_after_changes = size + new_names.size();
        domain.parse(new_names.data(), new_names.size());
        indexed_names = domain.size();
    }
}

std::optional<std::string_view> SymbolsFileWriter::tryGetName(UInt64 position) const
{
    if (position >= domain.size())
        return {};
    return domain.getNames().getDataAt(position);
}

void SymbolsFileWriter::keepChanges()
{
    created_file = false;
    size_before_changes.reset();
}

void SymbolsFileWriter::undoChanges()
{
    bool remove_file = created_file;
    std::optional<UInt64> size_to_cut_to = size_before_changes;
    keepChanges();

    /// A list of the database only grows, and it stays if this writer has created it as well. Its names are in the file
    /// since `enumerate`, and the file is not locked after that, so another program (kdb+, another server) can have
    /// written rows that refer to them. The size of the file does not tell that: such rows do not need new names.
    if (shared)
        return;

    if (!remove_file && !size_to_cut_to)
        return;

    int fd = platformOpenFile(path, O_RDWR | O_CLOEXEC);
    if (fd < 0)
    {
        if (errno == ENOENT)
            return;
        ErrnoException::throwFromPath(ErrorCodes::CANNOT_OPEN_FILE, path, "Cannot open file {}", path);
    }
    /// Closing the file also unlocks it.
    SCOPE_EXIT({ [[maybe_unused]] int res = ::close(fd); });

    lockFile(fd, path);

    /// It is a file of the symbols of a column, and only one program writes to a table at a time. If the file has more
    /// than this writer has put there nevertheless, the rows of somebody else refer to the file as it is, and it stays.
    if (getSizeOfRegularFile(fd, path) != size_after_changes)
        return;

    /// Under the lock, so that nothing is appended in between.
    if (remove_file)
    {
        if (0 != platformUnlink(path) && errno != ENOENT)
            ErrnoException::throwFromPath(ErrorCodes::CANNOT_CLOSE_FILE, path, "Cannot remove file {}", path);
    }
    else if (0 != ::ftruncate(fd, static_cast<off_t>(*size_to_cut_to)))
        ErrnoException::throwFromPath(ErrorCodes::CANNOT_TRUNCATE_FILE, path, "Cannot truncate file {}", path);
}


void ColumnFiles::finish()
{
    for (auto & file : files)
        file->finish();
}

void ColumnFiles::undo()
{
    for (auto & file : files)
        file->undo();
}


namespace
{

void checkNameOfColumn(const String & name)
{
    if (!isSafeFileName(name))
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "'{}' cannot be the name of a column of a kdb+ table: every column is a file with the name of the column", name);
}

/// The list of symbols is a file in the directory of the database, where a table is a file or a directory with its name,
/// or such a directory in the partitions: a table with the name of the list could not be found after the list is created.
void checkNameOfTableWithSymbols(const String & table_path, const String & domain_name)
{
    if (pathToString(pathFromString(table_path).filename()) == domain_name)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "A kdb+ table with a column of symbols cannot have the name '{}': it is the name of the list of the symbols, "
            "which is a file in the directory of the database", domain_name);
}

}

void checkColumnsOfNewTable(const NamesAndTypesList & columns, const String & table_path)
{
    for (const auto & column : columns)
    {
        checkNameOfColumn(column.name);
        /// The symbols of a new table are in the list with the default name.
        if (getKindForDataType(column.type) == ColumnKind{TypeCode::Symbol, 0})
            checkNameOfTableWithSymbols(table_path, default_enum_domain);
    }
}

void checkRequestedPartitionKind(const TableLocation & location, PartitionKind requested_partition_kind)
{
    if (location.exists)
    {
        std::optional<PartitionKind> partition_kind;
        if (location.form == TableForm::Partitioned)
            partition_kind = location.partition_kind;

        if (partition_kind != requested_partition_kind)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "The kdb+ table is told to be partitioned by `{}`, and it is {}",
                partitionColumnName(requested_partition_kind),
                partition_kind ? fmt::format("partitioned by `{}`", partitionColumnName(*partition_kind)) : "not partitioned");
    }
    else if (location.database_partition_kind && location.database_partition_kind != requested_partition_kind)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "The kdb+ table is told to be partitioned by `{}`, and the database {} is partitioned by `{}`",
            partitionColumnName(requested_partition_kind), location.root, partitionColumnName(*location.database_partition_kind));
}

std::optional<PartitionKind> getPartitionKindForInsert(
    const TableLocation & location, const String & table_name, std::optional<PartitionKind> requested_partition_kind)
{
    std::optional<PartitionKind> partition_kind;
    if (location.exists)
    {
        if (location.form == TableForm::Flat)
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "The kdb+ table {} is a flat table: a file with a serialized table. Such tables can only be read", location.path);

        if (location.form == TableForm::Partitioned)
            partition_kind = location.partition_kind;

        if (requested_partition_kind)
            checkRequestedPartitionKind(location, *requested_partition_kind);
    }
    else if (requested_partition_kind)
    {
        if (table_name.empty())
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "To create a partitioned kdb+ table, specify the directory of the database and the name of the table");
        checkRequestedPartitionKind(location, *requested_partition_kind);
        partition_kind = requested_partition_kind;
    }
    return partition_kind;
}


TableWriter::TableWriter(
    const String & path_,
    const String & table_name_,
    std::optional<PartitionKind> requested_partition_kind_,
    std::optional<PartitionKind> partition_kind_,
    const Block & header_,
    const Names & sorting_key_,
    const CompressionParams & compression_,
    const PathPolicy & policy_)
    : target_path(path_)
    , target_table_name(table_name_)
    , requested_partition_kind(requested_partition_kind_)
    , partition_kind(partition_kind_)
    , header(header_)
    , sorting_key(sorting_key_)
    , compression(compression_)
    , policy(policy_)
{
}

void TableWriter::refreshLocation()
{
    location = locateTable(target_path, target_table_name, policy, requested_partition_kind, refuseSegmentInObjectStorage);

    /// The column of the partitions of the block is what was told when the `INSERT` started.
    auto current_partition_kind = getPartitionKindForInsert(location, target_table_name, requested_partition_kind);
    if (current_partition_kind != partition_kind)
    {
        auto describe = [](const std::optional<PartitionKind> & kind)
        {
            return kind ? fmt::format("partitioned by `{}`", partitionColumnName(*kind)) : String("not partitioned");
        };
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "The kdb+ table {} is not what it was when this query started to insert into it: it is {} now, and the rows to insert "
            "are for a table that is {}. Another query has created the table or partitions of the database meanwhile",
            location.path, describe(current_partition_kind), describe(partition_kind));
    }

    partition_paths.clear();
    if (partition_kind)
    {
        location.partition_kind = *partition_kind;
        /// If a partition is in several segments, the rows go to the first of them.
        for (const auto & part : location.parts)
            partition_paths.emplace(part.partition_value, part.path);
    }

    /// The latest partition can be another one now.
    existing_columns_loaded = false;
    existing_names.clear();
    existing_kinds.clear();
    existing_formats.clear();
}

SymbolsFileWriter & TableWriter::getSymbolsFileWriter(const String & path, bool shared)
{
    auto it = symbols_files.find(path);
    if (it == symbols_files.end())
    {
        /// The writer is made first. Making it can fail: it allocates memory, and the query has a limit of it.
        /// An entry without a writer must not stay in the map: what undoes the changes of these files looks at every entry.
        auto writer = std::make_unique<SymbolsFileWriter>(path, shared);
        it = symbols_files.emplace(path, std::move(writer)).first;
    }
    return *it->second;
}

void TableWriter::undoChangesOfSymbolsFiles()
{
    for (auto it = symbols_files.begin(); it != symbols_files.end();)
    {
        if (!it->second->hasChanges())
        {
            ++it;
            continue;
        }

        try
        {
            it->second->undoChanges();
        }
        catch (...)
        {
            tryLogCurrentException(getLogger("KDB"), "Cannot bring the file of symbols " + it->first + " back after a failed INSERT");
        }
        /// What the writer knows about the file is not true anymore.
        it = symbols_files.erase(it);
    }
}

void TableWriter::loadColumnsOfExistingPartitions()
{
    if (existing_columns_loaded)
        return;
    existing_columns_loaded = true;

    if (!partition_kind || location.parts.empty())
        return;

    /// The last partition tells the columns of the table, as it does for kdb+ and for the queries that read.
    const String & last_partition_path = location.parts.back().path;
    /// A column of the directory with the name of the column of the partitions is not a column of the table,
    /// so a new partition is written without it.
    for (const auto & existing : readSplayedTableColumns(getLocalFiles(), last_partition_path, location.root, domains, partitionColumnName(*partition_kind)))
    {
        existing_names.push_back(existing.name);
        /// A column of lists that are all empty does not tell what its lists are made of.
        /// The type of the column to insert tells that for the new partition.
        if (existing.kind_is_told)
            existing_kinds.emplace(existing.name, existing.kind);

        /// The name of the list of symbols is a part of the type of a column for kdb+, and a table in a format of kdb+ before 3.6
        /// is read by the versions that do not know the newer formats, so a new partition gets what the table has.
        FileReader reader(*getLocalFiles(), pathToString(pathFromString(last_partition_path) / existing.name));
        ColumnFileInfo info = readColumnFileInfo(reader);
        if (info.layout == ColumnLayout::Enum || info.layout == ColumnLayout::Nested)
            existing_formats.emplace(existing.name, std::move(info));
    }
}

void TableWriter::checkColumnsForNewPartition(const Block & block)
{
    loadColumnsOfExistingPartitions();
    if (existing_names.empty())
        return;

    bool same_columns = existing_names.size() == block.columns();
    for (const auto & name : existing_names)
        same_columns = same_columns && block.has(name);
    if (!same_columns)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Cannot insert into a new partition of the kdb+ table {} of {}: the table has the columns ({}), and the columns to insert are ({}). "
            "All columns of the table and nothing else have to be inserted",
            location.table_name, location.root, fmt::join(existing_names, ", "), fmt::join(block.getNames(), ", "));
}

ColumnKind TableWriter::getKindForNewColumn(const ColumnWithTypeAndName & column)
{
    loadColumnsOfExistingPartitions();

    auto it = existing_kinds.find(column.name);
    if (it != existing_kinds.end())
        return it->second;
    return getKindForDataType(column.type);
}

const ColumnFileInfo * TableWriter::getFormatForNewColumn(const String & name)
{
    loadColumnsOfExistingPartitions();

    auto it = existing_formats.find(name);
    return it == existing_formats.end() ? nullptr : &it->second;
}

void TableWriter::finish()
{
    if (has_written_rows || partition_kind)
        return;

    std::lock_guard lock(write_mutex);
    refreshLocation();
    if (!fs::is_regular_file(pathFromString(location.path) / columns_file_name))
        appendToTables({location.path}, {materializeBlock(header.cloneEmpty())});
}

void TableWriter::write(const Block & block_)
{
    if (!block_.rows())
        return;

    Block block = materializeBlock(block_);
    std::lock_guard lock(write_mutex);
    refreshLocation();
    has_written_rows = true;

    if (!partition_kind)
    {
        appendToTables({location.path}, {block});
        return;
    }

    /// The column of the partition is not stored: its value is the name of the directory.
    /// A number is converted without a loss, so that a value out of the range is refused and does not become another partition.
    String partition_column_name = partitionColumnName(*partition_kind);
    bool partition_is_number = *partition_kind == PartitionKind::Year || *partition_kind == PartitionKind::Int;
    ColumnPtr partition_column = partition_is_number
        ? castColumnAccurate(block.getByName(partition_column_name), make_intrusive<DataTypeInt64>())
        : castColumn(block.getByName(partition_column_name), getPartitionDataType(*partition_kind));
    partition_column = partition_column->convertToFullColumnIfConst();
    block.erase(partition_column_name);

    size_t rows = block.rows();
    PODArray<Int64> values(rows);
    switch (*partition_kind)
    {
        case PartitionKind::Date:
        {
            const auto & data = assert_cast<const ColumnDate32 &>(*partition_column).getData();
            for (size_t i = 0; i < rows; ++i)
                values[i] = data[i];
            break;
        }
        case PartitionKind::Month:
        {
            const auto & lut = DateLUT::instance("UTC");
            const auto & data = assert_cast<const ColumnDate32 &>(*partition_column).getData();
            for (size_t i = 0; i < rows; ++i)
                values[i] = lut.toFirstDayNumOfMonth(ExtendedDayNum(data[i]));
            break;
        }
        case PartitionKind::Year:
        case PartitionKind::Int:
        {
            const auto & data = assert_cast<const ColumnInt64 &>(*partition_column).getData();
            for (size_t i = 0; i < rows; ++i)
                values[i] = data[i];
            break;
        }
    }

    UnorderedMapWithMemoryTracking<Int64, size_t> index_by_value;
    VectorWithMemoryTracking<Int64> distinct_values;
    IColumn::Selector selector(rows);
    for (size_t i = 0; i < rows; ++i)
    {
        auto [it, inserted] = index_by_value.emplace(values[i], distinct_values.size());
        if (inserted)
            distinct_values.push_back(values[i]);
        selector[i] = it->second;
    }

    /// Checked before the rows of the block go anywhere: the values that cannot be partitions,
    /// the directories and the columns of the new partitions.
    bool has_new_partitions = false;
    for (Int64 value : distinct_values)
    {
        if (partition_paths.contains(value))
            continue;
        String partition_path = getPathForNewPartition(location, value);
        checkDirectoryForNewTable(partition_path);
        partition_paths.emplace(value, std::move(partition_path));
        has_new_partitions = true;
    }
    if (has_new_partitions)
        checkColumnsForNewPartition(block);

    VectorWithMemoryTracking<String> table_paths;
    table_paths.reserve(distinct_values.size());
    for (Int64 value : distinct_values)
        table_paths.push_back(partition_paths.at(value));

    if (distinct_values.size() == 1)
    {
        appendToTables(table_paths, {block});
        return;
    }

    VectorWithMemoryTracking<Block> blocks(distinct_values.size(), block.cloneEmpty());
    for (size_t column = 0; column < block.columns(); ++column)
    {
        auto scattered = block.getByPosition(column).column->scatter(distinct_values.size(), selector);
        for (size_t i = 0; i < distinct_values.size(); ++i)
            blocks[i].getByPosition(column).column = std::move(scattered[i]);
    }

    appendToTables(table_paths, blocks);
}

void TableWriter::appendToTables(const VectorWithMemoryTracking<String> & table_paths, const VectorWithMemoryTracking<Block> & blocks)
{
    VectorWithMemoryTracking<TableAppend> appends(table_paths.size());
    try
    {
        /// What can be wrong with the rows of the block is found for all tables before the rows get to the files of any of them:
        /// a value that cannot be written is in the rows of one partition, and the rows of the other partitions
        /// are not inserted without it.
        for (size_t i = 0; i < appends.size(); ++i)
            prepareAppend(appends[i], table_paths[i], blocks[i]);
        for (size_t i = 0; i < appends.size(); ++i)
        {
            /// Writing can fail as well: the disk is full, for example.
            if (i > 0)
            {
                fiu_do_on(FailPoints::kdb_fail_after_first_table_of_block,
                    throw Exception(ErrorCodes::FAULT_INJECTED, "Injected failure after the rows of the first partition are written"););
            }
            finishAppend(appends[i]);
        }
    }
    catch (...)
    {
        /// Also the tables that have got their rows: a file that is written is brought back as well.
        for (size_t i = appends.size(); i > 0; --i)
            undoAppend(appends[i - 1]);

        /// A new table that could not be taken back from its place stays with its rows (see `undoAppend`).
        /// Then the names that its rows refer to stay as well, and what the writers know about the files is not kept.
        bool has_table_that_stays = false;
        for (const auto & append : appends)
            has_table_that_stays |= append.is_published;
        if (has_table_that_stays)
            symbols_files.clear();

        /// The lists of symbols are removed before the directories that they are in.
        undoChangesOfSymbolsFiles();

        /// The directories that were created, while nothing is left in them.
        for (size_t i = appends.size(); i > 0; --i)
        {
            const auto & created = appends[i - 1].created_directories;
            for (size_t j = created.size(); j > 0; --j)
            {
                std::error_code ec;
                if (!fs::remove(created[j - 1], ec) || ec)
                    break;
            }
        }
        throw;
    }

    /// The rows refer to the names that the files of symbols got for them.
    for (auto & symbols_file : symbols_files)
        symbols_file.second->keepChanges();

    /// The files of the symbols of the columns of a new table were written where the table was written,
    /// and they have other names now: the next rows of the table find them in its place.
    for (const auto & append : appends)
    {
        if (append.is_published)
            std::erase_if(symbols_files, [&](const auto & file) { return pathFromString(file.first).parent_path() == append.directory; });
    }
}

void TableWriter::prepareAppend(TableAppend & append, const String & table_path, const Block & block)
{
    append.directory = getPlaceOfTable(table_path);
    /// A table has the file with the names of its columns. Something else with this name is refused as what a directory
    /// for a new table must not have.
    append.is_new_table = !fs::is_regular_file(append.directory / columns_file_name);

    UInt64 old_rows = 0;
    if (append.is_new_table)
    {
        checkDirectoryForNewTable(table_path);

        /// A new partition has the columns of the table in the order of the table.
        checkColumnsForNewPartition(block);
        append.names = existing_names.empty() ? block.getNames() : existing_names;
        for (const auto & name : append.names)
            checkNameOfColumn(name);

        /// The table is written in a directory next to its place, and the directory gets the name of the table when
        /// the table is complete: see `finishAppend`. Nothing is written to the place of the table before that,
        /// so what an `INSERT` that was interrupted leaves is a directory with another name: it is not a table,
        /// and it does not stand in the way of the next `INSERT`, which does not have to tell it from the files
        /// of something else to remove it.
        append.table_directory = append.directory;
        append.replaces_empty_directory = fs::exists(append.table_directory);

        /// A directory is recorded when it is created, so what is removed if the rows are not written
        /// is only what this `INSERT` created.
        VectorWithMemoryTracking<fs::path> missing_directories;
        for (fs::path missing = append.table_directory.parent_path(); !missing.empty() && !fs::exists(missing); missing = missing.parent_path())
            missing_directories.push_back(missing);
        append.created_directories.reserve(missing_directories.size() + 1);
        for (size_t i = missing_directories.size(); i > 0; --i)
        {
            if (fs::create_directory(missing_directories[i - 1]))
                append.created_directories.push_back(missing_directories[i - 1]);
        }

        append.directory = createTemporaryDirectoryOfTable(append.table_directory);
        append.created_directories.push_back(append.directory);
    }
    else
    {
        /// The directory of a table in a partition can list a column with the name of the column of the partitions.
        /// The queries do not see it (see `readColumnNames`), and nothing would be written to its file here,
        /// so it would have fewer rows than the other columns after that.
        String column_of_partitions = partition_kind ? String(partitionColumnName(*partition_kind)) : String();
        append.names = readColumnNames(*getLocalFiles(), table_path, {});
        if (!column_of_partitions.empty() && std::find(append.names.begin(), append.names.end(), column_of_partitions) != append.names.end())
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Cannot insert into the kdb+ table {}: it has a file of the column `{}`, which is the column of the partitions. "
                "The queries do not read this file, and an INSERT does not write to it, "
                "so it would have fewer rows than the other columns of the table",
                table_path, column_of_partitions);

        bool same_columns = append.names.size() == block.columns();
        for (const auto & name : append.names)
            same_columns = same_columns && block.has(name);
        if (!same_columns)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Cannot insert into the kdb+ table {}: it has the columns ({}), and the columns to insert are ({}). "
                "All columns of the table and nothing else have to be inserted",
                table_path, fmt::join(append.names, ", "), fmt::join(block.getNames(), ", "));
        old_rows = countSplayedTableRows(*getLocalFiles(), table_path, column_of_partitions);
    }

    /// A table with a key gets the rows of a block in the order of the key.
    Block sorted_block;
    const Block * rows = &block;
    if (!sorting_key.empty())
    {
        sorted_block = sortRowsByKey(block, table_path, append.is_new_table);
        rows = &sorted_block;
    }

    /// The files that a column got are undone if what follows fails, also before the column gets into the list:
    /// a file that was neither finished nor undone undoes itself.
    for (const auto & name : append.names)
    {
        std::optional<size_t> key_position;
        if (auto it = std::find(sorting_key.begin(), sorting_key.end(), name); it != sorting_key.end())
            key_position = it - sorting_key.begin();
        append.columns.push_back(
            appendColumn(pathToString(append.directory / name), rows->getByName(name), old_rows, append.is_new_table, key_position));
    }

    /// The rows of the table are in the order of the key, and rows are only appended to it,
    /// so the first of the new rows must not be before the last row that the table has.
    if (!sorting_key.empty() && !append.is_new_table && old_rows && block.rows())
    {
        for (const auto & name : sorting_key)
        {
            size_t position = std::find(append.names.begin(), append.names.end(), name) - append.names.begin();
            const auto & order = append.columns[position]->last_row_vs_new_rows;
            if (!order)
                throw Exception(ErrorCodes::LOGICAL_ERROR,
                    "The column {} of the key of the kdb+ table {} is not compared with the rows to insert", name, table_path);
            if (*order > 0)
                throwRowsAreBeforeLastRow(table_path, name);
            if (*order < 0)
                break;
        }
    }
}

void TableWriter::throwRowsAreBeforeLastRow(const String & table_path, const String & column_name) const
{
    throw Exception(ErrorCodes::BAD_ARGUMENTS,
        "Cannot insert into the kdb+ table {}: its rows are in the order of its key ({}), and the rows to insert are before "
        "its last row in this order (in the column `{}`). Rows are only appended to a kdb+ table, so they have to be inserted "
        "in the order of the key: by one query, in one thread, with `ORDER BY` in its `SELECT`",
        table_path, fmt::join(sorting_key, ", "), column_name);
}

Block TableWriter::sortRowsByKey(const Block & block, const String & table_path, bool is_new_table)
{
    /// The rows are compared as kdb+ compares the values that the files get: after the conversion to what a file holds,
    /// with the nulls before the other values. See `getKeyColumnAsWritten`.
    Block key;
    SortDescription description;
    for (const auto & name : sorting_key)
    {
        if (!block.has(name))
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "The column `{}` of the key (ORDER BY) of the kdb+ table {} is not among the columns to insert", name, table_path);
        const auto & column = block.getByName(name);

        /// What the file of the column holds, if there is one, as `appendColumn` finds it.
        std::optional<ColumnKind> kind;
        if (!is_new_table)
        {
            FileReader reader(*getLocalFiles(), pathToString(pathFromString(table_path) / name));
            ColumnFileInfo info = readColumnFileInfo(reader);
            if (info.layout == ColumnLayout::Values)
                kind = ColumnKind{info.type, 0};
            else if (info.layout == ColumnLayout::Enum)
                kind = ColumnKind{TypeCode::Symbol, 0};
            else if (info.layout != ColumnLayout::Serialized)
                kind = ColumnKind{info.type, 1};
        }
        if (!kind)
            kind = getKindForNewColumn(column);

        if (!canBeOrdered(*kind))
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "The column `{}` of the kdb+ table {} cannot be in the key (ORDER BY): its values are {} in kdb+, "
                "and the columns of a key are symbols, numbers, dates or times",
                name, table_path, kind->depth == 0 ? typeName(kind->type) : "lists");

        key.insert(getKeyColumnAsWritten(column, *kind));
        description.emplace_back(name, 1, -1);
    }

    if (isAlreadySorted(key, description))
        return block;

    IColumn::Permutation permutation;
    stableGetPermutation(key, description, permutation);
    Block res = block.cloneEmpty();
    for (size_t i = 0; i < block.columns(); ++i)
        res.getByPosition(i).column = block.getByPosition(i).column->permute(permutation, 0);
    return res;
}

void TableWriter::finishAppend(TableAppend & append)
{
    /// A reader takes the number of rows of the table from its first column, so that column is the last one to get the rows:
    /// the rows that are not in all columns yet are not seen.
    for (size_t i = append.columns.size(); i > 0; --i)
    {
        /// For a test: the other columns have the new rows, and the first one does not.
        if (i == 1)
            FailPointInjection::pauseFailPoint(FailPoints::kdb_pause_before_first_column_is_appended);
        append.columns[i - 1]->finish();
    }

    if (append.is_new_table)
    {
        /// The list of the columns is the last file of the table. If it is not written to its end, it removes itself.
        {
            FileWriter columns_file(pathToString(append.directory / columns_file_name), CompressionParams());
            String content = serializeSymbolsFile(append.names);
            columns_file.append(content.data(), content.size());
            columns_file.finish();
        }
        append.has_columns_file = true;

        /// The table appears when its directory gets its name, and it has everything by then: a query that reads
        /// at this moment sees either no table or all of it. An empty directory in the place of the table is replaced.
        /// Something else there has appeared after the place was checked, and the table is not put over it.
        std::error_code ec;
#if defined(OS_WINDOWS)
        /// A directory does not get the name of another directory there, also of an empty one.
        if (append.replaces_empty_directory)
            fs::remove(append.table_directory, ec);
#endif
        fs::rename(append.directory, append.table_directory, ec);
        if (ec)
            throw Exception(ErrorCodes::CANNOT_CREATE_DIRECTORY,
                "Cannot put a new kdb+ table into its place {}: {}. A table is put there as a whole, "
                "in place of nothing or of an empty directory",
                pathToString(append.table_directory), ec.message());
        append.is_published = true;
    }
}

void TableWriter::undoAppend(TableAppend & append)
{
    if (append.is_new_table)
    {
        std::error_code ec;
        if (append.is_published)
        {
            /// The table goes away as it appeared, as a whole: its directory gets back the name that it was written under,
            /// and the files are removed there.
            fs::rename(append.table_directory, append.directory, ec);
            if (ec)
            {
                /// The files of a table that is seen are not removed one by one. It stays with its rows,
                /// and with the names that they refer to: see `appendToTables`.
                LOG_ERROR(getLogger("KDB"), "Cannot take the kdb+ table {} back after a failed INSERT: {}",
                    pathToString(append.table_directory), ec.message());
                return;
            }
            append.is_published = false;
            if (append.replaces_empty_directory)
                fs::create_directory(append.table_directory, ec);
        }

        /// Only the file that was written here: before that, something else with this name can be in the place of the table.
        if (append.has_columns_file)
            fs::remove(append.directory / columns_file_name, ec);
    }

    for (auto & column : append.columns)
        column->undo();
}

std::unique_ptr<ColumnFiles> TableWriter::appendColumn(
    const String & column_path, const ColumnWithTypeAndName & column, UInt64 old_rows, bool is_new_table, std::optional<size_t> key_position)
{
    bool is_first_in_key = key_position && *key_position == 0;
    if (is_new_table)
        return createColumn(
            column_path, getKindForNewColumn(column), column, false, getFormatForNewColumn(column.name), is_first_in_key);

    ColumnFileInfo info;
    {
        FileReader reader(*getLocalFiles(), column_path);
        info = readColumnFileInfo(reader);
    }

    if (info.layout == ColumnLayout::Serialized)
    {
        /// kdb+ writes a column of lists that has no rows as an empty list. It becomes a column of the usual form with the first rows.
        ColumnReader reader(getLocalFiles(), column_path, location.root, domains, tryGetKindForDataType(column.type));
        if (reader.rows() || old_rows)
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "Cannot append to the column {}: it is stored as a serialized object, which cannot be appended to", column_path);
        return createColumn(column_path, getKindForNewColumn(column), column, true, nullptr, is_first_in_key);
    }

    if (info.rows != old_rows)
        throw Exception(ErrorCodes::INCORRECT_DATA,
            "Cannot insert into a kdb+ table: the column {} has {} rows, and the first column of the table has {} rows",
            column_path, info.rows, old_rows);

    auto files = std::make_unique<ColumnFiles>();
    switch (info.layout)
    {
        case ColumnLayout::Values:
            appendValuesColumn(*files, column_path, info, column, key_position);
            break;
        case ColumnLayout::Enum:
            appendEnumColumn(*files, column_path, info, column, key_position);
            break;
        case ColumnLayout::Nested:
            appendNestedColumn(*files, column_path, info, column);
            break;
        case ColumnLayout::AnyMap:
            appendAnyMapColumn(*files, column_path, info, column);
            break;
        case ColumnLayout::Serialized:
            throw Exception(ErrorCodes::LOGICAL_ERROR, "A serialized column is handled above");
    }
    return files;
}

std::unique_ptr<ColumnFiles> TableWriter::createColumn(
    const String & column_path, const ColumnKind & kind, const ColumnWithTypeAndName & column, bool replace, const ColumnFileInfo * like,
    bool set_sorted)
{
    auto files = std::make_unique<ColumnFiles>();
    size_t rows = column.column->size();

    /// Rows cannot be appended to a compressed file in a format of kdb+ before 3.6 (see `prepareHeaderForAppend`),
    /// so such a file is not created either: the next rows of the same `INSERT` could not be written to it.
    auto check_old_format_is_not_compressed = [&]
    {
        if (compression.algorithm != CompressionAlgorithm::None)
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "Cannot create the compressed column {}: the column is in a format of kdb+ before 3.6 in the latest partition of the table, "
                "and rows cannot be appended to a compressed column in such a format. Insert without compression", column_path);
    };

    if (kind.depth == 0 && kind.type == TypeCode::Symbol)
    {
        bool like_enum = like && like->layout == ColumnLayout::Enum;
        String domain = like_enum ? like->enum_domain : default_enum_domain;
        size_t index_size = like_enum ? like->item_size : 8;
        if (index_size != 8)
            check_old_format_is_not_compressed();

        PODArray<char> data;
        const SymbolsFileWriter & symbols = serializeEnum(column, domain, index_size, like_enum && like->rows, data);
        UInt8 attribute = set_sorted && areSymbolsSorted(data, index_size, symbols) ? Attribute::Sorted : Attribute::None;
        auto & file = files->files.emplace_back(std::make_unique<FileWriter>(column_path, compression, replace));
        String file_header = index_size == 8 ? makeEnumFileHeader(domain, rows, attribute) : makeOldEnumFileHeader(domain, rows, attribute);
        file->append(file_header.data(), file_header.size());
        file->append(data);
        return files;
    }

    if (kind.depth == 0)
    {
        ColumnPtr values = castForWrite(column, kind);
        const auto & nullable = assert_cast<const ColumnNullable &>(*values);
        PODArray<char> data;
        serializeValues(kind.type, nullable.getNestedColumn(), getNullMapOrNothing(nullable), 0, rows, data);
        bool is_sorted = set_sorted && hasKnownOrder(kind.type) && areValuesSorted(kind.type, data.data(), rows);

        auto & file = files->files.emplace_back(std::make_unique<FileWriter>(column_path, compression, replace));
        String file_header = makeValuesFileHeader(kind.type, rows, is_sorted ? Attribute::Sorted : Attribute::None);
        file->append(file_header.data(), file_header.size());
        file->append(data);
        return files;
    }

    ColumnPtr lists = castForWrite(column, kind);

    if (like && like->layout == ColumnLayout::Nested && kind == ColumnKind{like->type, 1})
    {
        /// The format of kdb+ before 3.6: see `appendNestedColumn`.
        check_old_format_is_not_compressed();

        PODArray<char> values;
        PODArray<char> ends;
        serializeNestedLists(kind, *lists, 0, values, ends);

        auto & values_file = files->files.emplace_back(std::make_unique<FileWriter>(column_path + "#", compression));
        values_file->append(values);

        auto & file = files->files.emplace_back(std::make_unique<FileWriter>(column_path, compression, replace));
        String file_header = makeNestedFileHeader(kind.type, rows);
        file->append(file_header.data(), file_header.size());
        file->append(ends);
        return files;
    }

    /// Lists: a reference per row in the file of the column, the objects in the file with `#` appended to the name,
    /// and their symbols, if they have symbols, in the file with `##` appended to the name.
    SymbolsFileWriter * symbols = kind.type == TypeCode::Symbol ? &getSymbolsFileWriter(column_path + "##", false) : nullptr;

    String arena_header = makeAnyMapArenaHeader();
    ArenaWriter arena(kind, arena_header.size(), symbols);
    PODArray<char> slots(rows * 8);
    for (size_t i = 0; i < rows; ++i)
        unalignedStoreLittleEndian<UInt64>(slots.data() + i * 8, arena.writeRow(*lists, i));

    auto & arena_file = files->files.emplace_back(std::make_unique<FileWriter>(column_path + "#", compression));
    arena_file->append(arena_header.data(), arena_header.size());
    arena_file->append(arena.getData());

    auto & file = files->files.emplace_back(std::make_unique<FileWriter>(column_path, compression, replace));
    String file_header = makeAnyMapFileHeader(rows);
    file->append(file_header.data(), file_header.size());
    file->append(slots);
    return files;
}

void TableWriter::appendValuesColumn(
    ColumnFiles & files, const String & column_path, const ColumnFileInfo & info, const ColumnWithTypeAndName & column,
    std::optional<size_t> key_position)
{
    size_t rows = column.column->size();
    ColumnPtr values = castForWrite(column, {info.type, 0});
    const auto & nullable = assert_cast<const ColumnNullable &>(*values);
    PODArray<char> data;
    serializeValues(info.type, nullable.getNestedColumn(), getNullMapOrNothing(nullable), 0, rows, data);

    /// The attribute `s#` stays if the values are in the order with the new rows as well.
    bool keeps_order = false;
    if (hasKnownOrder(info.type) && (key_position || info.attribute == Attribute::Sorted))
    {
        if (info.rows && rows)
        {
            char last_value[16];
            FileReader reader(*getLocalFiles(), column_path);
            reader.read(info.data_offset + (info.rows - 1) * info.item_size, last_value, info.item_size);
            files.last_row_vs_new_rows = compareValues(info.type, last_value, data.data());
            if (key_position == 0uz && *files.last_row_vs_new_rows > 0)
                throwRowsAreBeforeLastRow(pathToString(pathFromString(column_path).parent_path()), column.name);
        }
        bool strictly = keepsAttributeOnlyWithIncreasingValues(key_position);
        keeps_order = info.attribute == Attribute::Sorted
            && (!files.last_row_vs_new_rows || *files.last_row_vs_new_rows < (strictly ? 0 : 1))
            && areValuesSorted(info.type, data.data(), rows, strictly);
    }

    auto & file = files.files.emplace_back(std::make_unique<FileWriter>(column_path));
    prepareHeaderForAppend(*file, info, info.rows + rows, keeps_order);
    file->append(data);
}

SymbolsFileWriter & TableWriter::serializeEnum(
    const ColumnWithTypeAndName & column, const String & domain_name, size_t index_size, bool domain_is_in_use, PODArray<char> & data)
{
    /// The name of the file is taken from the header of a file, so it cannot be trusted.
    if (!isSafeFileName(domain_name))
        throw Exception(ErrorCodes::INCORRECT_DATA, "A column of a kdb+ table refers to a list of symbols with an incorrect name");

    /// The rows that the table has are the numbers of their symbols in the list. A new list in place of the one
    /// that is not found would give these numbers to other symbols.
    String domain_path = pathToString(pathFromString(location.root) / domain_name);
    if (domain_is_in_use && !fs::exists(pathFromString(domain_path)))
        throw Exception(ErrorCodes::FILE_DOESNT_EXIST,
            "The column {} of the kdb+ table {} has symbols of the list {}, and there is no such file. The lists of symbols are files "
            "in the directory of the database. For a table in a partition of a partitioned database, "
            "specify the directory of the database and the name of the table", column.name, location.path, domain_path);

    checkNameOfTableWithSymbols(location.path, domain_name);

    size_t rows = column.column->size();
    ColumnPtr symbols_column = castForWrite(column, {TypeCode::Symbol, 0});
    const auto & low_cardinality = assert_cast<const ColumnLowCardinality &>(*symbols_column);
    const auto & dictionary = assert_cast<const ColumnNullable &>(*low_cardinality.getDictionary().getNestedColumn());
    const IColumn & indexes = low_cardinality.getIndexes();
    size_t dictionary_size = dictionary.size();

    /// The dictionary can have values that the rows do not have. Only the symbols of the rows go to the file of symbols.
    PODArray<UInt8> is_used(dictionary_size, 0);
    for (size_t i = 0; i < rows; ++i)
        is_used[indexes.getUInt(i)] = 1;

    /// The null of a symbol is an empty name, and kdb+ writes it as the null of an index, not as a symbol of the list.
    constexpr UInt64 no_name = std::numeric_limits<UInt64>::max();
    VectorWithMemoryTracking<std::string_view> names;
    PODArray<UInt64> name_of_value(dictionary_size, no_name);
    for (size_t i = 0; i < dictionary_size; ++i)
    {
        if (!is_used[i] || dictionary.isNullAt(i))
            continue;
        std::string_view name = dictionary.getNestedColumn().getDataAt(i);
        if (name.empty())
            continue;
        name_of_value[i] = names.size();
        names.push_back(name);
    }

    PODArray<UInt64> positions;
    SymbolsFileWriter & symbols = getSymbolsFileWriter(domain_path, true);
    symbols.enumerate(names, positions);

    data.resize(rows * index_size);
    for (size_t i = 0; i < rows; ++i)
    {
        UInt64 name = name_of_value[indexes.getUInt(i)];
        if (index_size == 8)
        {
            Int64 index = name == no_name ? std::numeric_limits<Int64>::min() : static_cast<Int64>(positions[name]);
            unalignedStoreLittleEndian<Int64>(data.data() + i * 8, index);
        }
        else
        {
            if (name != no_name && positions[name] > static_cast<UInt64>(std::numeric_limits<Int32>::max()))
                throw Exception(ErrorCodes::TOO_LARGE_ARRAY_SIZE,
                    "The list of symbols is too long for a column in the format of kdb+ before 3.6, which has indices of 4 bytes");
            Int32 index = name == no_name ? std::numeric_limits<Int32>::min() : static_cast<Int32>(positions[name]);
            unalignedStoreLittleEndian<Int32>(data.data() + i * 4, index);
        }
    }

    return symbols;
}

void TableWriter::appendEnumColumn(
    ColumnFiles & files, const String & column_path, const ColumnFileInfo & info, const ColumnWithTypeAndName & column,
    std::optional<size_t> key_position)
{
    size_t rows = column.column->size();
    PODArray<char> data;
    const SymbolsFileWriter & symbols = serializeEnum(column, info.enum_domain, info.item_size, info.rows != 0, data);

    /// The attribute `s#` stays if the symbols are in the order with the new rows as well.
    bool keeps_order = false;
    if (key_position || info.attribute == Attribute::Sorted)
    {
        if (info.rows && rows)
        {
            char last_index[8];
            FileReader reader(*getLocalFiles(), column_path);
            reader.read(info.data_offset + (info.rows - 1) * info.item_size, last_index, info.item_size);
            auto last_name = getSymbolOfIndex(last_index, info.item_size, symbols);
            auto first_new_name = getSymbolOfIndex(data.data(), info.item_size, symbols);
            if (!last_name || !first_new_name)
                throw Exception(ErrorCodes::INCORRECT_DATA,
                    "The last row of the column {} refers to a symbol that the list of symbols {} does not have",
                    column_path, pathToString(pathFromString(location.root) / info.enum_domain));
            files.last_row_vs_new_rows = last_name->compare(*first_new_name);
            if (key_position == 0uz && *files.last_row_vs_new_rows > 0)
                throwRowsAreBeforeLastRow(pathToString(pathFromString(column_path).parent_path()), column.name);
        }
        bool strictly = keepsAttributeOnlyWithIncreasingValues(key_position);
        keeps_order = info.attribute == Attribute::Sorted
            && (!files.last_row_vs_new_rows || *files.last_row_vs_new_rows < (strictly ? 0 : 1))
            && areSymbolsSorted(data, info.item_size, symbols, strictly);
    }

    auto & file = files.files.emplace_back(std::make_unique<FileWriter>(column_path));
    prepareHeaderForAppend(*file, info, info.rows + rows, keeps_order);
    file->append(data);
}

void TableWriter::appendNestedColumn(
    ColumnFiles & files, const String & column_path, const ColumnFileInfo & info, const ColumnWithTypeAndName & column)
{
    /// The format of kdb+ before 3.6: the values of all lists in the file with `#` appended to the name,
    /// and in the file of the column, for every row, the number of values up to the end of its list.
    ColumnKind kind{info.type, 1};
    size_t rows = column.column->size();
    size_t value_size = valueSize(kind.type);
    ColumnPtr lists = castForWrite(column, kind);

    UInt64 last_end = 0;
    if (info.rows)
    {
        FileReader reader(*getLocalFiles(), column_path);
        last_end = unalignedLoadLittleEndian<UInt64>(reader.view(info.data_offset + (info.rows - 1) * 8, 8));
    }

    auto values_file = std::make_unique<FileWriter>(column_path + "#");
    /// Without a multiplication: the end of the last list is a number from a file, so it can be any number.
    if (values_file->size() % value_size || values_file->size() / value_size != last_end)
        throw Exception(ErrorCodes::INCORRECT_DATA,
            "Cannot append to the column {}: the file with the values of its lists has {} bytes, and the lists end at the value {} of {} bytes",
            column_path, values_file->size(), last_end, value_size);

    PODArray<char> values;
    PODArray<char> ends;
    serializeNestedLists(kind, *lists, last_end, values, ends);

    values_file->append(values);
    files.files.push_back(std::move(values_file));

    auto & file = files.files.emplace_back(std::make_unique<FileWriter>(column_path));
    prepareHeaderForAppend(*file, info, info.rows + rows);
    file->append(ends);
}

void TableWriter::appendAnyMapColumn(
    ColumnFiles & files, const String & column_path, const ColumnFileInfo & info, const ColumnWithTypeAndName & column)
{
    /// What the lists are made of is told by the rows that the column has. If they do not tell, by the type of the column to insert.
    ColumnKind kind;
    {
        ColumnReader reader(getLocalFiles(), column_path, location.root, domains, tryGetKindForDataType(column.type));
        kind = reader.getKind();
    }

    size_t rows = column.column->size();
    ColumnPtr lists = castForWrite(column, kind);
    SymbolsFileWriter * symbols = kind.type == TypeCode::Symbol ? &getSymbolsFileWriter(column_path + "##", false) : nullptr;

    auto arena_file = std::make_unique<FileWriter>(column_path + "#");
    ArenaWriter arena(kind, arena_file->size(), symbols);
    PODArray<char> slots(rows * 8);
    for (size_t i = 0; i < rows; ++i)
        unalignedStoreLittleEndian<UInt64>(slots.data() + i * 8, arena.writeRow(*lists, i));

    arena_file->append(arena.getData());
    files.files.push_back(std::move(arena_file));

    auto & file = files.files.emplace_back(std::make_unique<FileWriter>(column_path));
    prepareHeaderForAppend(*file, info, info.rows + rows);
    file->append(slots);
}

}

}
