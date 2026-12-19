#pragma once

#include <Columns/ColumnString.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Core/Types.h>
#include <Storages/KDB/KDBFile.h>
#include <Storages/KDB/KDBTypes.h>


namespace DB::KDB
{

/// How the file of a column keeps its rows.
enum class ColumnLayout : uint8_t
{
    /// Values of a fixed-width type, one after another.
    Values,
    /// Indices in a list of symbols, which is a file in the root of the database (`sym`).
    Enum,
    /// kdb+ 3.6 and newer: a reference per row to an object in the file with `#` appended to the name.
    AnyMap,
    /// kdb+ before 3.6: the end of the list of every row among the values in the file with `#` appended to the name.
    Nested,
    /// A serialized object, like in the IPC protocol. It is read as a whole.
    Serialized,
};

struct ColumnFileInfo
{
    ColumnLayout layout = ColumnLayout::Values;
    /// The type of values for `Values`, the type of values in the lists for `Nested`.
    UInt8 type = 0;
    UInt8 attribute = Attribute::None;
    /// The size of what the file has for a row: a value, an index, a reference.
    UInt8 item_size = 0;
    /// Where the items start.
    UInt64 data_offset = 0;
    /// Where the header keeps the attribute and the number of rows.
    UInt64 attribute_offset = 0;
    UInt64 count_offset = 0;
    UInt64 rows = 0;
    /// The number of rows as the header has it. Only kdb+ before 4.1 keeps it up to date,
    /// so the number of rows is told by the size of the file, unless there is an index after the items.
    UInt64 header_count = 0;
    /// The name of the file with the symbols of `Enum`.
    String enum_domain;
};

/// The size of the page that the files of kdb+ 3.6 and newer start with.
constexpr UInt64 file_page_size = 4096;
/// Where such a page describes the file.
constexpr UInt64 file_page_description_offset = 4080;
/// The size of the header of the other files.
constexpr UInt64 file_header_size = 16;

/// Reads the header of the file of a column. For `Serialized`, only the layout is filled.
ColumnFileInfo readColumnFileInfo(FileReader & file);

/// The headers that new files get. `attribute` is the attribute of the column: the ones without an index can be set.
String makeValuesFileHeader(UInt8 type, UInt64 rows, UInt8 attribute = Attribute::None);
String makeEnumFileHeader(const String & domain, UInt64 rows, UInt8 attribute = Attribute::None);
String makeAnyMapFileHeader(UInt64 rows);
String makeAnyMapArenaHeader();
/// The headers of the formats of kdb+ before 3.6, for the new partitions of a table that is in these formats:
/// an enumeration with indices of 4 bytes, and a column of lists of values of `type` (see `ColumnLayout::Nested`).
String makeOldEnumFileHeader(const String & domain, UInt64 rows, UInt8 attribute = Attribute::None);
String makeNestedFileHeader(UInt8 type, UInt64 rows);


/// A serialized object.
struct Object
{
    UInt8 type = 0;
    /// One value, not a vector.
    bool is_atom = false;
    UInt8 attribute = Attribute::None;
    /// The number of values of a vector, 1 for an atom.
    UInt64 count = 0;
    /// The values of a fixed-width type.
    std::string_view data;
    /// The names, if the type is `TypeCode::Symbol`.
    VectorWithMemoryTracking<std::string_view> symbols;
    /// If the type is `TypeCode::EnumFirst`: the name of the list of symbols. The values are 32-bit positions in it.
    std::string_view enum_domain;
    /// The items of a list; the keys and the values of a dictionary; the dictionary of the columns of a table.
    VectorWithMemoryTracking<Object> items;
};

/// Parses the content of a file with a serialized object. The object refers to `content`.
Object parseObjectFile(std::string_view content, const String & path);

/// Serializes a list of symbols into a file, as it is done for the list of columns (`.d`) and for the file of symbols (`sym`).
String serializeSymbolsFile(const Strings & names);

/// Reads a file with a list of symbols that is written as a whole, such as the list of columns (`.d`).
/// Unlike the file of symbols (`sym`), which kdb+ appends to, a file that is empty or ends in the middle of a name is not correct.
Strings readSymbolsFile(const IFiles & files, const String & path);

/// True, if the name can be the name of a file in a directory: the names of columns come from a file and cannot be trusted.
bool isSafeFileName(std::string_view name);


/// The symbols of an enumeration: the content of the file `sym` in the root of a database.
/// The file only grows, so what is loaded stays valid, and `update` loads what was added.
class SymbolDomain
{
public:
    /// Loads the file. `files_` is where it is.
    SymbolDomain(const FilesPtr & files_, const String & path_);
    /// Does not load anything: the content of the file is given to `parse`.
    struct Empty {};
    SymbolDomain(const String & path_, Empty);

    [[nodiscard]] const String & getPath() const { return path; }
    /// Where the file was loaded from. Nothing, if it was not loaded: see `Empty`.
    [[nodiscard]] const FilesPtr & getFiles() const { return files; }
    [[nodiscard]] size_t size() const { return names->size(); }
    [[nodiscard]] const ColumnString & getNames() const { return *names; }

    /// Loads the names that were appended to the file since it was loaded.
    void update(FileReader & file);

    /// Takes the names out of the next bytes of the file: the header, if nothing is loaded yet, and the names that are complete.
    void parse(const char * data, size_t size);

    /// The size of the part of the file that is loaded.
    [[nodiscard]] UInt64 loadedSize() const { return loaded_size; }

private:
    FilesPtr files;
    String path;
    ColumnString::MutablePtr names;
    UInt64 loaded_size = 0;
};

using SymbolDomainPtr = std::shared_ptr<const SymbolDomain>;

/// The size of the header of a file with a list of symbols.
constexpr UInt64 symbols_file_header_size = 8;

}
