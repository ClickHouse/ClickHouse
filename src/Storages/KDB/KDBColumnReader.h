#pragma once

#include <Columns/ColumnArray.h>
#include <Columns/ColumnNullable.h>
#include <Columns/IColumn.h>
#include <Common/HashTable/HashSet.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Storages/KDB/KDBFile.h>
#include <Storages/KDB/KDBFormat.h>
#include <Storages/KDB/KDBTypes.h>

#include <mutex>
#include <optional>


namespace DB::KDB
{

/// Loads the lists of symbols once for all columns and threads that read them.
class SymbolDomainCache
{
public:
    /// `files` is where the file of the list is.
    SymbolDomainPtr get(const FilesPtr & files, const String & path);

    /// The list as the file has it now, if the file has more symbols than `domain`, which was loaded before, and `domain` otherwise.
    /// The file only grows: another query or kdb+ can append symbols to it while a query reads the table,
    /// and the rows that were written after that refer to them.
    SymbolDomainPtr getWithAppendedSymbols(const SymbolDomainPtr & domain);

private:
    std::mutex mutex;
    UnorderedMapWithMemoryTracking<String, SymbolDomainPtr> domains;
};


/** Builds a column of ClickHouse out of the values of kdb+.
  * The column has the type `getDataType(kind, true)`: lists are arrays, lists of chars are strings,
  * and the values with a distinct null are `Nullable`.
  */
class ColumnBuilder
{
public:
    explicit ColumnBuilder(const ColumnKind & kind_);

    [[nodiscard]] const ColumnKind & getKind() const { return kind; }

    /// Appends values of a fixed-width type, in the form of the file, to the innermost level.
    void appendValues(const char * data, size_t count);
    /// The same for the values of a serialized object: as many as there are in `data`.
    void appendValues(std::string_view data);
    /// Appends a string or a symbol to the innermost level.
    void appendString(std::string_view value);
    /// Tells that everything that was appended to the level below since the last call is one array of the level.
    /// The outermost level is 0.
    void finishArray(size_t level);
    /// The same, with the size of the level below at the end of the array told by the caller.
    void finishArray(size_t level, UInt64 size_below);

    /// Makes room for the bytes of the strings that are going to be appended, if the values are strings.
    /// Otherwise the bytes of a column are moved to a larger place again and again while its rows are appended.
    void reserveStringBytes(size_t bytes);
    /// How many bytes the strings that were appended take.
    [[nodiscard]] size_t getStringBytes() const;

    /// Returns what is built and starts from scratch.
    ColumnPtr finish();

private:
    void reset();

    ColumnKind kind;
    size_t array_levels = 0;
    MutableColumnPtr values;
    ColumnUInt8::MutablePtr null_map;
    NullMap unused_null_map;
    VectorWithMemoryTracking<ColumnArray::ColumnOffsets::MutablePtr> offsets;
};


/// The kind of a column that a serialized object makes; nothing, if the object does not tell it, like a list of empty lists without a type.
std::optional<ColumnKind> inferKind(const Object & object, const String & path);

/// The number of rows in the file of a column. What the rows are is not looked at,
/// so the rows of a column that cannot be read are counted as well.
UInt64 countColumnRows(const IFiles & files, const String & path);

/// Makes a column out of a serialized object: a vector or a list with an item per row.
/// `root` is the directory with the lists of symbols that the enumerations of the object refer to.
ColumnPtr makeColumn(const Object & object, const ColumnKind & kind, const String & path, const String & root, SymbolDomainCache & domains);


/// Reads the rows of a column of a splayed table.
class ColumnReader
{
public:
    /// `files` is where the files of the column are: the local file system or an object storage.
    /// `root` is the directory of the database: the lists of symbols are there, and it is a directory of the local file system.
    /// `hint` is the kind to read the column as, if its content does not tell the kind.
    ColumnReader(
        const FilesPtr & files_, const String & path_, const String & root_, SymbolDomainCache & domains_, std::optional<ColumnKind> hint);

    [[nodiscard]] UInt64 rows() const { return num_rows; }
    [[nodiscard]] const ColumnKind & getKind() const { return kind; }

    /// Finds the list of symbols of an enumeration, or the names of the symbols of a column of lists. They are found when
    /// the first rows are read otherwise, so that the columns of a table can be told without them. A source of a query
    /// calls this for every column that the query takes: a list of symbols that is not there, or a file that is not
    /// a list of symbols, fails the query whatever rows it reads.
    void loadSymbols();
    /// The path of the list of symbols that the rows of an enumeration refer to, which is a local file in the directory
    /// of the database: what the rows are read as depends on its content. Nothing for a column that is not an enumeration.
    [[nodiscard]] std::optional<String> getPathOfSymbolsList() const;
    /// False if the content of the column does not tell the kind: it is a column of lists, and all of them are empty.
    [[nodiscard]] bool isKindTold() const { return kind_is_told; }
    /// The type of the columns that `read` returns.
    [[nodiscard]] DataTypePtr getType() const { return getDataType(kind, true); }

    /// The rows of a column of lists, and the lists, can refer to the same objects, so the rows can be larger than the file
    /// of the objects: by `max_repeated_objects_size` bytes at most, if it is not zero.
    ColumnPtr read(UInt64 offset, UInt64 count, UInt64 max_repeated_objects_size);

    /// The rows of a column with plain rows as the file has them: `count` values of the same size, one after another.
    /// Two rows with the same bytes have one value in the file. The rows that `read` returns with one value can have different
    /// values there: the types of ClickHouse do not have all values of the temporal types of kdb+.
    String readRaw(UInt64 offset, UInt64 count);

    /// True if the rows are values of a fixed-width type or symbols, one after another in the file.
    /// Only such a column has an attribute and an order of its rows.
    [[nodiscard]] bool hasPlainRows() const { return info.layout == ColumnLayout::Values || info.layout == ColumnLayout::Enum; }
    /// The attribute of the column (see `Attribute`), as it was when the file was opened.
    [[nodiscard]] UInt8 getAttribute() const { return hasPlainRows() ? info.attribute : Attribute::None; }

    /// The index of a column with the attribute `p#`: the rows with the same value are together, and the file tells where.
    struct PartedIndex
    {
        /// The value of every group of rows, in the order of the groups: a column of the type of `getType`.
        ColumnPtr values;
        /// The first row of every group, and the number of the rows of the column after them.
        PODArray<UInt64> starts;
    };

    /// Reads the index. Nothing, if the column does not have the attribute `p#`, or does not have it anymore:
    /// an `INSERT` removes it with the index.
    std::optional<PartedIndex> readPartedIndex();

private:
    struct ArenaObject
    {
        UInt8 type = 0;
        bool is_atom = false;
        /// A list of references to other objects.
        bool is_list = false;
        UInt64 count = 0;
        UInt64 data_offset = 0;
        /// The size of the values, or of the references of a list.
        UInt64 data_size = 0;
    };

    ColumnPtr readValues(UInt64 offset, UInt64 count);
    ColumnPtr readEnum(UInt64 offset, UInt64 count);
    /// Makes a column out of `count` indices of symbols in `buffer`. `what` and `first` tell what the indices are, for a message:
    /// the rows from `first`, or the groups of the index.
    ColumnPtr makeEnumColumn(UInt64 count, std::string_view what, UInt64 first);
    /// Fills `index` from the file. Returns what is wrong with the index, if something is.
    std::optional<String> readPartedIndexImpl(PartedIndex & index);
    ColumnPtr readNested(UInt64 offset, UInt64 count);
    ColumnPtr readAnyMap(UInt64 offset, UInt64 count, UInt64 max_repeated_objects_size);

    ArenaObject readArenaObject(UInt64 slot);
    std::optional<ColumnKind> inferArenaKind(UInt64 slot, size_t depth, HashSet<UInt64> & lists_without_kind);
    void appendArenaObject(ColumnBuilder & builder, UInt64 slot, size_t level);
    std::string_view getArenaSymbol(const char * index_data);

    FilesPtr files;
    String path;
    String root;
    SymbolDomainCache & domains;

    FileReader file;
    ColumnFileInfo info;
    ColumnKind kind;
    bool kind_is_told = true;
    UInt64 num_rows = 0;

    /// The file with `#` appended to the name: the values of the lists or the objects of the rows.
    std::optional<FileReader> companion;
    /// The symbols of the objects of the rows: the file with `##` appended to the name. The kind of the column is told
    /// without them, so they are loaded by `loadSymbols`, once for all readers of the column: every thread of a query
    /// has its own reader.
    SymbolDomainPtr arena_symbols;
    /// How many bytes the objects of the rows that are being read can still take, if it is limited. See `appendArenaObject`.
    std::optional<UInt64> arena_budget;

    SymbolDomainPtr domain;
    /// The position of a symbol in the dictionary of the column that is being read, plus one, by the number of the symbol.
    /// The list of symbols is the one of the database, and every thread of a query has a reader of every column,
    /// so the array is made only if the list is not much longer than the rows that are read at once. See `makeEnumColumn`.
    PaddedPODArray<UInt32> domain_positions;

    /// The whole column of the `Serialized` layout: the content of the file until the column is made out of it.
    PODArray<char> serialized_content;
    ColumnPtr serialized_column;

    PODArray<char> buffer;

    /// How many rows were read last, and how many bytes their strings took. The next rows take about as many.
    UInt64 rows_read_last = 0;
    size_t string_bytes_read_last = 0;
};


/// Converts a column that is read from a file, of the type `getDataType(kind, true)`, to the type of the table.
/// A null becomes the default value if the type of the table is not `Nullable`. If it is `Nullable`, every null of kdb+ is NULL,
/// including the ones that are ordinary values in ClickHouse: the empty symbol, the space char, the NaN and the zero guid.
/// It is so inside of the lists as well. An empty string is not a null: only a symbol is.
ColumnPtr convertColumn(const ColumnPtr & column, const ColumnKind & kind, const DataTypePtr & to);
/// The same for a column that is not read from a file and has no symbols, like the column of the partitions.
ColumnPtr convertColumn(const ColumnPtr & column, const DataTypePtr & from, const DataTypePtr & to);

}
