#pragma once

#include <Columns/ColumnNullable.h>
#include <Columns/ColumnsNumber.h>
#include <Columns/IColumn.h>
#include <Common/PODArray.h>
#include <Core/ColumnWithTypeAndName.h>
#include <Core/Types.h>
#include <DataTypes/IDataType.h>

#include <optional>


namespace DB::KDB
{

/// Type codes of kdb+ values, as they are written in the files.
namespace TypeCode
{
    constexpr UInt8 List = 0;
    constexpr UInt8 Boolean = 1;
    constexpr UInt8 GUID = 2;
    constexpr UInt8 Byte = 4;
    constexpr UInt8 Short = 5;
    constexpr UInt8 Int = 6;
    constexpr UInt8 Long = 7;
    constexpr UInt8 Real = 8;
    constexpr UInt8 Float = 9;
    constexpr UInt8 Char = 10;
    constexpr UInt8 Symbol = 11;
    constexpr UInt8 Timestamp = 12;
    constexpr UInt8 Month = 13;
    constexpr UInt8 Date = 14;
    constexpr UInt8 DateTime = 15;
    constexpr UInt8 Timespan = 16;
    constexpr UInt8 Minute = 17;
    constexpr UInt8 Second = 18;
    constexpr UInt8 Time = 19;
    /// 20 .. 76 are enumerations: indices into a list of symbols. Files only have 20.
    constexpr UInt8 EnumFirst = 20;
    constexpr UInt8 EnumLast = 76;
    /// A mapped list of arbitrary objects, kdb+ 3.6 and newer.
    constexpr UInt8 AnyMap = 77;
    /// 77 + t is a mapped list of vectors of type t, kdb+ before 3.6.
    constexpr UInt8 NestedFirst = 78;
    constexpr UInt8 NestedLast = 96;
    constexpr UInt8 Table = 98;
    constexpr UInt8 Dict = 99;
    constexpr UInt8 SortedDict = 127;
}

/// The attribute of a vector: `s#` (sorted), `u#` (unique), `p#` (parted), `g#` (grouped).
/// A file with `u#`, `p#` or `g#` has an index after the values.
namespace Attribute
{
    constexpr UInt8 None = 0;
    constexpr UInt8 Sorted = 1;
    constexpr UInt8 Unique = 2;
    constexpr UInt8 Parted = 3;
    constexpr UInt8 Grouped = 4;
}

/// The size of a value of a fixed-width type in bytes, 0 for any other type.
size_t valueSize(UInt8 type);

/// The name of a type in q, for messages.
String typeName(UInt8 type);

/// What the rows of a column hold.
struct ColumnKind
{
    /// A fixed-width type or `TypeCode::Symbol`.
    UInt8 type = 0;
    /// How many levels of lists a row has: 0 for a column of plain values.
    /// A string is a list of `TypeCode::Char`, so a column of strings has depth 1.
    UInt8 depth = 0;

    bool operator==(const ColumnKind & other) const = default;
};

/// The deepest lists that the rows of a column can have.
constexpr UInt8 max_kind_depth = 17;

String kindName(const ColumnKind & kind);

/// The kind of a column of lists whose files do not tell what the lists are made of: all of them are empty, or there are no rows.
/// `hint` is what the query wants the column to be. It is taken if it is a kind of lists; otherwise the column is a column of strings,
/// which are the most frequent lists.
ColumnKind getKindOfEmptyLists(const std::optional<ColumnKind> & hint);

/// True if the type has a null that ClickHouse cannot represent in the value itself.
/// The null of `real` and `float` is NaN, the null of `symbol` is an empty name and so on: these stay as they are.
bool hasDistinctNull(UInt8 type);

/// The ClickHouse type that the values of a fixed-width type are read into, without `Nullable`.
DataTypePtr getValueDataType(UInt8 type);

/// The ClickHouse type that a column is read into.
/// With `make_nullable`, the values that have a distinct null are `Nullable`.
DataTypePtr getDataType(const ColumnKind & kind, bool make_nullable);

/// What a column of the ClickHouse type is written as, if the table does not have this column yet.
/// Nothing, if a kdb+ table cannot have values of the type. An array of chars is such a type: it is a string in kdb+,
/// so it would not be read back as an array. Arrays that are nested deeper than `max_kind_depth` are not stored either.
std::optional<ColumnKind> tryGetKindForDataType(const DataTypePtr & data_type);
ColumnKind getKindForDataType(const DataTypePtr & data_type);

/// Appends `count` values of a fixed-width type, located at `data`, to `column`, which has the type of `getValueDataType`.
/// Appends one byte per value to `null_map`: 1 for a null, in whose place the column gets the default value.
void appendValues(UInt8 type, const char * data, size_t count, IColumn & column, NullMap & null_map);

/// Appends `count` values of `column`, starting from `offset`, to `out`, in the form of the file.
/// `column` has the type of `getValueDataType`. A row with a non-zero byte in `null_map`, if there is one, is written as a null.
void serializeValues(UInt8 type, const IColumn & column, const UInt8 * null_map, size_t offset, size_t count, PODArray<char> & out);

/// True if the order of the values of the type in kdb+ is known to be the order of the values that they are read as,
/// so the rows of a column of the type can be looked for by the order: for the attribute `s#` and for the key of a table.
/// A null is the first value in this order. `char` and `guid` are not such types: nothing tells how kdb+ orders them.
bool hasKnownOrder(UInt8 type);

/// True if the rows of a column of the kind can be in an order that is known: values of a type with a known order, or symbols,
/// which are in the order of their names.
bool canBeOrdered(const ColumnKind & kind);

/// True if the values of a column that are read as `natural` (see `getDataType`) are in the same order
/// after they are converted to `declared`, the type of the column in a table of ClickHouse: the types are the same,
/// or `declared` is a wider one. `Nullable` and `LowCardinality` do not matter.
bool keepsOrder(const DataTypePtr & natural, const DataTypePtr & declared);

/// True for the temporal types of kdb+. The types of ClickHouse that they are read as do not have all their values:
/// the values out of the range of a type are read as its closest value, and a `datetime`, which is a number of days
/// with a fraction, is read with milliseconds. So two rows that are read with one value can have different values in the file.
bool isTemporalType(UInt8 type);

/// True if such a conversion also gives different values for different values. A `DateTime64` of a smaller scale does not:
/// many values of the file are one value of it. The values that are read with one value are then not rows with one value
/// of the file, so they are not in the order of the next columns of a key.
bool keepsDifferentValues(const DataTypePtr & natural, const DataTypePtr & declared);

/// Compares two values of a fixed-width type with a known order, in the form of the file.
int compareValues(UInt8 type, const char * left, const char * right);

/// True if `count` values of such a type at `data` do not decrease. With `strictly`, every value is greater than the one before it.
bool areValuesSorted(UInt8 type, const char * data, size_t count, bool strictly = false);

/// A column of numbers with `count` values of such a type at `data`, as the file has them, without a conversion
/// to what they are read as: the order of the numbers of this column, with the NaN before the other numbers,
/// is the order of `compareValues`. The name of the column is empty.
ColumnWithTypeAndName getValuesAsNumbers(UInt8 type, const char * data, size_t count);

/// The partition kinds of a partitioned database: the name of the virtual column tells the kind.
enum class PartitionKind : uint8_t
{
    Date,
    Month,
    Year,
    Int,
};

const char * partitionColumnName(PartitionKind kind);
DataTypePtr getPartitionDataType(PartitionKind kind);

/// The values of the column of the partitions choose the directories for the rows, so the column to insert has to be
/// of a type whose values are the partitions without a conversion that can change them: a date for `date` and `month`,
/// an integer for `year` and `int`. Throws if `type` is another one.
void checkTypeOfPartitionColumnToInsert(PartitionKind kind, const DataTypePtr & type);

/// Parses the name of a partition directory: `2024.01.31`, `2024.01`, `2024` or `17`.
/// The value is the number of days since 1970-01-01 for `Date` and `Month` (the first day of the month), and the number itself otherwise.
bool tryParsePartitionName(std::string_view name, PartitionKind & kind, Int64 & value);
bool tryParsePartitionNameOfKind(std::string_view name, PartitionKind kind, Int64 & value);
String formatPartitionName(PartitionKind kind, Int64 value);

}
