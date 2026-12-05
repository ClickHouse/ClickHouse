#pragma once

#include <memory>
#include <string_view>

#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Columns/IColumn.h>
#include <Core/MySQL/MySQLBinlogEvents.h>
#include <Core/MySQL/MySQLCharset.h>
#include <Databases/MySQL/MySQLTableSchema.h>
#include <DataTypes/Serializations/ISerialization.h>

namespace DB::MySQLReplication
{

class PayloadReader;

/// The character sets of the collations of a server by the identifiers of the collations.
using CollationCharsets = UnorderedMapWithMemoryTracking<UInt32, String>;

/** Puts the values of a column of a MySQL table to a column of ClickHouse of the type `getClickHouseType`.
  *
  * The values come in two forms: as text in the result of the query which reads the table at the beginning
  * (in a session with the `utf8mb4` character set and the UTC time zone), and in the binary form in the events
  * of the binary log. The same value in both forms gives the same value in ClickHouse: the two forms meet here.
  */
class ValueConverter
{
public:
    explicit ValueConverter(const ColumnDefinition & definition_);
    ~ValueConverter();

    ValueConverter(ValueConverter &&) noexcept;

    [[nodiscard]] const ColumnDefinition & getDefinition() const { return definition; }
    [[nodiscard]] const DataTypePtr & getType() const { return type; }

    void insertNull(IColumn & column) const;
    /// `text` is the value as the query which reads the table returns it (see `getSelectExpression`): the strings
    /// of the character sets which are not UTF-8 are in their bytes. If `strings_are_bytes_of_column` is false,
    /// the strings are in UTF-8 (a default value from the text of a statement).
    void insertFromText(IColumn & column, std::string_view text, bool strings_are_bytes_of_column = true);
    /// `binlog_type` and `metadata` are the type of the column in the table map event; they must pass `checkBinlogType`.
    void insertFromBinary(IColumn & column, PayloadReader & in, ColumnType binlog_type, UInt16 metadata);

    /// Throws an exception if a column of this type cannot be written to the binary log in this way.
    void checkBinlogType(ColumnType binlog_type, UInt16 metadata) const;

    /// The character set of the values in the binary log, if it differs from what the definition says.
    void setBinlogCharset(const String & charset);

    /// The column is in the key of the table: its values identify the rows, so a value which cannot be kept exactly
    /// (a date out of the range of the type in ClickHouse) is refused instead of being replaced by the nearest one,
    /// which would make different rows the same row.
    void setKeyColumn(bool value) { is_key_column = value; }

    /// How the server writes the floating point numbers which are whole numbers in the text of a `JSON` value:
    /// see `convertBinaryJSONToText`.
    void setJSONWholeDoublesWithFraction(bool value) { json_whole_doubles_with_fraction = value; }

    /// The expression which returns the value of the column in a query without a loss of precision.
    [[nodiscard]] String getSelectExpression() const;

private:
    void insertString(IColumn & column, std::string_view value, bool convert_charset);
    void insertTemporalFromText(IColumn & column, std::string_view text) const;
    void checkKeyValueIsExact(Int64 year, UInt32 month, UInt32 day) const;
    /// `FLOAT(M, D)` and `DOUBLE(M, D)`: a value has `D` digits after the point in MySQL. It is rounded so when it is
    /// stored, but a value which was in the column before the column got `(M, D)` is only shown rounded, and it is
    /// in the binary log as it is stored.
    [[nodiscard]] Float64 roundFloat(Float64 value) const;

    ColumnDefinition definition;
    DataTypePtr type;
    /// Without `Nullable`.
    DataTypePtr nested_type;
    SerializationPtr nested_serialization;
    bool column_is_nullable = false;

    std::unique_ptr<CharsetConverter> charset_converter;
    bool json_whole_doubles_with_fraction = false;
    bool is_key_column = false;
    String buffer;
};

/** Decodes the images of the rows of one table from the events of the binary log.
  *
  * It is created from the structure of the table which is tracked and from the table map event which precedes
  * the events with the rows. The table map event describes how the values are written, but not what they mean,
  * so the two have to agree: if they do not, the tracked structure is not the structure which the table had
  * when the rows were written, and the rows cannot be decoded.
  */
class RowDecoder
{
public:
    RowDecoder(
        const TableSchema & schema, const TableMapEvent & table_map_, const CollationCharsets & collations,
        bool json_whole_doubles_with_fraction);

    /// Whether the table map event describes the columns in the same way as the one which this decoder was created from.
    [[nodiscard]] bool matches(const TableMapEvent & other) const;

    /// Reads one image of a row and appends its values to the first columns, which correspond to the columns of the table.
    /// All the columns of the table must be in the image. The image of a deleted row is an exception: only the columns
    /// which identify the row are needed from it (`identity_columns_of_deleted_row`, their positions in the ascending
    /// order), and a column which is not in the image gets the default value of its type.
    void decodeRow(
        PayloadReader & in, const VectorWithMemoryTracking<bool> & columns_present, MutableColumns & columns,
        const VectorWithMemoryTracking<size_t> * identity_columns_of_deleted_row = nullptr);

    /// Passes over one image of a row without decoding it. The values of the columns with the given positions
    /// (in the ascending order), as they are written, are appended to `identity`: two images give the same
    /// string if these columns have the same values in them.
    void skipRow(PayloadReader & in, const VectorWithMemoryTracking<bool> & columns_present, const VectorWithMemoryTracking<size_t> & positions, String & identity) const;

    [[nodiscard]] size_t getColumnCount() const { return converters.size(); }

private:
    VectorWithMemoryTracking<ColumnType> column_types;
    VectorWithMemoryTracking<UInt16> column_metadata;
    VectorWithMemoryTracking<bool> column_nullable;
    VectorWithMemoryTracking<ValueConverter> converters;
};

}
