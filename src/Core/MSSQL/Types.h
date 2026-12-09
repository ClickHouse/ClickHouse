#pragma once

#include <Columns/ColumnString.h>
#include <Columns/IColumn.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Core/MSSQL/Collation.h>
#include <Core/MSSQL/Protocol.h>
#include <DataTypes/IDataType.h>

#include <optional>

class DateLUTImpl;

namespace DB
{

class ReadBuffer;
class WriteBuffer;

namespace MSSQL
{

/// The description of a data type as it is sent in the metadata of a result set (`TYPE_INFO` in [MS-TDS]).
struct TypeInfo
{
    UInt8 id = 0;

    /// The size of a value in bytes for the nullable variants of the fixed-size types (`INT_N` and the like);
    /// the maximum size in bytes for the string and binary types, `PLP_MARKER` for the `max` variants.
    UInt32 size = 0;

    UInt8 precision = 0;
    UInt8 scale = 0;
    Collation collation;

    /// Reads the description from the metadata of a result set.
    void read(ReadBuffer & in);

    /// The description that the procedure `sp_describe_first_result_set` gives for a column of the result of a query,
    /// in its columns `tds_type_id`, `tds_length`, `precision`, `scale`, `tds_collation_id` and `tds_collation_sort_id`.
    /// It is checked like the one that is read from the metadata of a result set.
    static TypeInfo fromDescription(Int64 type_id, Int64 length, Int64 precision, Int64 scale, const Collation & collation);

    /// Writes the description into the metadata of a bulk load.
    void write(WriteBuffer & out) const;

    /// Whether the values are sent in chunks (the "partially length-prefixed" format of the `max` types).
    [[nodiscard]] bool isPartiallyLengthPrefixed() const;

    /// The name of the type in Transact-SQL, such as `decimal(10, 2)`, for column definitions and messages.
    [[nodiscard]] String getName() const;
};

struct ColumnInfo
{
    String name;
    UInt16 flags = 0;
    /// The identifier of the type in the system catalog. It tells `rowversion` from an ordinary `binary(8)`.
    UInt32 user_type = 0;
    TypeInfo type;

    [[nodiscard]] bool isNullable() const { return (flags & ColumnFlags::NULLABLE) != 0; }
    [[nodiscard]] bool isIdentity() const { return (flags & ColumnFlags::IDENTITY) != 0; }
    [[nodiscard]] bool isComputed() const { return (flags & ColumnFlags::COMPUTED) != 0; }
    [[nodiscard]] bool isRowVersion() const { return user_type == USER_TYPE_ROWVERSION; }

    /// Reads the description of a column from the `COLMETADATA` token.
    void read(ReadBuffer & in);
};

using ColumnsInfo = VectorWithMemoryTracking<ColumnInfo>;

/// The ClickHouse data type (never `Nullable`) that holds the values of a SQL Server type as they are.
/// Throws `NOT_IMPLEMENTED` for the types that are not supported, naming the column.
DataTypePtr getNaturalDataType(const TypeInfo & type, const String & column_name);

/// Reads the values of one column of a result set into a column of the natural data type.
/// The values of a type that has no natural data type, which is `sql_variant`, can only be skipped.
class ValueReader
{
public:
    /// The values of the types without a time zone (`smalldatetime`, `datetime`, `datetime2`) are local times in `time_zone`.
    ValueReader(const TypeInfo & type_, const String & column_name, const DateLUTImpl & time_zone_);

    /// Reads a value from a `ROW` token. Appends it to `column` and returns true,
    /// or returns false if the value is `NULL`, in which case nothing is appended.
    bool read(ReadBuffer & in, IColumn & column);

    /// Passes over a value in a `ROW` token: it is for a column that nobody needs.
    void skip(ReadBuffer & in) const;

private:
    enum class Layout : UInt8
    {
        Fixed,          /// No length prefix.
        ByteLength,     /// One byte of length, zero for `NULL`.
        ShortLength,    /// Two bytes of length, 0xFFFF for `NULL`.
        LongLength,     /// The legacy `text`, `ntext` and `image`: a text pointer, then four bytes of length.
        VariantLength,  /// `sql_variant`: four bytes of length, zero for `NULL`.
        Chunked,        /// Partially length-prefixed.
    };

    enum class Kind : UInt8
    {
        UInt8,
        Int16,
        Int32,
        Int64,
        Bit,
        Float32,
        Float64,
        Money,
        SmallMoney,
        DateTime,
        SmallDateTime,
        Date,
        Time,
        DateTime2,
        DateTimeOffset,
        UUID,
        Decimal32,
        Decimal64,
        Decimal128,
        CodePageString,
        UnicodeString,
        Binary,
    };

    void readSmallValue(const char * data, size_t size, IColumn & column) const;
    void readString(ReadBuffer & in, size_t size, IColumn & column);
    void readChunkedString(ReadBuffer & in, IColumn & column);
    void appendString(const char * data, size_t size, ColumnString::Chars & chars);
    void readStringInPieces(ReadBuffer & in, size_t size, ColumnString::Chars & chars);
    void finishStringInPieces(ColumnString::Chars & chars);

    TypeInfo type;
    String column_name;
    const DateLUTImpl & time_zone;
    bool time_zone_is_utc;

    Layout layout = Layout::Fixed;
    Kind kind = Kind::Binary;
    /// For the fixed layout: the size of the value.
    size_t fixed_size = 0;
    Int64 scale_multiplier = 1;

    std::optional<CodePageDecoder> code_page_decoder;
    /// The bytes of a character that a piece of a text ends in the middle of, until the next piece arrives.
    PaddedPODArray<char> buffer;
};

/** Writes the values of a column into the rows of a bulk load.
  *
  * A value is sent as a value of the SQL Server type that corresponds to its type in ClickHouse, e.g. an `Int64`
  * as a `bigint` and a `DateTime64(3)` as a `datetime2(3)`, and SQL Server converts it to the type of the column
  * of the table, as it does for an ordinary `INSERT`: it rounds, and it refuses what does not fit.
  * The type of the column of the table matters in two cases: a string is sent as bytes into a binary column
  * and as characters otherwise, and a time is sent as a point in time into a `datetimeoffset` column
  * and as a local time otherwise.
  */
class ValueWriter
{
public:
    /// `default_collation` is for a string that goes into a column that is not of characters.
    ValueWriter(
        const DataTypePtr & source_type, const TypeInfo & destination, const Collation & default_collation,
        const String & column_name_, const DateLUTImpl & time_zone_);

    /// The type that the values are sent as: it is declared in the `INSERT BULK` statement and in the metadata of the bulk load.
    [[nodiscard]] const TypeInfo & getBulkType() const { return bulk_type; }

    /// The data type of the column that `write` takes, never `Nullable`. The values have to be converted to it:
    /// it differs from the type in ClickHouse where SQL Server has no such type, e.g. `UInt64` is taken as `Decimal(20, 0)`.
    [[nodiscard]] const DataTypePtr & getInputType() const { return input_type; }

    void write(const IColumn & column, size_t row, WriteBuffer & out);
    void writeNull(WriteBuffer & out) const;

private:
    enum class Kind : UInt8
    {
        UInt8,
        Int16,
        Int32,
        Int64,
        Bit,
        Float32,
        Float64,
        Date,
        Time,
        DateTime2,
        DateTimeOffset,
        UUID,
        Decimal32,
        Decimal64,
        Decimal128,
        UnicodeString,
        Binary,
    };

    TypeInfo bulk_type;
    DataTypePtr input_type;
    String column_name;
    const DateLUTImpl & time_zone;
    bool time_zone_is_utc;

    Kind kind = Kind::Binary;
    Int64 scale_multiplier = 1;

    PaddedPODArray<char> buffer;
};

/// Reads a string of `num_chars` UTF-16 code units and returns it in UTF-8.
String readUTF16String(ReadBuffer & in, size_t num_chars);

/// Writes a string in UTF-16LE, without any prefix. Invalid UTF-8 is replaced by U+FFFD.
void writeUTF16String(std::string_view utf8, WriteBuffer & out);

}

}
