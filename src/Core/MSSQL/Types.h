#pragma once

#include <Columns/ColumnString.h>
#include <Columns/IColumn.h>
#include <Core/MSSQL/Collation.h>
#include <Core/MSSQL/Protocol.h>
#include <DataTypes/IDataType.h>

#include <optional>
#include <vector>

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
    TypeInfo type;

    [[nodiscard]] bool isNullable() const { return (flags & ColumnFlags::NULLABLE) != 0; }
    [[nodiscard]] bool isIdentity() const { return (flags & ColumnFlags::IDENTITY) != 0; }
    [[nodiscard]] bool isComputed() const { return (flags & ColumnFlags::COMPUTED) != 0; }

    /// Reads the description of a column from the `COLMETADATA` token.
    void read(ReadBuffer & in);
};

using ColumnsInfo = std::vector<ColumnInfo>;

/// The ClickHouse data type (never `Nullable`) that holds the values of a SQL Server type as they are.
/// Throws `NOT_IMPLEMENTED` for the types that are not supported, naming the column.
DataTypePtr getNaturalDataType(const TypeInfo & type, const String & column_name);

/// Reads the values of one column of a result set into a column of the natural data type.
class ValueReader
{
public:
    /// The values of the types without a time zone (`smalldatetime`, `datetime`, `datetime2`) are local times in `time_zone`.
    ValueReader(const TypeInfo & type_, const String & column_name, const DateLUTImpl & time_zone_);

    /// Reads a value from a `ROW` token. Appends it to `column` and returns true,
    /// or returns false if the value is `NULL`, in which case nothing is appended.
    bool read(ReadBuffer & in, IColumn & column);

private:
    enum class Layout : UInt8
    {
        Fixed,          /// No length prefix.
        ByteLength,     /// One byte of length, zero for `NULL`.
        ShortLength,    /// Two bytes of length, 0xFFFF for `NULL`.
        LongLength,     /// The legacy `text`, `ntext` and `image`: a text pointer, then four bytes of length.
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
    PaddedPODArray<char> buffer;
};

/// Writes the values of a column into the rows of a bulk load.
class ValueWriter
{
public:
    ValueWriter(const TypeInfo & type_, const String & column_name, const DateLUTImpl & time_zone_);

    /// The type that is declared for the column in the bulk load: the nullable variant of a fixed-size type,
    /// and a Unicode type for a character type, so that SQL Server does the conversion to the code page of the column.
    [[nodiscard]] const TypeInfo & getBulkType() const { return bulk_type; }

    /// The data type of the column that `write` takes. It is the type that corresponds to the type of SQL Server,
    /// except for the types of date and time: they are taken with seven fractional digits, the highest precision
    /// of SQL Server, and rounded to the precision of the type the way SQL Server rounds when it converts them.
    [[nodiscard]] DataTypePtr getInputType() const;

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
        UnicodeString,
        Binary,
    };

    TypeInfo column_type;
    TypeInfo bulk_type;
    String column_name;
    const DateLUTImpl & time_zone;
    bool time_zone_is_utc;

    Kind kind = Kind::Binary;
    bool chunked = false;
    Int64 scale_multiplier = 1;

    PaddedPODArray<char> buffer;
};

/// Reads a string of `num_chars` UTF-16 code units and returns it in UTF-8.
String readUTF16String(ReadBuffer & in, size_t num_chars);

/// Writes a string in UTF-16LE, without any prefix. Invalid UTF-8 is replaced by U+FFFD.
void writeUTF16String(std::string_view utf8, WriteBuffer & out);

}

}
