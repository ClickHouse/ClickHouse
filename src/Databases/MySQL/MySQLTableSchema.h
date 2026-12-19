#pragma once

#include <optional>

#include <Common/VectorWithMemoryTracking.h>
#include <base/types.h>
#include <DataTypes/IDataType.h>

namespace DB::MySQLReplication
{

/// The data type of a column of a MySQL table, with what is needed to decode its values from the binary log
/// and from the text which a query returns, and to choose the type of the column in ClickHouse.
struct ColumnDataType
{
    enum class Kind : UInt8
    {
        TinyInt,
        SmallInt,
        MediumInt,
        Int,
        BigInt,
        Float,
        Double,
        Decimal,
        Date,
        DateTime,
        Timestamp,
        Time,
        Year,
        Char,
        VarChar,
        /// TINYTEXT, TEXT, MEDIUMTEXT and LONGTEXT.
        Text,
        Binary,
        VarBinary,
        /// TINYBLOB, BLOB, MEDIUMBLOB and LONGBLOB.
        Blob,
        Bit,
        Enum,
        Set,
        JSON,
        /// All the spatial types.
        Geometry,
        Vector,
        /// The types of MariaDB.
        UUID,
        Inet4,
        Inet6,
    };

    Kind kind = Kind::Int;
    bool is_unsigned = false;
    /// The number of characters of `CHAR` and `VARCHAR`, of bytes of `BINARY` and `VARBINARY`, of bits of `BIT`,
    /// of elements of `VECTOR`.
    UInt32 length = 0;
    /// Of `DECIMAL`.
    UInt32 precision = 0;
    /// Of `DECIMAL`; the number of the digits of the fraction of a second of `DATETIME`, `TIMESTAMP` and `TIME`.
    UInt32 scale = 0;
    /// Of `ENUM` and `SET`.
    Strings values;

    bool operator==(const ColumnDataType &) const = default;

    [[nodiscard]] bool isCharacter() const
    {
        return kind == Kind::Char || kind == Kind::VarChar || kind == Kind::Text || kind == Kind::Enum || kind == Kind::Set;
    }

    /// In the form which `parseColumnDataType` reads back.
    [[nodiscard]] String toString() const;
};

struct ColumnDefinition
{
    String name;
    ColumnDataType type;
    bool nullable = true;
    /// The character set of a column of a character type. Empty if the column inherits it from the table
    /// (in a definition which was parsed from a statement and is not applied to a table yet).
    String charset;

    bool operator==(const ColumnDefinition &) const = default;
};

/// A key of a table of MySQL whose values identify the rows: the primary key (its name is `PRIMARY`) or a unique key
/// whose columns are not nullable.
struct KeyCandidate
{
    String name;
    Strings columns;
};

/** What is known about a table of MySQL at a position of the binary log: enough to decode the events with its rows
  * and to keep the table in ClickHouse in the same shape.
  *
  * The events of the rows do not have the names of the columns, the signedness of the numbers (before MySQL 8.0),
  * the character sets (the same) and the values of `ENUM` and `SET`, so the structure of a table has to be tracked:
  * it is read from the server together with the data of the table, and then every statement from the binary log
  * which changes it is applied to it.
  */
struct TableSchema
{
    VectorWithMemoryTracking<ColumnDefinition> columns;

    /// The columns which identify a row: of the primary key, or of a unique key whose columns are not nullable.
    /// Empty if the table has neither: such a table cannot be replicated.
    Strings key_columns;
    /// The name of that key (`PRIMARY` for the primary key).
    String key_name;

    /// The character set which a new character column gets by default.
    String default_charset;

    bool operator==(const TableSchema &) const = default;

    /// The names of the columns of MySQL are case insensitive.
    [[nodiscard]] const ColumnDefinition * tryGetColumn(std::string_view name) const;
    [[nodiscard]] std::optional<size_t> tryGetColumnPosition(std::string_view name) const;
    [[nodiscard]] bool isKeyColumn(std::string_view name) const;

    /// Why the values of these columns of the table cannot identify the rows in ClickHouse, while they do it in MySQL;
    /// an empty string if they can.
    [[nodiscard]] String getReasonKeyCannotIdentifyRows(const Strings & columns_of_key) const;

    /// Sets the key which identifies the rows. Any of the candidates does it in MySQL: the first one which does it
    /// in ClickHouse too is taken (the primary key is the first of them, then the unique keys). If there is no such one,
    /// it is the first candidate, and `getReasonKeyCannotIdentifyRows` tells why the table cannot be replicated.
    void chooseKey(const VectorWithMemoryTracking<KeyCandidate> & candidates);

    [[nodiscard]] String toJSON() const;
    static TableSchema fromJSON(const String & json);
};

bool equalsCaseInsensitive(std::string_view left, std::string_view right);

/// The type of the column in ClickHouse which holds the values of the type of MySQL.
DataTypePtr getClickHouseType(const ColumnDataType & type, bool nullable);

/// The first action of a foreign key which changes the rows of the table when the rows of the table to which the key
/// refers are deleted or updated (`ON DELETE CASCADE`, `ON UPDATE SET NULL` and so on), in the definition of a table
/// as a server gives it by `SHOW CREATE TABLE`. Empty if the table has no such action.
String findForeignKeyAction(std::string_view table_definition);

}
