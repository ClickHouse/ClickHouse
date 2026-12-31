#include <Core/PostgreSQL/bytea.h>

#if USE_LIBPQXX

#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeNullable.h>
#include <IO/WriteHelpers.h>
#include <Common/Exception.h>
#include <Common/Hex.h>
#include <Common/StringUtils.h>
#include <Common/typeid_cast.h>

#include <fmt/format.h>
#include <libpq-fe.h>

#include <memory>


namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
}

namespace
{

/// The object identifiers of the built-in types are fixed.
constexpr Oid BYTEA_OID = 17;
constexpr Oid BYTEA_ARRAY_OID = 1001;

/// pqxx hands the libpq connection only to its large-object API, as an opaque `void *`.
struct LibpqConnection : pqxx::largeobject
{
    using pqxx::largeobject::raw_connection;
};

bool isOctalDigit(char c)
{
    return c >= '0' && c <= '7';
}

}

pg_conn * getLibpqConnection(const pqxx::dbtransaction & tx)
{
    return static_cast<pg_conn *>(LibpqConnection::raw_connection(tx));
}

bool canHoldBytea(const DataTypePtr & type)
{
    DataTypePtr nested = type;
    while (const auto * array_type = typeid_cast<const DataTypeArray *>(nested.get()))
        nested = array_type->getNestedType();
    return isStringOrFixedString(removeNullable(nested));
}

bool canHoldBytea(const DataTypePtr & type, ByteaKind kind)
{
    switch (kind)
    {
        case ByteaKind::None:
            return false;
        case ByteaKind::Scalar:
            return isStringOrFixedString(removeNullable(type));
        case ByteaKind::Array:
            return isArray(type) && canHoldBytea(type);
    }
}

VectorWithMemoryTracking<ByteaKind> describeByteaColumns(pqxx::dbtransaction & tx, const String & query)
{
    /// The unnamed statement: it is replaced by the next one and does not have to be deallocated.
    tx.conn().prepare(query.c_str());

    PGconn * connection = getLibpqConnection(tx);
    std::unique_ptr<PGresult, decltype(&PQclear)> description(PQdescribePrepared(connection, ""), &PQclear);

    if (PQstatus(connection) != CONNECTION_OK || (description && PQresultStatus(description.get()) != PGRES_COMMAND_OK))
        /// The same exception as from pqxx, because the callers tell a cancelled query by it.
        throw pqxx::failure(fmt::format(
            "Cannot get the types of the columns from PostgreSQL: {} (in query: {})", PQerrorMessage(connection), query));

    VectorWithMemoryTracking<ByteaKind> result;
    if (!description)
        return result;

    const int num_columns = PQnfields(description.get());
    result.reserve(num_columns);
    for (int i = 0; i < num_columns; ++i)
    {
        const Oid type = PQftype(description.get(), i);
        if (type == BYTEA_OID)
            result.push_back(ByteaKind::Scalar);
        else if (type == BYTEA_ARRAY_OID)
            result.push_back(ByteaKind::Array);
        else
            result.push_back(ByteaKind::None);
    }
    return result;
}

void decodeBytea(std::string_view text, String & result)
{
    result.clear();

    if (text.starts_with("\\x"))
    {
        text.remove_prefix(2);
        if (text.size() % 2)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Odd number of hexadecimal digits in a bytea value");

        result.reserve(text.size() / 2);
        for (size_t i = 0; i < text.size(); i += 2)
        {
            if (!isHexDigit(text[i]) || !isHexDigit(text[i + 1]))
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Invalid hexadecimal digit in a bytea value");
            result.push_back(static_cast<char>(unhex2(text.data() + i)));
        }
        return;
    }

    /// The `escape` format: a backslash is doubled, a byte that is not printable is a backslash and three octal digits.
    /// It cannot start with `\x`, so the two formats are not ambiguous.
    result.reserve(text.size());
    for (size_t i = 0; i < text.size();)
    {
        if (text[i] != '\\')
        {
            result.push_back(text[i]);
            ++i;
        }
        else if (i + 1 < text.size() && text[i + 1] == '\\')
        {
            result.push_back('\\');
            i += 2;
        }
        else if (i + 3 < text.size() && text[i + 1] >= '0' && text[i + 1] <= '3' && isOctalDigit(text[i + 2]) && isOctalDigit(text[i + 3]))
        {
            result.push_back(static_cast<char>(((text[i + 1] - '0') << 6) | ((text[i + 2] - '0') << 3) | (text[i + 3] - '0')));
            i += 4;
        }
        else
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Invalid escape sequence in a bytea value");
    }
}

void writeBytea(std::string_view bytes, WriteBuffer & out)
{
    writeCString("\\x", out);
    for (const char byte : bytes)
    {
        char digits[2];
        writeHexByteLowercase(static_cast<UInt8>(byte), digits);
        out.write(digits, sizeof(digits));
    }
}

void writeByteaArray(const Array & array, WriteBuffer & out)
{
    writeChar('{', out);
    for (size_t i = 0; i < array.size(); ++i)
    {
        if (i)
            writeChar(',', out);

        if (array[i].isNull())
        {
            writeCString("NULL", out);
        }
        else if (array[i].getType() == Field::Types::Array)
        {
            writeByteaArray(array[i].safeGet<Array>(), out);
        }
        else
        {
            /// A backslash inside a quoted array element is escaped with one more backslash.
            writeCString("\"\\", out);
            writeBytea(array[i].safeGet<String>(), out);
            writeChar('"', out);
        }
    }
    writeChar('}', out);
}

}

#endif
